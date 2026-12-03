package openvswitch

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
)

// OVNProvider describes the provider-owned logical topology of an OVN BGP uplink.
type OVNProvider struct {
	ID     int64
	Name   string
	Learn  uint32
	Export uint32
}

// OVNProviderLink identifies one chassis attachment to a provider.
type OVNProviderLink struct {
	Chassis string
	VLAN    string
}

// providerMembers records configured links, regardless of chassis liveness.
type providerMembers map[int64]string

// preferred returns the chassis of the lowest numbered member, or empty for no members.
func (m providerMembers) preferred() string {
	var first int64
	for member := range m {
		if first == 0 || member < first {
			first = member
		}
	}
	return m[first]
}

const providerMembersKey = "external_ids:lxd-provider-members"

// Drop unmatched fabric ingress after tenant steering (150) and before local egress (100).
const providerIngressDropPriority = "120"

// providerPort returns a deterministic router MAC and its IPv6 link-local address.
func (p OVNProvider) providerPort(chassis string, role string) (net.HardwareAddr, net.IP) {
	digest := sha256.Sum256([]byte(p.Name + "\x00" + chassis + "\x00" + role))
	mac := net.HardwareAddr(digest[:6])
	mac[0] = (mac[0] & 0xfc) | 0x02
	addr := net.IP{0xfe, 0x80, 0, 0, 0, 0, 0, 0, mac[0] ^ 2, mac[1], mac[2], 0xff, 0xfe, mac[3], mac[4], mac[5]}
	return mac, addr
}

// transitRouter names the router shared by this provider's members.
func (p OVNProvider) transitRouter() string {
	return "lr-" + p.Name + "-transit"
}

// owner identifies topology belonging to this network rather than an earlier network of the same name.
func (p OVNProvider) owner() string {
	return "external_ids:lxd-uplink-id=" + p.Name + "-" + strconv.FormatInt(p.ID, 10)
}

// providerRouterExists reports whether a topology root was created by this network.
func (o *OVN) providerRouterExists(p OVNProvider, name string) (bool, error) {
	owner, err := o.nbctl("--if-exists", "get", "Logical_Router", name, "external_ids:lxd-uplink-id")
	if err != nil {
		return false, err
	}

	owner = strings.Trim(strings.TrimSpace(owner), `"`)
	if owner == "" {
		return false, nil
	}

	if owner != p.Name+"-"+strconv.FormatInt(p.ID, 10) {
		return false, fmt.Errorf("Router %q belongs to another network", name)
	}

	return true, nil
}

// linkToken derives a stable topology name without embedding the chassis string in OVN names.
func (p OVNProvider) linkToken(link OVNProviderLink) string {
	id := sha256.Sum256([]byte(link.Chassis))
	return fmt.Sprintf("%s-%x", p.Name, id[:8])
}

// FabricMAC returns the MAC shared by the fabric router port and its routing-protocol redirect.
func (p OVNProvider) FabricMAC(link OVNProviderLink) net.HardwareAddr {
	mac, _ := p.providerPort(link.Chassis, "fabric")
	return mac
}

// RedirectPort returns the switch port attached to the chassis-local learn veth.
func (p OVNProvider) RedirectPort(link OVNProviderLink) string {
	return "learn-" + p.linkToken(link)
}

type providerTxn []string

// command appends a subcommand to one atomic ctl transaction.
func (txn *providerTxn) command(args ...string) {
	if len(*txn) > 0 {
		*txn = append(*txn, "--")
	}

	*txn = append(*txn, args...)
}

// guard checks equality conditions and verifies their columns at commit. wait-until alone
// checks only the IDL snapshot; get in the same transaction calls ovsdb_idl_txn_verify.
// Install guards before modifying the guarded columns.
func (txn *providerTxn) guard(table string, row string, conditions ...string) {
	columns := []string{"get", table, row}
	for _, condition := range conditions {
		column, _, _ := strings.Cut(condition, "=")
		column, _, _ = strings.Cut(column, ":")
		if !slices.Contains(columns[3:], column) {
			columns = append(columns, column)
		}
	}

	txn.command(columns...)
	txn.command(append([]string{"wait-until", table, row}, conditions...)...)
}

// routerPort connects a router and a switch via a link-local numbered port.
func (txn *providerTxn) routerPort(router string, sw string, port string, mac net.HardwareAddr, addr net.IP) {
	txn.command("lrp-add", router, port, mac.String(), addr.String()+"/64")
	txn.command("lsp-add", sw, "to-"+port)
	txn.command("set", "Logical_Switch_Port", "to-"+port, "type=router", "addresses=router", "options:router-port="+port)
}

// localnet attaches a logical switch to a physical network, optionally on a VLAN.
func (txn *providerTxn) localnet(sw string, physnet string, vlan string) {
	port := "localnet-" + sw
	txn.command("lsp-add", sw, port)
	args := []string{"set", "Logical_Switch_Port", port, "type=localnet", "addresses=unknown", "options:network_name=" + physnet}
	if vlan != "" {
		args = append(args, "tag_request="+vlan)
	}

	txn.command(args...)
}

// reroute binds link-local next hops to the intended logical router port.
func (txn *providerTxn) reroute(router string, priority string, match string, hop net.IP, port string, token string, owners ...string) {
	txn.command("--id=@out"+token, "get", "Logical_Router_Port", port)
	txn.command(append([]string{"--id=@rule" + token, "create", "Logical_Router_Policy", "priority=" + priority, "match=" + strconv.Quote(match), "action=reroute", "nexthops=" + strconv.Quote(hop.String()), "output_port=@out" + token}, owners...)...)
	txn.command("add", "Logical_Router", router, "policies", "@rule"+token)
}

// ProviderTransitCreate creates the shared tier atomically and rejects colliding object names.
func (o *OVN) ProviderTransitCreate(p OVNProvider) error {
	router := p.transitRouter()
	exists, err := o.providerRouterExists(p, router)
	if err != nil || exists {
		return err
	}

	sw := "ls-" + p.Name + "-transit"
	var txn providerTxn
	txn.command("lr-add", router)
	txn.command("set", "Logical_Router", router, p.owner(), providerMembersKey+`="{}"`, "options:dynamic-routing=true", "options:dynamic-routing-no-learning=true", "options:dynamic-routing-redistribute-local-only=true", `options:dynamic-routing-redistribute="nat,lb"`, fmt.Sprintf("options:dynamic-routing-vrf-id=%d", p.Export), "options:dynamic-routing-vrf-name=bgp-"+p.Name+"-e")
	txn.command("ls-add", sw)
	txn.command("set", "Logical_Switch", sw, p.owner())
	mac, addr := p.providerPort("", "downlink")
	txn.routerPort(router, sw, "lrp-"+p.Name+"-downlink", mac, addr)
	txn.localnet(sw, "transit-"+p.Name, "")
	_, err = o.nbctl(txn...)
	if err != nil {
		// Another member can create the entire shared tier while this member is starting.
		exists, checkErr := o.providerRouterExists(p, router)
		if checkErr == nil && exists {
			return nil
		}
	}
	return err
}

// addLink adds one fabric exit and its transit policies to the transaction.
func (txn *providerTxn) addLink(p OVNProvider, link OVNProviderLink) {
	token := p.linkToken(link)
	router := "lr-" + token
	fabricSwitch := "ls-" + token
	linkSwitch := "ls-link-" + token
	fabric := "lrp-fabric-" + token
	providerPeer := "lrp-link-" + token
	transitPeer := "lrp-exit-" + token
	transit := p.transitRouter()
	owner := p.owner()
	txn.command("lr-add", router)
	txn.command("set", "Logical_Router", router, owner, "options:chassis="+strconv.Quote(link.Chassis), "options:dynamic-routing=true", fmt.Sprintf("options:dynamic-routing-vrf-id=%d", p.Learn), "options:dynamic-routing-vrf-name=bgp-"+p.Name+"-l")
	for _, sw := range []string{fabricSwitch, linkSwitch} {
		txn.command("ls-add", sw)
		txn.command("set", "Logical_Switch", sw, owner)
	}

	fabricMAC, fabricAddr := p.providerPort(link.Chassis, "fabric")
	providerMAC, providerAddr := p.providerPort(link.Chassis, "provider-peer")
	transitMAC, transitAddr := p.providerPort(link.Chassis, "transit-peer")
	txn.routerPort(router, fabricSwitch, fabric, fabricMAC, fabricAddr)
	txn.localnet(fabricSwitch, "bgp-"+p.Name, link.VLAN)
	redirect := p.RedirectPort(link)
	txn.command("lsp-add", fabricSwitch, redirect)
	txn.command("lsp-set-addresses", redirect, "unknown")
	txn.command("set", "Logical_Router_Port", fabric, "options:dynamic-routing-port-name=bgp-"+p.Name, "options:routing-protocol-redirect="+redirect, `options:routing-protocols="BGP,BFD"`)
	txn.routerPort(router, linkSwitch, providerPeer, providerMAC, providerAddr)
	txn.routerPort(transit, linkSwitch, transitPeer, transitMAC, transitAddr)
	txn.command("lrp-set-gateway-chassis", transitPeer, link.Chassis, "1")
	txn.reroute(router, "150", fmt.Sprintf(`inport == %q`, fabric), transitAddr, providerPeer, "in", owner)
	txn.reroute(transit, "100", fmt.Sprintf(`inport == %q && is_chassis_resident(%q)`, "lrp-"+p.Name+"-downlink", "cr-"+transitPeer), providerAddr, transitPeer, "out", owner)
	txn.command("lr-policy-add", transit, providerIngressDropPriority, fmt.Sprintf(`inport == %q`, transitPeer), "drop")
}

// removeLink withdraws a chassis's transit policies and removes its owned topology.
func (txn *providerTxn) removeLink(p OVNProvider, chassis string) {
	token := p.linkToken(OVNProviderLink{Chassis: chassis})
	port := "lrp-exit-" + token
	tr := p.transitRouter()
	txn.guard("Logical_Router", "lr-"+token, p.owner())
	txn.command("--if-exists", "lr-policy-del", tr, providerIngressDropPriority, fmt.Sprintf(`inport == %q`, port))
	txn.command("--if-exists", "lr-policy-del", tr, "100", fmt.Sprintf(`inport == %q && is_chassis_resident(%q)`, "lrp-"+p.Name+"-downlink", "cr-"+port))
	txn.command("lrp-del", port)
	txn.command("lr-del", "lr-"+token)
	for _, sw := range []string{"ls-link-" + token, "ls-" + token} {
		txn.guard("Logical_Switch", sw, p.owner())
		txn.command("ls-del", sw)
	}
}

// updateDefaults keeps the same owned route rows while at least one fabric exit remains.
func (o *OVN) updateDefaults(txn *providerTxn, p OVNProvider, oldChassis string, newChassis string) error {
	const table = "Logical_Router_Static_Route"
	_, hop := p.providerPort(newChassis, "provider-peer")
	port := "lrp-exit-" + p.linkToken(OVNProviderLink{Chassis: newChassis})
	for i, prefix := range []string{"0.0.0.0/0", "::/0"} {
		prefixField := "ip_prefix=" + strconv.Quote(prefix)
		nextHop := "nexthop=" + strconv.Quote(hop.String())
		if oldChassis == "" {
			ref := fmt.Sprintf("@default%d", i)
			txn.command("--id="+ref, "create", table, p.owner(), prefixField, nextHop, "output_port="+port)
			txn.command("add", "Logical_Router", p.transitRouter(), "static_routes", ref)
			continue
		}

		rows, err := o.nbctl("--bare", "--columns=_uuid", "find", table, p.owner(), prefixField)
		if err != nil {
			return err
		}

		ids := strings.Fields(rows)
		if len(ids) != 1 {
			return fmt.Errorf("Expected one owned %s route for provider %q, got %d", prefix, p.Name, len(ids))
		}

		id := ids[0]
		txn.guard(table, id, p.owner(), prefixField)
		if newChassis == "" {
			txn.command("remove", "Logical_Router", p.transitRouter(), "static_routes", id)
		} else {
			txn.command("set", table, id, nextHop, "output_port="+port)
		}
	}
	return nil
}

// ProviderMemberApply reconciles one member's binding. A nil link withdraws that member.
func (o *OVN) ProviderMemberApply(p OVNProvider, member int64, link *OVNProviderLink) error {
	if member < 1 {
		return errors.New("Invalid local provider member ID")
	}

	tr := p.transitRouter()
	for attempt := 0; attempt < 3; attempt++ {
		raw, err := o.nbctl("get", "Logical_Router", tr, providerMembersKey)
		if err != nil {
			return err
		}

		encoded, err := unquote(strings.TrimSpace(raw))
		if err != nil {
			return err
		}

		members := providerMembers{}
		err = json.Unmarshal([]byte(encoded), &members)
		if err != nil || members == nil {
			return fmt.Errorf("Invalid membership on transit router %q", tr)
		}

		var txn providerTxn
		txn.guard("Logical_Router", tr, p.owner(), providerMembersKey+"="+strconv.Quote(encoded))
		oldDefault := members.preferred()
		var removed []string
		for id, chassis := range members {
			if id == member && (link == nil || link.Chassis != chassis) {
				delete(members, id)
				removed = append(removed, chassis)
			}
		}
		add := link != nil && members[member] != link.Chassis
		if add {
			for id, chassis := range members {
				if chassis == link.Chassis {
					return fmt.Errorf("Chassis %q already belongs to member %d", chassis, id)
				}
			}
			members[member] = link.Chassis
		}

		if !add && len(removed) == 0 {
			return nil
		}

		newDefault := members.preferred()
		for _, chassis := range removed {
			txn.removeLink(p, chassis)
		}

		if add {
			txn.addLink(p, *link)
		}

		if newDefault != oldDefault {
			err = o.updateDefaults(&txn, p, oldDefault, newDefault)
			if err != nil {
				return err
			}
		}
		next, err := json.Marshal(members)
		if err != nil {
			return err
		}

		txn.command("set", "Logical_Router", tr, providerMembersKey+"="+strconv.Quote(string(next)))
		_, err = o.nbctl(txn...)
		if err == nil {
			return nil
		}
		// Only retry if another writer changed the membership we read.
		current, checkErr := o.nbctl("get", "Logical_Router", tr, providerMembersKey)
		if checkErr != nil || current == raw {
			return err
		}
	}
	return errors.New("Provider membership changed during reconciliation")
}

// ProviderMemberWithdraw withdraws one member if the uplink owns a transit router.
func (o *OVN) ProviderMemberWithdraw(p OVNProvider, member int64) error {
	exists, err := o.providerRouterExists(p, p.transitRouter())
	if err != nil || !exists {
		return err
	}

	return o.ProviderMemberApply(p, member, nil)
}

// ProviderDelete removes only topology roots owned by the uplink.
func (o *OVN) ProviderDelete(p OVNProvider) error {
	var txn providerTxn
	for _, root := range []struct {
		table string
		del   string
	}{{"Logical_Router", "lr-del"}, {"Logical_Switch", "ls-del"}} {
		ids, err := o.nbctl("--format=csv", "--no-headings", "--data=bare", "--columns=_uuid", "find", root.table, p.owner())
		if err != nil {
			return err
		}

		for _, id := range strings.Fields(ids) {
			txn.guard(root.table, id, p.owner())
			txn.command(root.del, id)
		}
	}
	if len(txn) == 0 {
		return nil
	}

	_, err := o.nbctl(txn...)
	return err
}
