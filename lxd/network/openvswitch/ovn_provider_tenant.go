package openvswitch

import (
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
)

// TenantSwitch returns the shared tenant-facing switch of this provider.
func (p OVNProvider) TenantSwitch() OVNSwitch { return OVNSwitch("ls-" + p.Name + "-transit") }

// DownlinkAddress returns the gateway for the distributed tenant routers.
func (p OVNProvider) DownlinkAddress() net.IP {
	_, addr := p.providerPort("", "downlink")
	return addr
}

// TenantPort returns the MAC and next hop reserved for the tenant DGP.
func (p OVNProvider) TenantPort(id int64) (net.HardwareAddr, net.IP) {
	return p.providerPort(strconv.FormatInt(id, 10), "tenant-dgp")
}

// ProviderTenant identifies a distributed router attached to shared transit.
type ProviderTenant struct {
	ID       int64
	Router   OVNRouter
	Internal OVNRouterPort
	DGP      OVNRouterPort
}

// tenantDestinations builds a stable, deduplicated set of OVN destination matches for a tenant.
func tenantDestinations(addresses []net.IP) []string {
	dst := make([]string, 0, len(addresses))
	for _, ip := range addresses {
		family := "ip6"
		if ip.To4() != nil {
			family = "ip4"
		}

		dst = append(dst, family+".dst == "+ip.String())
	}

	slices.Sort(dst)
	return slices.Compact(dst)
}

// ProviderTenantPolicyApply updates tenant routing and only this tenant's ingress policies on transit.
func (o *OVN) ProviderTenantPolicyApply(p OVNProvider, t ProviderTenant, base []OVNRouterPolicy, loadAddresses func() ([]net.IP, error), remove bool) error {
	tr := p.transitRouter()
	owner := "external_ids:lxd-provider-tenant=" + strconv.FormatInt(t.ID, 10)
	router := string(t.Router)
	_, dgp := p.TenantPort(t.ID)
	for attempt := 0; attempt < 3; attempt++ {
		membership, err := o.nbctl("get", "Logical_Router", tr, providerMembersKey)
		if err != nil {
			return err
		}

		raw, err := unquote(strings.TrimSpace(membership))
		if err != nil {
			return err
		}

		var members providerMembers
		err = json.Unmarshal([]byte(raw), &members)
		if err != nil {
			return err
		}
		// Guard the router policy set so concurrent tenant edits cannot orphan duplicate rows.
		previous, err := o.nbctl("get", "Logical_Router", tr, "policies")
		if err != nil {
			return err
		}

		ids, err := o.nbctl("--bare", "--columns=_uuid", "find", "Logical_Router_Policy", owner, p.owner())
		if err != nil {
			return err
		}

		var txn providerTxn
		txn.guard("Logical_Router", tr, p.owner(), providerMembersKey+"="+strings.TrimSpace(membership), "policies="+strings.TrimSpace(previous))
		for _, id := range strings.Fields(ids) {
			txn.command("remove", "Logical_Router", tr, "policies", id)
		}

		if !remove {
			// Read desired state after observing the policy set guarded by this
			// transaction. A competing writer invalidates the snapshot on retry.
			addresses, err := loadAddresses()
			if err != nil {
				return err
			}

			dst := tenantDestinations(addresses)
			txn.command("lr-policy-del", router)
			for _, pol := range base {
				txn.command("lr-policy-add", router, strconv.Itoa(pol.Priority), pol.Match, pol.Action)
			}

			for id, ch := range members {
				token := strconv.FormatInt(id, 10)
				exit := "cr-lrp-exit-" + p.linkToken(OVNProviderLink{Chassis: ch})
				resident := fmt.Sprintf(`is_chassis_resident(%q) && is_chassis_resident(%q)`, "cr-"+string(t.DGP), exit)
				txn.reroute(router, "100", fmt.Sprintf(`inport == %q && %s`, t.Internal, resident), p.DownlinkAddress(), string(t.DGP), "eg"+token, p.owner())
				if len(dst) > 0 {
					txn.reroute(tr, "150", "("+strings.Join(dst, " || ")+") && "+resident, dgp, "lrp-"+p.Name+"-downlink", "in"+token, p.owner(), owner)
				}
			}
		}

		_, err = o.nbctl(txn...)
		if err == nil {
			return nil
		}

		cur, e := o.nbctl("get", "Logical_Router", tr, "policies", providerMembersKey)
		if e != nil {
			return err
		}

		if strings.TrimSpace(cur) == strings.TrimSpace(previous)+"\n"+strings.TrimSpace(membership) {
			return err
		}
	}

	return fmt.Errorf("Concurrent routing updates on provider %q", p.Name)
}
