package network

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"

	"github.com/vishvananda/netlink"

	"github.com/canonical/lxd/lxd/network/openvswitch"
	"github.com/canonical/lxd/lxd/util"
)

// providerNetdev returns nil for an absent link and preserves other lookup errors.
func providerNetdev(name string) (netlink.Link, error) {
	l, err := netlink.LinkByName(name)
	if errors.As(err, new(netlink.LinkNotFoundError)) {
		return nil, nil
	}

	return l, err
}

// providerVRF creates a missing VRF or validates a preconfigured deployment VRF.
func providerVRF(name string, table uint32) (netlink.Link, error) {
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}

	for _, l := range links {
		v, ok := l.(*netlink.Vrf)
		if ok && v.Table == table && v.Name != name {
			return nil, fmt.Errorf("Routing table %d belongs to VRF %q", table, v.Name)
		}

		if l.Attrs().Name != name {
			continue
		}

		if !ok || v.Table != table {
			return nil, fmt.Errorf("Interface %q is not a VRF for table %d", name, table)
		}

		return v, netlink.LinkSetUp(v)
	}

	// Do not take over a routing table already used without a VRF.
	routes, err := netlink.RouteListFiltered(netlink.FAMILY_ALL, &netlink.Route{Table: int(table)}, netlink.RT_FILTER_TABLE)
	if err != nil {
		return nil, err
	}

	if len(routes) > 0 {
		return nil, fmt.Errorf("Routing table %d already contains routes", table)
	}

	v := &netlink.Vrf{LinkAttrs: netlink.LinkAttrs{Name: name}, Table: table}
	err = netlink.LinkAdd(v)
	if err != nil {
		return nil, err
	}

	return v, netlink.LinkSetUp(v)
}

// provider identifies the provider topology and its validated kernel routing tables.
func (n *ovnBGP) provider() openvswitch.OVNProvider {
	learn, _ := strconv.ParseUint(n.config["vrf.learn.table"], 10, 32)
	export, _ := strconv.ParseUint(n.config["vrf.export.table"], 10, 32)
	return openvswitch.OVNProvider{ID: n.id, Name: n.config["provider"], Learn: uint32(learn), Export: uint32(export)}
}

// ovsHost describes the member-local OVS attachment for the provider.
func (n *ovnBGP) ovsHost(redirect string) openvswitch.ProviderHostOVS {
	return openvswitch.ProviderHostOVS{ID: n.id, Name: n.config["provider"], Parent: n.config["parent"], Integration: n.state.GlobalConfig.NetworkOVNIntegrationBridge(), Redirect: redirect}
}

// hostLinks reconciles LXD's learn veth and OVS mappings, preserving deployment-owned bridges and VRFs.
func (n *ovnBGP) hostLinks(p openvswitch.OVNProvider, link openvswitch.OVNProviderLink) error {
	ovs := openvswitch.NewOVS()
	ifName := "bgp-" + p.Name
	host := n.ovsHost(p.RedirectPort(link))
	if host.Parent == host.Integration || host.Parent == ifName+"-t" {
		return errors.New("Provider parent must be a separate fabric bridge")
	}

	exists, err := ovs.BridgeExists(host.Parent)
	if err != nil {
		return err
	}

	if !exists {
		return fmt.Errorf("OVS parent bridge %q does not exist", host.Parent)
	}

	vrf, err := providerVRF(ifName+"-l", p.Learn)
	if err != nil {
		return err
	}

	_, err = providerVRF(ifName+"-e", p.Export)
	if err != nil {
		return err
	}

	mac := p.FabricMAC(link)
	owner := fmt.Sprintf("lxd-uplink:%d", n.id)
	l, err := providerNetdev(ifName)
	if err != nil {
		return err
	}

	if l == nil {
		v := &netlink.Veth{LinkAttrs: netlink.LinkAttrs{Name: ifName, Alias: owner, HardwareAddr: mac}, PeerName: ifName + "-b"}
		err = netlink.LinkAdd(v)
		if err != nil {
			return err
		}
		// Veth creation does not reliably apply IFLA_IFALIAS to the learn end.
		err = netlink.LinkSetAlias(v, owner)
		if err != nil {
			_ = netlink.LinkDel(v)
			return fmt.Errorf("Failed marking learn interface %q: %w", ifName, err)
		}

		l, err = netlink.LinkByName(ifName)
		if err != nil {
			return err
		}
	}
	if !bytes.Equal(l.Attrs().HardwareAddr, mac) {
		return fmt.Errorf("Conflicting learn interface %q", ifName)
	}

	peerLink, err := n.learnPeer(l)
	if err != nil {
		return err
	}

	err = setLearnMTU(l, peerLink, n.config["mtu"])
	if err != nil {
		return err
	}

	err = netlink.LinkSetMaster(l, vrf)
	if err != nil {
		return err
	}

	err = util.SysctlSet("net/ipv6/conf/"+ifName+"/accept_ra", "0")
	if err != nil {
		return err
	}

	err = ovs.ProviderHostApply(host, false)
	if err != nil {
		return err
	}

	err = netlink.LinkSetUp(peerLink)
	if err != nil {
		return err
	}

	return netlink.LinkSetUp(l)
}

// learnPeer verifies ownership and resolves the actual peer before either end is changed.
func (n *ovnBGP) learnPeer(link netlink.Link) (netlink.Link, error) {
	veth, ok := link.(*netlink.Veth)
	if !ok || link.Attrs().Alias != fmt.Sprintf("lxd-uplink:%d", n.id) {
		return nil, fmt.Errorf("Conflicting learn interface %q", link.Attrs().Name)
	}

	index, err := netlink.VethPeerIndex(veth)
	if err != nil {
		return nil, err
	}

	peer, err := netlink.LinkByIndex(index)
	if err != nil {
		return nil, err
	}

	if peer.Attrs().Name != link.Attrs().Name+"-b" {
		return nil, fmt.Errorf("Unexpected peer %q for learn interface %q", peer.Attrs().Name, link.Attrs().Name)
	}

	return peer, nil
}

// setLearnMTU applies the configured MTU, or the standard veth MTU when the override is removed.
func setLearnMTU(link netlink.Link, peer netlink.Link, value string) error {
	mtu := 1500
	if value != "" {
		var err error
		mtu, err = strconv.Atoi(value)
		if err != nil {
			return err
		}
	}

	oldMTU := link.Attrs().MTU
	if oldMTU != mtu {
		err := netlink.LinkSetMTU(link, mtu)
		if err != nil {
			return err
		}
	}

	if peer.Attrs().MTU != mtu {
		err := netlink.LinkSetMTU(peer, mtu)
		if err != nil && oldMTU != mtu {
			return errors.Join(err, netlink.LinkSetMTU(link, oldMTU))
		}

		return err
	}

	return nil
}

// updateLearnMTU updates an existing attachment; members with no attachment pick up the MTU on Start.
func (n *ovnBGP) updateLearnMTU(value string) error {
	unlock, err := n.lockProvider()
	if err != nil {
		return err
	}

	defer unlock()
	link, err := providerNetdev("bgp-" + n.config["provider"])
	if err != nil || link == nil {
		return err
	}

	peer, err := n.learnPeer(link)
	if err != nil {
		return err
	}

	return setLearnMTU(link, peer, value)
}

// removeHostLinks releases owned links and mappings but retains deployment VRFs.
func (n *ovnBGP) removeHostLinks() error {
	err := openvswitch.NewOVS().ProviderHostApply(n.ovsHost(""), true)
	if err != nil {
		return err
	}

	l, err := providerNetdev("bgp-" + n.config["provider"])
	if err != nil || l == nil {
		return err
	}

	if l.Type() != "veth" || l.Attrs().Alias != fmt.Sprintf("lxd-uplink:%d", n.id) {
		return nil
	}

	return netlink.LinkDel(l)
}
