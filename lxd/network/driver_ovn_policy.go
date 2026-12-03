package network

import (
	"fmt"
	"slices"

	"github.com/canonical/lxd/lxd/network/acl"
	"github.com/canonical/lxd/lxd/network/openvswitch"
)

const ovnRouterPolicyPeerAllowPriority = 600

const ovnRouterPolicyPeerDropPriority = 500

// logicalRouterPolicySetup applies the security policy to the logical router (clearing any existing policies).
// Optionally excludePeers takes a list of peer network IDs to exclude from the router policy. This is useful
// when removing a peer connection as it allows the security policy to be removed from OVN for that peer before the
// peer connection has been removed from the database.
func (n *ovn) logicalRouterPolicySetup(client *openvswitch.OVN, excludePeers ...int64) error {
	extRouterPort := n.getRouterExtPortName()
	intRouterPort := n.getRouterIntPortName()
	addrSetPrefix := acl.OVNIntSwitchPortGroupAddressSetPrefix(n.ID())
	uplink, err := n.transitUplink()
	if err != nil {
		return err
	}

	policies := []openvswitch.OVNRouterPolicy{
		{
			// Allow IPv6 packets arriving from internal router port with valid source address.
			Priority: ovnRouterPolicyPeerAllowPriority,
			Match:    fmt.Sprintf(`(inport == "%s" && ip6 && ip6.src == $%s_ip6)`, intRouterPort, addrSetPrefix),
			Action:   "allow",
		},
		{
			// Allow IPv4 packets arriving from internal router port with valid source address.
			Priority: ovnRouterPolicyPeerAllowPriority,
			Match:    fmt.Sprintf(`(inport == "%s" && ip4 && ip4.src == $%s_ip4)`, intRouterPort, addrSetPrefix),
			Action:   "allow",
		},
		{
			// Drop all other traffic arriving from internal router port.
			// This prevents packets with a source address that is not valid to be dropped, and ensures
			// that we can use the internal address set in ACL rules and trust that this represents all
			// possible routed traffic from the internal network.
			Priority: ovnRouterPolicyPeerDropPriority,
			Match:    fmt.Sprintf(`(inport == "%s")`, intRouterPort),
			Action:   "drop",
		},
	}

	// Add rules to drop inbound traffic arriving on external uplink port from peer connection addresses.
	// This prevents source address spoofing of peer connection routes from the external network, which in
	// turn allows us to use the peer connection's address set for referencing traffic from the peer in ACL.
	if uplink != nil {
		policies = transitSourcePolicies(intRouterPort, addrSetPrefix)
	}

	err = n.forPeers(func(targetOVNNet *ovn) error {
		if slices.Contains(excludePeers, targetOVNNet.ID()) {
			return nil // Don't setup rules for this peer network connection.
		}

		targetAddrSetPrefix := acl.OVNIntSwitchPortGroupAddressSetPrefix(targetOVNNet.ID())
		if uplink != nil {
			policies = append(policies, transitLocalPolicies(targetAddrSetPrefix)...)
		}

		// Associate the rules with the local peering port so we can identify them later if needed.
		comment := n.getLogicalRouterPeerPortName(targetOVNNet.ID())
		policies = append(policies, openvswitch.OVNRouterPolicy{
			Priority: ovnRouterPolicyPeerDropPriority,
			Match:    fmt.Sprintf(`(inport == "%s" && ip6 && ip6.src == $%s_ip6) // %s`, extRouterPort, targetAddrSetPrefix, comment),
			Action:   "drop",
		}, openvswitch.OVNRouterPolicy{
			Priority: ovnRouterPolicyPeerDropPriority,
			Match:    fmt.Sprintf(`(inport == "%s" && ip4 && ip4.src == $%s_ip4) // %s`, extRouterPort, targetAddrSetPrefix, comment),
			Action:   "drop",
		})

		return nil
	})
	if err != nil {
		return err
	}

	if uplink != nil {
		return client.ProviderTenantPolicyApply(uplink.provider(), n.providerTenant(), policies, n.transitAddresses, false)
	}

	return client.LogicalRouterPolicyApply(n.getRouterName(), policies...)
}

// providerTenant identifies the tenant ports used to install provider steering rules.
func (n *ovn) providerTenant() openvswitch.ProviderTenant {
	return openvswitch.ProviderTenant{ID: n.ID(), Router: n.getRouterName(), Internal: n.getRouterIntPortName(), DGP: n.getRouterExtPortName()}
}

// transitLocalPolicies keeps local and peered destinations off the shared transit path.
func transitLocalPolicies(set openvswitch.OVNAddressSet) []openvswitch.OVNRouterPolicy {
	policies := make([]openvswitch.OVNRouterPolicy, 0, 2)
	for _, f := range []string{"ip4", "ip6"} {
		policies = append(policies, openvswitch.OVNRouterPolicy{Priority: 200, Match: fmt.Sprintf(`%s.dst == $%s_%s`, f, set, f), Action: "allow"})
	}

	return policies
}

// transitSourcePolicies drops invalid sources before routing valid local or gateway traffic.
func transitSourcePolicies(in openvswitch.OVNRouterPort, set openvswitch.OVNAddressSet) []openvswitch.OVNRouterPolicy {
	policies := transitLocalPolicies(set)
	for _, family := range []string{"ip4", "ip6"} {
		policies = append(policies, openvswitch.OVNRouterPolicy{
			Priority: ovnRouterPolicyPeerDropPriority,
			Match:    fmt.Sprintf(`inport == %q && %s && %s.src != $%s_%s`, in, family, family, set, family),
			Action:   "drop",
		})
	}

	return policies
}
