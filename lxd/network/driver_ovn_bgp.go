package network

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strconv"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/validate"
)

// ovnBGP represents a host-backed OVN BGP uplink.
type ovnBGP struct {
	common
	createRollback bool
}

var ovnBGPProviderName = regexp.MustCompile(`^[a-z][a-z0-9]{0,7}$`)

// DBType returns the persisted network type.
func (n *ovnBGP) DBType() db.NetworkType {
	return db.NetworkTypeOVNBGP
}

// FillConfig assigns the default routing tables for a new uplink.
func (n *ovnBGP) FillConfig(config map[string]string) error {
	if config["vrf.learn.table"] == "" {
		config["vrf.learn.table"] = "100"
	}

	if config["vrf.export.table"] == "" {
		config["vrf.export.table"] = "200"
	}

	return nil
}

// ovnBGPTableID validates a non-reserved Linux routing table number.
func ovnBGPTableID(value string) error {
	table, err := strconv.ParseUint(value, 10, 32)
	if err != nil {
		return err
	}

	if table == 0 || (table >= 253 && table <= 255) || table == 0xFFFFFFFF {
		return fmt.Errorf("Routing table ID %d is reserved", table)
	}

	if value != strconv.FormatUint(table, 10) {
		return errors.New("Routing table ID must be a decimal number without leading zeros")
	}

	return nil
}

// Validate checks the uplink config and the address ranges available to tenant gateways.
func (n *ovnBGP) Validate(config map[string]string) error {
	err := n.validate(config, map[string]func(string) error{
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=provider)
		//
		// ---
		//  type: string
		//  required: yes
		//  scope: global
		//  shortdesc: Immutable provider name used for the BIRD interfaces and VRFs
		"provider": func(value string) error {
			if !ovnBGPProviderName.MatchString(value) {
				return errors.New("Provider must match [a-z][a-z0-9]{0,7}")
			}

			return nil
		},
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=parent)
		//
		// ---
		//  type: string
		//  required: yes
		//  scope: local
		//  shortdesc: Existing OVS bridge connected to the fabric
		"parent": validate.Required(validate.IsNotEmpty, validate.IsInterfaceName),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=vlan)
		//
		// ---
		//  type: integer
		//  scope: local
		//  shortdesc: Fabric VLAN ID on the parent bridge
		"vlan": validate.Optional(validate.IsNetworkVLAN),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=vrf.learn.table)
		//
		// ---
		//  type: integer
		//  defaultdesc: `100`
		//  scope: global
		//  shortdesc: Kernel routing table for routes learned from the fabric
		"vrf.learn.table": ovnBGPTableID,
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=vrf.export.table)
		//
		// ---
		//  type: integer
		//  defaultdesc: `200`
		//  scope: global
		//  shortdesc: Kernel routing table for OVN advertisements
		"vrf.export.table": ovnBGPTableID,
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=mtu)
		//
		// ---
		//  type: integer
		//  scope: global
		//  shortdesc: Uplink MTU
		"mtu": validate.Optional(validate.IsNetworkMTU),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=dns.nameservers)
		//
		// ---
		//  type: string
		//  scope: global
		//  shortdesc: Comma-separated DNS server addresses for tenant networks
		"dns.nameservers": validate.Optional(validate.IsListOf(validate.IsNetworkAddress)),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=ipv4.routes)
		//
		// ---
		//  type: string
		//  scope: global
		//  shortdesc: IPv4 prefixes authorized for public allocations
		"ipv4.routes": validate.Optional(validate.IsListOf(validate.IsNetworkV4)),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=ipv6.routes)
		//
		// ---
		//  type: string
		//  scope: global
		//  shortdesc: IPv6 prefixes authorized for public allocations
		"ipv6.routes": validate.Optional(validate.IsListOf(validate.IsNetworkV6)),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=ipv4.ovn.ranges)
		//
		// ---
		//  type: string
		//  scope: global
		//  shortdesc: IPv4 ranges reserved for tenant gateways
		"ipv4.ovn.ranges": validate.Optional(validate.IsListOf(validate.IsNetworkRangeV4)),
		// lxdmeta:generate(entities=network-ovn-bgp; group=network-conf; key=ipv6.ovn.ranges)
		//
		// ---
		//  type: string
		//  scope: global
		//  shortdesc: IPv6 ranges reserved for tenant gateways
		"ipv6.ovn.ranges": validate.Optional(validate.IsListOf(validate.IsNetworkRangeV6)),
	})
	if err != nil {
		return err
	}

	if config["vrf.learn.table"] == config["vrf.export.table"] {
		return errors.New("Learn and export routing tables must be distinct")
	}

	for _, family := range []string{"ipv4", "ipv6"} {
		ranges := config[family+".ovn.ranges"]
		if ranges == "" {
			continue
		}

		var allowed []*net.IPNet
		for _, route := range shared.SplitNTrimSpace(config[family+".routes"], ",", -1, true) {
			_, subnet, err := net.ParseCIDR(route)
			if err != nil {
				return err
			}

			allowed = append(allowed, subnet)
		}

		if len(allowed) == 0 {
			return fmt.Errorf("%s.ovn.ranges requires %s.routes", family, family)
		}

		poolRanges, err := shared.ParseIPRanges(ranges)
		if err != nil {
			return fmt.Errorf("Invalid %s.ovn.ranges: %w", family, err)
		}

		for _, r := range poolRanges {
			contained := slices.ContainsFunc(allowed, func(subnet *net.IPNet) bool {
				return subnet.Contains(r.Start) && subnet.Contains(r.End)
			})
			if !contained {
				return fmt.Errorf("Gateway range %q is outside %s.routes", r, family)
			}
		}
	}

	return nil
}
