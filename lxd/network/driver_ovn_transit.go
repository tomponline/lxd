package network

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"

	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/network/openvswitch"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
)

// transitUplink returns the provider for a tenant using shared transit.
func (n *ovn) transitUplink() (*ovnBGP, error) {
	u, err := LoadByName(n.state, api.ProjectDefaultName, n.config["network"])
	if err != nil {
		return nil, err
	}

	p, _ := u.(*ovnBGP)
	return p, nil
}

// transitGatewayRanges intersects the uplink gateway pool with the project's authorized prefixes.
func transitGatewayRanges(value string, restricted []*net.IPNet) ([]*shared.IPRange, error) {
	ranges, err := shared.ParseIPRanges(value)
	if err != nil {
		return nil, err
	}

	if restricted == nil {
		return ranges, nil
	}

	var allowed []*shared.IPRange
	for _, r := range ranges {
		for _, sub := range restricted {
			if (r.Start.To4() == nil) != (sub.IP.To4() == nil) {
				continue
			}

			last := bytes.Clone(sub.IP.Mask(sub.Mask))
			for i := range last {
				last[i] |= ^sub.Mask[i]
			}

			start, end := r.Start.To16(), r.End.To16()
			if bytes.Compare(start, sub.IP.To16()) < 0 {
				start = sub.IP.To16()
			}

			if bytes.Compare(end, net.IP(last).To16()) > 0 {
				end = net.IP(last).To16()
			}

			if bytes.Compare(start, end) <= 0 {
				allowed = append(allowed, &shared.IPRange{Start: start, End: end})
			}
		}
	}

	return allowed, nil
}

// validateTransitPools rejects changes that would strand live gateway or service addresses.
func validateTransitPools(config map[string]string, rows []db.OVNUplinkAddress) error {
	for _, family := range []string{"ipv4", "ipv6"} {
		var routes []*net.IPNet
		var ranges []*shared.IPRange
		var err error
		if config[family+".routes"] != "" {
			routes, err = shared.ParseNetworks(config[family+".routes"])
			if err != nil {
				return err
			}
		}

		if config[family+".ovn.ranges"] != "" {
			ranges, err = shared.ParseIPRanges(config[family+".ovn.ranges"])
			if err != nil {
				return err
			}
		}

		for _, row := range rows {
			ip := net.ParseIP(row.Address)
			if ip == nil {
				return fmt.Errorf("Invalid allocated address %q", row.Address)
			}

			if (family == "ipv4") != (ip.To4() != nil) {
				continue
			}

			if !slices.ContainsFunc(routes, func(r *net.IPNet) bool { return r.Contains(ip) }) {
				return fmt.Errorf("Allocated address %q would fall outside %s.routes", ip, family)
			}

			if row.Kind == "volatile.network."+family+".address" && !slices.ContainsFunc(ranges, func(r *shared.IPRange) bool { return r.ContainsIP(ip) }) {
				return fmt.Errorf("Allocated gateway %q would fall outside %s.ovn.ranges", ip, family)
			}
		}
	}

	return nil
}

// checkTransitVIP rechecks the public pool inside the VIP insertion transaction.
func (n *ovn) checkTransitVIP(ctx context.Context, tx *db.ClusterTx, address string) error {
	_, uplink, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, n.config["network"])
	if err != nil {
		return err
	}

	if uplink.Type != "ovn-bgp" {
		return nil
	}

	return validateTransitPools(uplink.Config, []db.OVNUplinkAddress{{Address: address}})
}

// transitReservationUsage counts charges excluding the gateway reservation being replaced.
func transitReservationUsage(rows []db.OVNUplinkAddress, id int64, project string, family string) ([]net.IP, int) {
	var taken []net.IP
	used := 0
	for _, row := range rows {
		ip := net.ParseIP(row.Address)
		if (family == "ipv4") != (ip.To4() != nil) {
			continue
		}

		if row.NetworkID != id {
			taken = append(taken, ip)
		}

		if row.Project == project && (row.Kind == "forward" || row.Kind == "load-balancer" || (row.NetworkID != id && row.Kind == "volatile.network."+family+".address")) {
			used++
		}
	}

	return taken, used
}

// setupTransitPort reserves SNAT addresses independently of the DGP's link-local address.
func (n *ovn) setupTransitPort(u *ovnBGP) (*ovnUplinkVars, error) {
	p := u.provider()
	mac, lla := p.TenantPort(n.ID())
	v := &ovnUplinkVars{transit: &p, dgpMAC: mac, dgpAddress: lla}
	for _, s := range shared.SplitNTrimSpace(u.config["dns.nameservers"], ",", -1, true) {
		ip := net.ParseIP(s)
		if ip.To4() == nil {
			v.dnsIPv6 = append(v.dnsIPv6, ip)
		} else {
			v.dnsIPv4 = append(v.dnsIPv4, ip)
		}
	}

	var saved map[string]string
	err := n.state.DB.Cluster.Transaction(n.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		pr, err := dbCluster.GetProject(ctx, tx.Tx(), n.project)
		if err != nil {
			return err
		}

		project, err := pr.ToAPI(ctx, tx.Tx())
		if err != nil {
			return err
		}

		restricted, err := n.projectRestrictedSubnets(project, u.Name())
		if err != nil {
			return err
		}

		rows, err := tx.GetOVNUplinkAddresses(ctx, u.Name())
		if err != nil {
			return err
		}

		_, uplink, _, err := tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, u.Name())
		if err != nil {
			return err
		}

		cfg := maps.Clone(n.config)
		for _, family := range []string{"ipv4", "ipv6"} {
			if cfg[family+".address"] == "none" || cfg[family+".address"] == "" {
				continue
			}

			key := "volatile.network." + family + ".address"
			ranges, err := transitGatewayRanges(uplink.Config[family+".ovn.ranges"], restricted)
			if err != nil {
				return err
			}

			allocated, used := transitReservationUsage(rows, n.ID(), n.project, family)
			limit := project.Config["limits.networks.uplink_ips."+family+"."+u.Name()]
			if limit != "" {
				quota, err := strconv.Atoi(limit)
				if err != nil {
					return err
				}

				if used >= quota {
					return errors.New("Project quota for uplink IPs is exhausted")
				}
			}

			ip := net.ParseIP(cfg[key])
			if ip == nil {
				ip, err = n.uplinkAllocateIP(ranges, allocated)
				if err != nil {
					return err
				}

				cfg[key] = ip.String()
			} else if !slices.ContainsFunc(ranges, func(r *shared.IPRange) bool { return r.ContainsIP(ip) }) {
				return fmt.Errorf("Gateway address %q outside authorized %s ranges", ip, family)
			} else if slices.ContainsFunc(allocated, ip.Equal) {
				return fmt.Errorf("Gateway address %q is already allocated", ip)
			}

			if family == "ipv4" {
				v.routerExtPortIPv4Net = ip.String() + "/32"
				v.routerExtGwIPv4 = p.DownlinkAddress()
			} else {
				v.routerExtPortIPv6Net = ip.String() + "/128"
				v.routerExtGwIPv6 = p.DownlinkAddress()
			}
		}

		saved = cfg
		if maps.Equal(cfg, n.config) {
			return nil
		}

		return tx.UpdateNetwork(ctx, n.project, n.name, n.description, cfg)
	})
	if err != nil {
		return nil, err
	}

	n.config = saved
	return v, nil
}

// transitAddresses returns the configured external sources of gateway-owned ingress policies.
func (n *ovn) transitAddresses() ([]net.IP, error) {
	var ips []net.IP
	err := n.state.DB.Cluster.Transaction(n.state.ShutdownCtx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, current, _, err := tx.GetNetworkInAnyState(ctx, n.project, n.name)
		if err != nil {
			return err
		}

		for _, f := range []string{"ipv4", "ipv6"} {
			if shared.IsTrue(current.Config[f+".nat"]) && current.Config[f+".address"] != "none" && current.Config[f+".address"] != "" {
				a := current.Config[f+".nat.address"]
				if a == "" {
					a = current.Config["volatile.network."+f+".address"]
				}

				ip := net.ParseIP(a)
				if ip != nil {
					ips = append(ips, ip)
				}
			}
		}

		f, err := tx.GetNetworkForwardListenAddresses(ctx, n.ID(), false)
		if err != nil {
			return err
		}

		l, err := tx.GetNetworkLoadBalancerListenAddresses(ctx, n.ID(), false)
		if err != nil {
			return err
		}

		for _, sources := range []map[int64]string{f, l} {
			for _, s := range sources {
				ips = append(ips, net.ParseIP(s))
			}
		}

		return nil
	})
	return ips, err
}

// refreshTransitPolicies rebuilds tenant steering from current provider membership and addresses.
func (n *ovn) refreshTransitPolicies() error {
	c, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
	if err != nil {
		return err
	}

	return n.logicalRouterPolicySetup(c)
}

// bgpSetup leaves transit prefix origination to OVN and the deployment routing daemon.
func (n *ovn) bgpSetup(old map[string]string, owner ovnBGPOwner, lb bool) error {
	if owner.transit {
		return n.refreshTransitPolicies()
	}

	return n.common.bgpSetup(old, owner.name, lb)
}

// bgpClear removes only routes originated by LXD's BGP server.
func (n *ovn) bgpClear(config map[string]string, owner ovnBGPOwner) error {
	if owner.transit {
		return nil
	}

	return n.common.bgpClear(config, owner.name)
}

// forwardBGPSetupPrefixes steers transit forward addresses or refreshes LXD's advertisements.
func (n *ovn) forwardBGPSetupPrefixes(owner ovnBGPOwner) error {
	if owner.transit {
		return n.refreshTransitPolicies()
	}

	return n.common.forwardBGPSetupPrefixes(owner.name)
}

// loadBalancerBGPSetupPrefixes steers transit VIPs or refreshes LXD's advertisements.
func (n *ovn) loadBalancerBGPSetupPrefixes(owner ovnBGPOwner) error {
	if owner.transit {
		return n.refreshTransitPolicies()
	}

	return n.common.loadBalancerBGPSetupPrefixes(owner.name)
}
