package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/canonical/lxd/client"
	"github.com/canonical/lxd/lxd/cluster"
	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/db/query"
	"github.com/canonical/lxd/lxd/instance/instancetype"
	"github.com/canonical/lxd/lxd/network/openvswitch"
	"github.com/canonical/lxd/lxd/request"
	"github.com/canonical/lxd/lxd/util"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/revert"
)

// forwardFlattenVIPs flattens forwards into format compatible with OVN load balancers.
func (n *ovn) forwardFlattenVIPs(listenAddress net.IP, defaultTargetAddress net.IP, portMaps []*forwardPortMap) []openvswitch.OVNLoadBalancerVIP {
	var vips []openvswitch.OVNLoadBalancerVIP

	if defaultTargetAddress != nil {
		vips = append(vips, openvswitch.OVNLoadBalancerVIP{
			ListenAddress: listenAddress,
			Targets:       []openvswitch.OVNLoadBalancerTarget{{Address: defaultTargetAddress}},
		})
	}

	for _, portMap := range portMaps {
		targetPortsLen := len(portMap.target.ports)

		for i, lp := range portMap.listenPorts {
			targetPort := lp // Default to using same port as listen port for target port.

			if targetPortsLen == 1 {
				// If a single target port is specified, forward all listen ports to it.
				targetPort = portMap.target.ports[0]
			} else if targetPortsLen > 1 {
				// If more than 1 target port specified, use listen port index to get the
				// target port to use.
				targetPort = portMap.target.ports[i]
			}

			vips = append(vips, openvswitch.OVNLoadBalancerVIP{
				ListenAddress: listenAddress,
				Protocol:      portMap.protocol,
				ListenPort:    lp,
				Targets: []openvswitch.OVNLoadBalancerTarget{
					{
						Address: portMap.target.address,
						Port:    targetPort,
					},
				},
			})
		}
	}

	return vips
}

// forwardValidate validates the forward request.
func (n *ovn) forwardValidate(listenAddress net.IP, forward api.NetworkForwardPut, forwardID int64) ([]*forwardPortMap, error) {
	err := n.checkAddressNotInOVNRange(listenAddress)
	if err != nil {
		return nil, err
	}

	portMaps, err := n.common.forwardValidate(listenAddress, forward)
	if err != nil || forward.Config["target_instance"] == "" {
		return portMaps, err
	}

	err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		return n.forwardNATValidate(ctx, tx, listenAddress, forwardID, forward)
	})
	if err != nil {
		return nil, err
	}

	return portMaps, nil
}

// forwardNATValidate must run in the same transaction as a forward write to prevent duplicate targets.
func (n *ovn) forwardNATValidate(ctx context.Context, tx *db.ClusterTx, listenAddress net.IP, forwardID int64, forward api.NetworkForwardPut) error {
	family := "ipv4"
	if listenAddress.To4() == nil {
		family = "ipv6"
	}

	if shared.IsFalseOrEmpty(n.config[family+".nat"]) {
		return fmt.Errorf("Network %q requires %s.nat=true for instance-targeted forwards", n.name, family)
	}

	subnetAddress := n.config[family+".address"]
	if subnetAddress != "" {
		_, subnet, err := net.ParseCIDR(subnetAddress)
		if err != nil {
			return fmt.Errorf("Failed parsing network subnet: %w", err)
		}

		if subnet.Contains(listenAddress) {
			return errors.New("Listen address cannot be within the network subnet for an instance-targeted forward")
		}
	}

	uplinkAddress := n.config["volatile.network."+family+".address"]
	if uplinkAddress != "" {
		uplinkIP := net.ParseIP(uplinkAddress)
		if uplinkIP == nil {
			return fmt.Errorf("Invalid network uplink address %q", uplinkAddress)
		}

		if listenAddress.Equal(uplinkIP) {
			return errors.New("Listen address cannot be the network uplink address for an instance-targeted forward")
		}
	}

	instanceName := forward.Config["target_instance"]
	deviceName := forward.Config["target_device"]
	inst, err := dbCluster.GetInstance(ctx, tx.Tx(), n.project, instanceName)
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return api.StatusErrorf(http.StatusBadRequest, "Instance %q does not exist in project %q", instanceName, n.project)
	}

	if err != nil {
		return fmt.Errorf("Failed loading target instance: %w", err)
	}

	instances, err := tx.InstancesToInstanceArgs(ctx, true, *inst)
	if err != nil {
		return fmt.Errorf("Failed loading target instance devices: %w", err)
	}

	args, found := instances[inst.ID]
	if !found {
		return fmt.Errorf("Failed loading target instance %q", instanceName)
	}

	devices := instancetype.ExpandInstanceDevices(args.Devices, args.Profiles)
	device, found := devices[deviceName]
	if !found || device["type"] != "nic" || !NICUsesNetwork(device, &api.Network{Name: n.name}) {
		return fmt.Errorf("Device %q is not a NIC connected to network %q", deviceName, n.name)
	}

	return query.Scan(ctx, tx.Tx(), `
SELECT networks_forwards.listen_address
FROM networks_forwards_instances
JOIN networks_forwards ON networks_forwards.id = networks_forwards_instances.network_forward_id
WHERE networks_forwards_instances.instance_id = ? AND networks_forwards_instances.device_name = ? AND networks_forwards.id != ?
`, func(scan func(dest ...any) error) error {
		var existingAddress string
		err := scan(&existingAddress)
		if err != nil {
			return err
		}

		existingIP := net.ParseIP(existingAddress)
		if existingIP == nil {
			return fmt.Errorf("Invalid existing forward listen address %q", existingAddress)
		}

		if (existingIP.To4() != nil) == (listenAddress.To4() != nil) {
			return fmt.Errorf("Instance %q device %q already has a forward for %s", instanceName, deviceName, family)
		}

		return nil
	}, inst.ID, deviceName, forwardID)
}

// ForwardCreate creates a network forward.
func (n *ovn) ForwardCreate(forward api.NetworkForwardsPost, clientType request.ClientType) (net.IP, error) {
	revert := revert.New()
	defer revert.Fail()

	var err error

	// Convert listen address to net.IP.
	listenIPAddress := net.ParseIP(forward.ListenAddress)
	if listenIPAddress == nil {
		return nil, fmt.Errorf("Failed parsing %q: Invalid IP representation", forward.ListenAddress)
	}

	if clientType == request.ClientTypeNormal {
		memberSpecific := false // OVN doesn't support per-member forwards.

		listenIPAddress, err = n.allocateUplinkAddress(listenIPAddress)
		if err != nil {
			return nil, err
		}

		// If address was automatically allocated, update the forward's listen address.
		forward.ListenAddress = listenIPAddress.String()

		portMaps, err := n.forwardValidate(listenIPAddress, forward.NetworkForwardPut, -1)
		if err != nil {
			return nil, err
		}

		if forward.Config["target_instance"] != "" {
			return nil, api.StatusErrorf(http.StatusNotImplemented, "Instance-targeted forwards are not yet supported")
		}

		client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
		if err != nil {
			return nil, fmt.Errorf("Failed getting OVN client: %w", err)
		}

		var forwardID int64

		err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			// Create forward DB record.
			forwardID, err = tx.CreateNetworkForward(ctx, n.ID(), memberSpecific, &forward)

			return err
		})
		if err != nil {
			return nil, err
		}

		revert.Add(func() {
			_ = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.DeleteNetworkForward(ctx, n.ID(), forwardID)
			})

			_ = client.LoadBalancerDelete(n.getLoadBalancerName(forward.ListenAddress))

			bgpOwner, err := n.bgpOwner()
			if err == nil {
				_ = n.forwardBGPSetupPrefixes(bgpOwner)
			}
		})

		vips := n.forwardFlattenVIPs(net.ParseIP(forward.ListenAddress), net.ParseIP(forward.Config["target_address"]), portMaps)

		err = client.LoadBalancerApply(n.getLoadBalancerName(forward.ListenAddress), []openvswitch.OVNRouter{n.getRouterName()}, []openvswitch.OVNSwitch{n.getIntSwitchName()}, vips...)
		if err != nil {
			return nil, fmt.Errorf("Failed applying OVN load balancer: %w", err)
		}

		// Notify all other members to refresh their BGP prefixes.
		notifier, err := cluster.NewOperationNotifier(n.state, n.state.Endpoints.NetworkCert(), n.state.ServerCert(), cluster.NotifyAll)
		if err != nil {
			return nil, err
		}

		err = notifier(func(member db.NodeInfo, client lxd.InstanceServer) error {
			op, err := client.UseProject(n.project).CreateNetworkForward(n.name, forward)
			if err == nil {
				err = op.Wait()
			}

			return err
		})
		if err != nil {
			return nil, err
		}
	}

	// Refresh exported BGP prefixes on local member.
	bgpOwner, err := n.bgpOwner()
	if err != nil {
		return nil, fmt.Errorf("Failed determining the BGP owner for the address forwards: %w", err)
	}

	err = n.forwardBGPSetupPrefixes(bgpOwner)
	if err != nil {
		return nil, fmt.Errorf("Failed applying BGP prefixes for address forwards: %w", err)
	}

	revert.Success()
	return listenIPAddress, nil
}

// ForwardUpdate updates a network forward.
func (n *ovn) ForwardUpdate(listenAddress string, req api.NetworkForwardPut, clientType request.ClientType) error {
	revert := revert.New()
	defer revert.Fail()

	if clientType == request.ClientTypeNormal {
		memberSpecific := false // OVN doesn't support per-member forwards.

		var curForwardID int64
		var curForward *api.NetworkForward

		err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error

			curForwardID, curForward, err = tx.GetNetworkForward(ctx, n.ID(), memberSpecific, listenAddress)

			return err
		})
		if err != nil {
			return err
		}

		portMaps, err := n.forwardValidate(net.ParseIP(curForward.ListenAddress), req, curForwardID)
		if err != nil {
			return err
		}

		if req.Config["target_instance"] != "" {
			return api.StatusErrorf(http.StatusNotImplemented, "Instance-targeted forwards are not yet supported")
		}

		curForwardEtagHash, err := util.EtagHash(curForward.Etag())
		if err != nil {
			return err
		}

		newForward := api.NetworkForward{
			ListenAddress: curForward.ListenAddress,
		}

		newForward.SetWritable(req)

		newForwardEtagHash, err := util.EtagHash(newForward.Etag())
		if err != nil {
			return err
		}

		if curForwardEtagHash == newForwardEtagHash {
			return nil // Nothing has changed.
		}

		client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
		if err != nil {
			return fmt.Errorf("Failed getting OVN client: %w", err)
		}

		vips := n.forwardFlattenVIPs(net.ParseIP(newForward.ListenAddress), net.ParseIP(newForward.Config["target_address"]), portMaps)
		err = client.LoadBalancerApply(n.getLoadBalancerName(newForward.ListenAddress), []openvswitch.OVNRouter{n.getRouterName()}, []openvswitch.OVNSwitch{n.getIntSwitchName()}, vips...)
		if err != nil {
			return fmt.Errorf("Failed applying OVN load balancer: %w", err)
		}

		revert.Add(func() {
			// Apply old settings to OVN on failure.
			portMaps, err := n.forwardValidate(net.ParseIP(curForward.ListenAddress), curForward.Writable(), curForwardID)
			if err == nil {
				vips := n.forwardFlattenVIPs(net.ParseIP(curForward.ListenAddress), net.ParseIP(curForward.Config["target_address"]), portMaps)
				_ = client.LoadBalancerApply(n.getLoadBalancerName(curForward.ListenAddress), []openvswitch.OVNRouter{n.getRouterName()}, []openvswitch.OVNSwitch{n.getIntSwitchName()}, vips...)

				bgpOwner, err := n.bgpOwner()
				if err == nil {
					_ = n.forwardBGPSetupPrefixes(bgpOwner)
				}
			}
		})

		err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateNetworkForward(ctx, n.ID(), curForwardID, newForward.Writable())
		})
		if err != nil {
			return err
		}

		revert.Add(func() {
			_ = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.UpdateNetworkForward(ctx, n.ID(), curForwardID, curForward.Writable())
			})
		})

		// Notify all other members to refresh their BGP prefixes.
		notifier, err := cluster.NewOperationNotifier(n.state, n.state.Endpoints.NetworkCert(), n.state.ServerCert(), cluster.NotifyAll)
		if err != nil {
			return err
		}

		err = notifier(func(member db.NodeInfo, client lxd.InstanceServer) error {
			op, err := client.UseProject(n.project).UpdateNetworkForward(n.name, curForward.ListenAddress, req, "")
			if err == nil {
				err = op.Wait()
			}

			return err
		})
		if err != nil {
			return err
		}
	}

	// Refresh exported BGP prefixes on local member.
	bgpOwner, err := n.bgpOwner()
	if err != nil {
		return fmt.Errorf("Failed determining the BGP owner for the address forwards: %w", err)
	}

	err = n.forwardBGPSetupPrefixes(bgpOwner)
	if err != nil {
		return fmt.Errorf("Failed applying BGP prefixes for address forwards: %w", err)
	}

	revert.Success()
	return nil
}

// ForwardDelete deletes a network forward.
func (n *ovn) ForwardDelete(listenAddress string, clientType request.ClientType) error {
	if clientType == request.ClientTypeNormal {
		memberSpecific := false // OVN doesn't support per-member forwards.

		var forwardID int64
		var forward *api.NetworkForward

		err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error

			forwardID, forward, err = tx.GetNetworkForward(ctx, n.ID(), memberSpecific, listenAddress)

			return err
		})
		if err != nil {
			return err
		}

		client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
		if err != nil {
			return fmt.Errorf("Failed getting OVN client: %w", err)
		}

		err = client.LoadBalancerDelete(n.getLoadBalancerName(forward.ListenAddress))
		if err != nil {
			return fmt.Errorf("Failed deleting OVN load balancer: %w", err)
		}

		err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.DeleteNetworkForward(ctx, n.ID(), forwardID)
		})
		if err != nil {
			return err
		}

		// Notify all other members to refresh their BGP prefixes.
		notifier, err := cluster.NewOperationNotifier(n.state, n.state.Endpoints.NetworkCert(), n.state.ServerCert(), cluster.NotifyAll)
		if err != nil {
			return err
		}

		err = notifier(func(member db.NodeInfo, client lxd.InstanceServer) error {
			op, err := client.UseProject(n.project).DeleteNetworkForward(n.name, forward.ListenAddress)
			if err == nil {
				err = op.Wait()
			}

			return err
		})
		if err != nil {
			return err
		}
	}

	// Refresh exported BGP prefixes on local member.
	bgpOwner, err := n.bgpOwner()
	if err != nil {
		return fmt.Errorf("Failed determining the BGP owner for the address forwards: %w", err)
	}

	err = n.forwardBGPSetupPrefixes(bgpOwner)
	if err != nil {
		return fmt.Errorf("Failed applying BGP prefixes for address forwards: %w", err)
	}

	return nil
}
