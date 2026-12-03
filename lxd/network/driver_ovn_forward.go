package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"reflect"
	"slices"

	"github.com/canonical/lxd/client"
	"github.com/canonical/lxd/lxd/cluster"
	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/db/query"
	"github.com/canonical/lxd/lxd/instance"
	"github.com/canonical/lxd/lxd/instance/instancetype"
	"github.com/canonical/lxd/lxd/network/openvswitch"
	"github.com/canonical/lxd/lxd/request"
	"github.com/canonical/lxd/lxd/state"
	"github.com/canonical/lxd/lxd/util"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/logger"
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

// natDistributed reports whether a forward can use distributed NAT on the instance's member.
func natDistributed(uplinkConfig map[string]string, members []db.NodeInfo, member db.NodeInfo) bool {
	if !slices.Contains([]string{"", "l2proxy"}, uplinkConfig["ovn.ingress_mode"]) || member.State == db.ClusterMemberStateEvacuated {
		return false
	}

	for _, m := range members {
		if slices.Contains(m.Roles, db.ClusterRoleOVNChassis) {
			return slices.Contains(member.Roles, db.ClusterRoleOVNChassis)
		}
	}

	return true
}

type forwardNATState struct {
	nat       *openvswitch.OVNRouterNAT
	instance  string
	device    string
	member    string
	placement string
}

func networkForwardTargetInstance(ctx context.Context, tx *db.ClusterTx, forwardID int64, projectName string) (*dbCluster.Instance, error) {
	instanceID, err := tx.GetNetworkForwardTargetInstanceID(ctx, forwardID)
	if err != nil {
		return nil, err
	}

	instances, err := dbCluster.GetInstances(ctx, tx.Tx(), dbCluster.InstanceFilter{ID: &instanceID})
	if err != nil {
		return nil, fmt.Errorf("Failed loading target instance by ID: %w", err)
	}

	if len(instances) != 1 {
		return nil, fmt.Errorf("Expected one target instance with ID %d, got %d", instanceID, len(instances))
	}

	if instances[0].Project != projectName {
		return nil, fmt.Errorf("Target instance ID %d belongs to project %q instead of %q", instanceID, instances[0].Project, projectName)
	}

	return &instances[0], nil
}

// forwardNATUpdateForInstance reapplies this network's forwards targeting the instance.
func (n *ovn) forwardNATUpdateForInstance(instanceID int) error {
	var listenAddresses []string
	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		listenAddresses, err = query.SelectStrings(ctx, tx.Tx(), `
SELECT networks_forwards.listen_address
FROM networks_forwards
JOIN networks_forwards_instances ON networks_forwards_instances.network_forward_id = networks_forwards.id
WHERE networks_forwards.network_id = ? AND networks_forwards_instances.instance_id = ?
`, n.ID(), instanceID)
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed loading instance-targeted network forwards: %w", err)
	}

	return n.forwardNATUpdate(listenAddresses)
}

// forwardNATUpdateForLocalInstances reapplies this network's forwards targeting local instances.
func (n *ovn) forwardNATUpdateForLocalInstances() error {
	var listenAddresses []string
	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		listenAddresses, err = query.SelectStrings(ctx, tx.Tx(), `
SELECT networks_forwards.listen_address
FROM networks_forwards
JOIN networks_forwards_instances ON networks_forwards_instances.network_forward_id = networks_forwards.id
JOIN instances ON instances.id = networks_forwards_instances.instance_id
WHERE networks_forwards.network_id = ? AND instances.node_id = ?
`, n.ID(), tx.GetNodeID())
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed loading local instance-targeted network forwards: %w", err)
	}

	return n.forwardNATUpdate(listenAddresses)
}

// forwardNATCleanupLoadBalancers removes stale NAT rules for LB-mode forwards.
func (n *ovn) forwardNATCleanupLoadBalancers() error {
	var listenAddresses []string
	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		listenAddresses, err = query.SelectStrings(ctx, tx.Tx(), `
SELECT networks_forwards.listen_address
FROM networks_forwards
LEFT JOIN networks_forwards_instances ON networks_forwards_instances.network_forward_id = networks_forwards.id
WHERE networks_forwards.network_id = ? AND networks_forwards_instances.network_forward_id IS NULL
`, n.ID())
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed loading load-balancer network forwards: %w", err)
	}

	if len(listenAddresses) == 0 {
		return nil
	}

	listenIPs := make([]net.IP, 0, len(listenAddresses))
	candidates := make(map[string]struct{}, len(listenAddresses))
	for _, listenAddress := range listenAddresses {
		listenIP := net.ParseIP(listenAddress)
		if listenIP == nil {
			return fmt.Errorf("Invalid forward listen address %q", listenAddress)
		}

		listenIPs = append(listenIPs, listenIP)
		candidates[listenAddress] = struct{}{}
	}

	client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
	if err != nil {
		return fmt.Errorf("Failed getting OVN client: %w", err)
	}

	err = client.LogicalRouterDNATSNATDelete(n.getRouterName(), listenIPs...)
	if err != nil {
		return fmt.Errorf("Failed deleting stale network forward NAT rules: %w", err)
	}

	// A forward may have switched to NAT mode while the batch was being deleted.
	var natAddresses []string
	err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		natAddresses, err = query.SelectStrings(ctx, tx.Tx(), `
SELECT networks_forwards.listen_address
FROM networks_forwards
JOIN networks_forwards_instances ON networks_forwards_instances.network_forward_id = networks_forwards.id
WHERE networks_forwards.network_id = ?
`, n.ID())
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed reloading network forwards: %w", err)
	}

	for _, listenAddress := range natAddresses {
		_, found := candidates[listenAddress]
		if !found {
			continue
		}

		err = n.forwardNATApply(net.ParseIP(listenAddress))
		if err != nil {
			return fmt.Errorf("Failed updating network forward %q: %w", listenAddress, err)
		}
	}

	return nil
}

// forwardNATUpdate reapplies NAT forwards using their current database state.
func (n *ovn) forwardNATUpdate(listenAddresses []string) error {
	for _, listenAddress := range listenAddresses {
		listenIP := net.ParseIP(listenAddress)
		if listenIP == nil {
			return fmt.Errorf("Invalid forward listen address %q", listenAddress)
		}

		err := n.forwardNATApply(listenIP)
		if err != nil {
			return fmt.Errorf("Failed updating network forward %q: %w", listenAddress, err)
		}
	}

	return nil
}

// UpdateInstanceForwards reapplies NAT forwards using the instance's current database location.
func UpdateInstanceForwards(ctx context.Context, s *state.State, instanceID int) error {
	var networks []ProjectNetwork
	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		return query.Scan(ctx, tx.Tx(), `
SELECT DISTINCT projects.name, networks.name
FROM networks_forwards_instances
JOIN networks_forwards ON networks_forwards.id = networks_forwards_instances.network_forward_id
JOIN networks ON networks.id = networks_forwards.network_id
JOIN projects ON projects.id = networks.project_id
WHERE networks_forwards_instances.instance_id = ?
`, func(scan func(dest ...any) error) error {
			var network ProjectNetwork
			err := scan(&network.ProjectName, &network.NetworkName)
			if err != nil {
				return err
			}

			networks = append(networks, network)
			return nil
		}, instanceID)
	})
	if err != nil {
		return fmt.Errorf("Failed loading instance-targeted network forwards: %w", err)
	}

	for _, network := range networks {
		n, err := LoadByName(s, network.ProjectName, network.NetworkName)
		if err != nil {
			return fmt.Errorf("Failed loading network %q in project %q: %w", network.NetworkName, network.ProjectName, err)
		}

		ovnNetwork, ok := n.(*ovn)
		if !ok {
			return fmt.Errorf("Instance-targeted forwards require an OVN network, got %q", n.Type())
		}

		err = ovnNetwork.forwardNATUpdateForInstance(instanceID)
		if err != nil {
			return fmt.Errorf("Failed updating instance-targeted forwards on network %q in project %q: %w", network.NetworkName, network.ProjectName, err)
		}
	}

	return nil
}

// forwardNATDesired returns the NAT rule required by the current database and OVN state.
func (n *ovn) forwardNATDesired(client *openvswitch.OVN, listenAddress net.IP) (forwardNATState, error) {
	var forward *api.NetworkForward
	var forwardID int64
	var instance db.InstanceArgs
	var members []db.NodeInfo
	var member db.NodeInfo
	var uplink *api.Network

	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		forwardID, forward, err = tx.GetNetworkForward(ctx, n.ID(), false, listenAddress.String())
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			return nil
		}

		if err != nil {
			return err
		}

		if forward.Config["target_instance"] == "" {
			return nil
		}

		inst, err := networkForwardTargetInstance(ctx, tx, forwardID, n.project)
		if err != nil {
			return fmt.Errorf("Failed loading target instance: %w", err)
		}

		instances, err := tx.InstancesToInstanceArgs(ctx, true, *inst)
		if err != nil {
			return fmt.Errorf("Failed loading target instance devices: %w", err)
		}

		var found bool
		instance, found = instances[inst.ID]
		if !found {
			return fmt.Errorf("Failed loading target instance %q", inst.Name)
		}

		members, err = tx.GetNodes(ctx)
		if err != nil {
			return fmt.Errorf("Failed getting cluster members: %w", err)
		}

		found = false
		for _, m := range members {
			if m.Name == instance.Node {
				member = m
				found = true
				break
			}
		}

		if !found {
			return fmt.Errorf("Instance member %q not found", instance.Node)
		}

		_, uplink, _, err = tx.GetNetworkInAnyState(ctx, api.ProjectDefaultName, n.config["network"])
		if err != nil {
			return fmt.Errorf("Failed loading uplink network %q: %w", n.config["network"], err)
		}

		return nil
	})
	if err != nil {
		return forwardNATState{}, err
	}

	if forward == nil || forward.Config["target_instance"] == "" {
		return forwardNATState{}, nil
	}

	instanceUUID := instance.Config["volatile.uuid"]
	if instanceUUID == "" {
		return forwardNATState{}, fmt.Errorf("Instance %q is missing volatile.uuid", instance.Name)
	}

	deviceName := forward.Config["target_device"]
	portName := n.getInstanceDevicePortName(instanceUUID, deviceName)
	addresses, err := client.LogicalSwitchPortIPs(portName)
	if err != nil {
		return forwardNATState{}, fmt.Errorf("Failed getting OVN switch port IPs: %w", err)
	}

	var logicalIP net.IP
	for _, address := range addresses {
		if (address.To4() != nil) == (listenAddress.To4() != nil) {
			logicalIP = address
			break
		}
	}

	if logicalIP == nil {
		return forwardNATState{}, nil
	}

	nat := openvswitch.OVNRouterNAT{ExternalIP: listenAddress, LogicalIP: logicalIP}
	placement := "centralized"
	if natDistributed(uplink.Config, members, member) {
		devices := instancetype.ExpandInstanceDevices(instance.Devices, instance.Profiles)
		device, found := devices[deviceName]
		if !found || device["type"] != "nic" || !NICUsesNetwork(device, &api.Network{Name: n.name}) {
			return forwardNATState{}, fmt.Errorf("Device %q is not a NIC connected to network %q", deviceName, n.name)
		}

		mac := device["hwaddr"]
		if mac == "" {
			mac = instance.Config["volatile."+deviceName+".hwaddr"]
		}

		nat.ExternalMAC, err = net.ParseMAC(mac)
		if err != nil {
			return forwardNATState{}, fmt.Errorf("Failed parsing MAC address for instance %q device %q: %w", instance.Name, deviceName, err)
		}

		nat.LogicalPort = portName
		placement = "distributed"
	}

	return forwardNATState{nat: &nat, instance: instance.Name, device: deviceName, member: member.Name, placement: placement}, nil
}

// forwardNATApply applies or removes the NAT rule using the current database state.
func (n *ovn) forwardNATApply(listenAddress net.IP) error {
	client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
	if err != nil {
		return fmt.Errorf("Failed getting OVN client: %w", err)
	}

	desired, err := n.forwardNATDesired(client, listenAddress)
	if err != nil {
		return err
	}

	const maxAttempts = 10
	for range maxAttempts {
		if desired.nat == nil {
			err = client.LogicalRouterDNATSNATDelete(n.getRouterName(), listenAddress)
		} else {
			err = client.LogicalRouterDNATSNATAdd(n.getRouterName(), *desired.nat, true)
		}

		if err != nil {
			return fmt.Errorf("Failed applying OVN NAT rule: %w", err)
		}

		current, err := n.forwardNATDesired(client, listenAddress)
		if err != nil {
			return err
		}

		if reflect.DeepEqual(desired.nat, current.nat) {
			if current.nat != nil {
				n.logger.Info("Applied instance-targeted network forward", logger.Ctx{
					"listen_address": listenAddress.String(),
					"instance":       current.instance,
					"device":         current.device,
					"member":         current.member,
					"placement":      current.placement,
				})
			}

			return nil
		}

		desired = current
	}

	return fmt.Errorf("Failed applying OVN NAT rule for %q: Forward state keeps changing", listenAddress)
}

// forwardReconcile applies the current forward mode and removes the other mode's OVN objects.
func (n *ovn) forwardReconcile(client *openvswitch.OVN, listenAddress net.IP) error {
	loadForward := func() (int64, *api.NetworkForward, error) {
		var id int64
		var forward *api.NetworkForward
		err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			id, forward, err = tx.GetNetworkForward(ctx, n.ID(), false, listenAddress.String())
			if api.StatusErrorCheck(err, http.StatusNotFound) {
				return nil
			}

			return err
		})
		return id, forward, err
	}

	const maxAttempts = 10
	for range maxAttempts {
		id, forward, err := loadForward()
		if err != nil {
			return err
		}

		switch {
		case forward == nil:
			err = client.LoadBalancerDelete(n.getLoadBalancerName(listenAddress.String()))
			if err == nil {
				err = client.LogicalRouterDNATSNATDelete(n.getRouterName(), listenAddress)
			}

		case forward.Config["target_instance"] != "":
			err = n.forwardNATApply(listenAddress)
			if err == nil {
				err = client.LoadBalancerDelete(n.getLoadBalancerName(forward.ListenAddress))
			}

		default:
			var portMaps []*forwardPortMap
			portMaps, err = n.common.forwardValidate(listenAddress, forward.Writable())
			if err == nil {
				vips := n.forwardFlattenVIPs(listenAddress, net.ParseIP(forward.Config["target_address"]), portMaps)
				err = client.LoadBalancerApply(n.getLoadBalancerName(forward.ListenAddress), []openvswitch.OVNRouter{n.getRouterName()}, []openvswitch.OVNSwitch{n.getIntSwitchName()}, vips...)
			}

			if err == nil {
				err = client.LogicalRouterDNATSNATDelete(n.getRouterName(), listenAddress)
			}
		}

		if err != nil {
			return fmt.Errorf("Failed reconciling network forward %q: %w", listenAddress, err)
		}

		currentID, currentForward, err := loadForward()
		if err != nil {
			return err
		}

		if id == currentID && reflect.DeepEqual(forward, currentForward) {
			return nil
		}
	}

	return fmt.Errorf("Failed reconciling network forward %q: Forward state keeps changing", listenAddress)
}

func (n *ovn) forwardUpdateReconciled(client *openvswitch.OVN, forwardID int64, oldForward *api.NetworkForward, newForward *api.NetworkForward, reverter *revert.Reverter) error {
	listenIP := net.ParseIP(newForward.ListenAddress)
	oldNAT := oldForward.Config["target_instance"] != ""
	newNAT := newForward.Config["target_instance"] != ""
	var savedForward *api.NetworkForward

	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		currentID, currentForward, err := tx.GetNetworkForward(ctx, n.ID(), false, oldForward.ListenAddress)
		if err != nil {
			return err
		}

		if currentID != forwardID || !reflect.DeepEqual(currentForward.Etag(), oldForward.Etag()) {
			return api.StatusErrorf(http.StatusConflict, "Network forward %q changed during update", oldForward.ListenAddress)
		}

		if newNAT {
			err := n.forwardNATValidate(ctx, tx, listenIP, forwardID, newForward.Writable())
			if err != nil {
				return err
			}
		}

		err = tx.UpdateNetworkForward(ctx, n.ID(), forwardID, newForward.Writable())
		if err != nil {
			return err
		}

		_, savedForward, err = tx.GetNetworkForward(ctx, n.ID(), false, newForward.ListenAddress)
		return err
	})
	if err != nil {
		return err
	}

	reverter.Add(func() {
		err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			currentID, currentForward, err := tx.GetNetworkForward(ctx, n.ID(), false, oldForward.ListenAddress)
			if err != nil {
				return err
			}

			if currentID != forwardID || !reflect.DeepEqual(currentForward.Etag(), savedForward.Etag()) {
				return api.StatusErrorf(http.StatusConflict, "Network forward %q changed during update", oldForward.ListenAddress)
			}

			if oldNAT {
				err := n.forwardNATValidate(ctx, tx, listenIP, forwardID, oldForward.Writable())
				if err != nil {
					return err
				}
			}

			return tx.UpdateNetworkForward(ctx, n.ID(), forwardID, oldForward.Writable())
		})
		if err != nil {
			n.logger.Error("Failed reverting network forward database record", logger.Ctx{"listen_address": oldForward.ListenAddress, "err": err})
		}

		err = n.forwardReconcile(client, listenIP)
		if err != nil {
			n.logger.Error("Failed reverting network forward OVN state", logger.Ctx{"listen_address": oldForward.ListenAddress, "err": err})
		}

		bgpOwner, err := n.bgpOwner()
		if err == nil {
			err = n.forwardBGPSetupPrefixes(bgpOwner)
		}

		if err != nil {
			n.logger.Error("Failed reverting network forward BGP prefixes", logger.Ctx{"listen_address": oldForward.ListenAddress, "err": err})
		}
	})

	err = n.forwardReconcile(client, listenIP)
	if err != nil {
		return fmt.Errorf("Failed applying instance-targeted network forward update: %w", err)
	}

	return nil
}

// InstanceDevicePortValidateUseByForward rejects removing a NIC targeted by a network forward.
func (n *ovn) InstanceDevicePortValidateUseByForward(deviceInstance instance.Instance, deviceName string) error {
	if deviceInstance.IsSnapshot() {
		return nil
	}

	return n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		listenAddresses, err := tx.GetInstanceNetworkForwardListenAddresses(ctx, deviceInstance.ID(), deviceName)
		if err != nil {
			return fmt.Errorf("Failed loading instance-targeted network forwards: %w", err)
		}

		if len(listenAddresses) > 0 {
			return api.StatusErrorf(http.StatusBadRequest, "Instance %q device %q is targeted by network forward %q", deviceInstance.Name(), deviceName, listenAddresses[0])
		}

		return nil
	})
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

		_, err = n.forwardValidate(listenIPAddress, forward.NetworkForwardPut, -1)
		if err != nil {
			return nil, err
		}

		client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
		if err != nil {
			return nil, fmt.Errorf("Failed getting OVN client: %w", err)
		}

		var forwardID int64
		var createdForward *api.NetworkForward

		err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			if forward.Config["target_instance"] != "" {
				err := n.forwardNATValidate(ctx, tx, listenIPAddress, -1, forward.NetworkForwardPut)
				if err != nil {
					return err
				}
			}

			err = n.checkTransitVIP(ctx, tx, forward.ListenAddress)
			if err != nil {
				return err
			}

			forwardID, err = tx.CreateNetworkForward(ctx, n.ID(), memberSpecific, &forward)
			if err != nil {
				return err
			}

			_, createdForward, err = tx.GetNetworkForward(ctx, n.ID(), memberSpecific, forward.ListenAddress)
			return err
		})
		if err != nil {
			return nil, err
		}

		revert.Add(func() {
			err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				currentID, currentForward, err := tx.GetNetworkForward(ctx, n.ID(), memberSpecific, forward.ListenAddress)
				if err != nil {
					return err
				}

				if currentID != forwardID || !reflect.DeepEqual(currentForward.Etag(), createdForward.Etag()) {
					return api.StatusErrorf(http.StatusConflict, "Network forward %q changed during creation", forward.ListenAddress)
				}

				return tx.DeleteNetworkForward(ctx, n.ID(), forwardID)
			})
			if err != nil {
				n.logger.Error("Failed reverting network forward database record", logger.Ctx{"listen_address": forward.ListenAddress, "err": err})
			}

			err = n.forwardReconcile(client, listenIPAddress)
			if err != nil {
				n.logger.Error("Failed reverting network forward OVN state", logger.Ctx{"listen_address": forward.ListenAddress, "err": err})
			}

			bgpOwner, err := n.bgpOwner()
			if err == nil {
				err = n.forwardBGPSetupPrefixes(bgpOwner)
			}

			if err != nil {
				n.logger.Error("Failed reverting network forward BGP prefixes", logger.Ctx{"listen_address": forward.ListenAddress, "err": err})
			}
		})

		err = n.forwardReconcile(client, listenIPAddress)
		if err != nil {
			return nil, err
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

		_, err = n.forwardValidate(net.ParseIP(curForward.ListenAddress), req, curForwardID)
		if err != nil {
			return err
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

		err = n.forwardUpdateReconciled(client, curForwardID, curForward, &newForward, revert)
		if err != nil {
			return err
		}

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

// DeleteInstanceForwards removes NAT rules before forced member removal.
func DeleteInstanceForwards(ctx context.Context, s *state.State, memberName string) error {
	if memberName == "" {
		return errors.New("Member must be specified when deleting instance-targeted forwards")
	}

	var forwards map[string]map[string][]string
	err := s.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		forwards, err = tx.GetInstanceNetworkForwards(ctx, memberName)
		return err
	})
	if err != nil {
		return fmt.Errorf("Failed loading instance-targeted network forwards: %w", err)
	}

	for project, networks := range forwards {
		for networkName, listenAddresses := range networks {
			n, err := LoadByName(s, project, networkName)
			if err != nil {
				return fmt.Errorf("Failed loading network %q in project %q: %w", networkName, project, err)
			}

			ovnNetwork, ok := n.(*ovn)
			if !ok {
				return fmt.Errorf("Instance-targeted forwards require an OVN network, got %q", n.Type())
			}

			for _, listenAddress := range listenAddresses {
				err = ovnNetwork.forwardNATDeleteForMember(ctx, listenAddress, memberName)
				if err != nil {
					return fmt.Errorf("Failed cleaning instance-targeted forward %q on network %q in project %q: %w", listenAddress, networkName, project, err)
				}
			}
		}
	}

	return nil
}

func (n *ovn) forwardNATDeleteForMember(ctx context.Context, listenAddress string, memberName string) error {
	listenIP := net.ParseIP(listenAddress)
	if listenIP == nil {
		return fmt.Errorf("Invalid forward listen address %q", listenAddress)
	}

	var forwardID int64
	var forward *api.NetworkForward
	var targetInstanceID int
	err := n.state.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		forwardID, forward, err = tx.GetNetworkForward(ctx, n.ID(), false, listenAddress)
		if err != nil {
			return err
		}

		if forward.Config["target_instance"] == "" {
			return api.StatusErrorf(http.StatusConflict, "Network forward %q no longer targets an instance", listenAddress)
		}

		target, err := networkForwardTargetInstance(ctx, tx, forwardID, n.project)
		if err != nil {
			return fmt.Errorf("Failed loading target instance: %w", err)
		}

		if target.Node != memberName {
			return api.StatusErrorf(http.StatusConflict, "Network forward %q no longer targets member %q", listenAddress, memberName)
		}

		targetInstanceID = target.ID
		return nil
	})
	if err != nil {
		return err
	}

	client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
	if err != nil {
		return fmt.Errorf("Failed getting OVN client: %w", err)
	}

	err = client.LogicalRouterDNATSNATDelete(n.getRouterName(), listenIP)
	if err != nil {
		return fmt.Errorf("Failed deleting OVN NAT rule: %w", err)
	}

	var currentID int64
	var currentForward *api.NetworkForward
	var currentTargetInstanceID int
	var currentTargetMember string
	err = n.state.DB.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		currentID, currentForward, err = tx.GetNetworkForward(ctx, n.ID(), false, listenAddress)
		if api.StatusErrorCheck(err, http.StatusNotFound) {
			return nil
		}

		if err != nil {
			return err
		}

		if currentForward.Config["target_instance"] == "" {
			return nil
		}

		target, err := networkForwardTargetInstance(ctx, tx, currentID, n.project)
		if err != nil {
			return fmt.Errorf("Failed loading target instance: %w", err)
		}

		currentTargetInstanceID = target.ID
		currentTargetMember = target.Node
		return nil
	})
	if err != nil {
		return err
	}

	if currentID != forwardID || currentTargetInstanceID != targetInstanceID || currentTargetMember != memberName ||
		!reflect.DeepEqual(forward.Etag(), currentForward.Etag()) {
		err = n.forwardReconcile(client, listenIP)
		if err != nil {
			return fmt.Errorf("Failed reconciling changed network forward %q: %w", listenAddress, err)
		}
	}

	return nil
}

// ForwardDelete deletes a network forward.
func (n *ovn) ForwardDelete(listenAddress string, clientType request.ClientType) error {
	reverter := revert.New()
	defer reverter.Fail()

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

		isNAT := forward.Config["target_instance"] != ""
		err = n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
			currentID, currentForward, err := tx.GetNetworkForward(ctx, n.ID(), memberSpecific, forward.ListenAddress)
			if err != nil {
				return err
			}

			if currentID != forwardID || !reflect.DeepEqual(currentForward.Etag(), forward.Etag()) {
				return api.StatusErrorf(http.StatusConflict, "Network forward %q changed during deletion", forward.ListenAddress)
			}

			return tx.DeleteNetworkForward(ctx, n.ID(), forwardID)
		})
		if err != nil {
			return err
		}

		listenIP := net.ParseIP(forward.ListenAddress)
		reverter.Add(func() {
			err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
				_, _, err := tx.GetNetworkForward(ctx, n.ID(), memberSpecific, forward.ListenAddress)
				if err == nil {
					return api.StatusErrorf(http.StatusConflict, "Network forward %q was recreated during deletion", forward.ListenAddress)
				}

				if !api.StatusErrorCheck(err, http.StatusNotFound) {
					return err
				}

				if isNAT {
					err = n.forwardNATValidate(ctx, tx, listenIP, -1, forward.Writable())
					if err != nil {
						return err
					}
				}

				post := api.NetworkForwardsPost{ListenAddress: forward.ListenAddress, NetworkForwardPut: forward.Writable()}
				_, err = tx.CreateNetworkForward(ctx, n.ID(), memberSpecific, &post)
				return err
			})
			if err != nil {
				n.logger.Error("Failed restoring network forward database record", logger.Ctx{"listen_address": forward.ListenAddress, "err": err})
			}

			err = n.forwardReconcile(client, listenIP)
			if err != nil {
				n.logger.Error("Failed restoring network forward OVN state", logger.Ctx{"listen_address": forward.ListenAddress, "err": err})
			}

			bgpOwner, err := n.bgpOwner()
			if err == nil {
				err = n.forwardBGPSetupPrefixes(bgpOwner)
			}

			if err != nil {
				n.logger.Error("Failed restoring network forward BGP prefixes", logger.Ctx{"listen_address": forward.ListenAddress, "err": err})
			}
		})

		err = n.forwardReconcile(client, listenIP)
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

	reverter.Success()
	return nil
}
