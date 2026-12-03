package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/locking"
	"github.com/canonical/lxd/lxd/network/openvswitch"
	"github.com/canonical/lxd/lxd/request"
	"github.com/canonical/lxd/shared/api"
)

var ovnBGPErrorMu sync.Mutex

// ovnBGPErrors holds the most recent local start error, protected by ovnBGPErrorMu.
var ovnBGPErrors = map[int64]string{}

// lockProvider serializes changes to links named for this provider on the local member.
func (n *ovnBGP) lockProvider() (locking.UnlockFunc, error) {
	return locking.Lock(n.state.ShutdownCtx, "network_ovn_bgp_"+n.config["provider"])
}

// recordError publishes the last reconciliation error without blocking state readers on host I/O.
func (n *ovnBGP) recordError(err error) {
	ovnBGPErrorMu.Lock()
	defer ovnBGPErrorMu.Unlock()

	if err == nil {
		delete(ovnBGPErrors, n.id)
		return
	}

	ovnBGPErrors[n.id] = err.Error()
}

// Create marks this driver instance for member-scoped rollback if creation fails.
func (n *ovnBGP) Create(clientType request.ClientType) error {
	n.createRollback = true
	return nil
}

// Start reconciles the local fabric exit and shared transit tier.
func (n *ovnBGP) Start() error {
	unlock, err := n.lockProvider()
	if err != nil {
		return err
	}

	defer unlock()

	n.setUnavailable()
	err = n.reconcile()
	n.recordError(err)
	if err != nil {
		return err
	}

	n.setAvailable()
	return nil
}

// reconcile attaches a gateway candidate to the fabric or withdraws this member's contribution.
func (n *ovnBGP) reconcile() error {
	p := n.provider()
	var member int64
	var candidate bool
	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		member = tx.GetNodeID()
		members, err := tx.GetNodes(ctx)
		if err != nil {
			return err
		}

		candidate = ovnGatewayCandidate(members, member)
		networks, err := tx.GetCreatedNetworks(ctx)
		if err != nil {
			return err
		}

		for id, other := range networks[api.ProjectDefaultName] {
			if id == n.id {
				continue
			}

			if other.Config["parent"] == n.config["parent"] && (other.Config["vlan"] == n.config["vlan"] || other.Config["vlan"] == "" || n.config["vlan"] == "") {
				return fmt.Errorf("Fabric segment already used by network %q", other.Name)
			}

			if other.Type != n.Type() {
				continue
			}

			if other.Config["provider"] == p.Name {
				return fmt.Errorf("Provider already used by network %q", other.Name)
			}

			for _, key := range []string{"vrf.learn.table", "vrf.export.table"} {
				if other.Config[key] == n.config["vrf.export.table"] || other.Config[key] == n.config["vrf.learn.table"] {
					return fmt.Errorf("Routing table already used by network %q", other.Name)
				}
			}
		}

		return nil
	})
	if err != nil {
		return err
	}

	client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
	if err != nil {
		return err
	}

	err = client.ProviderTransitCreate(p)
	if err != nil {
		return err
	}

	if candidate {
		ch, err := openvswitch.NewOVS().ChassisID()
		if err != nil {
			return err
		}

		link := openvswitch.OVNProviderLink{Chassis: ch, VLAN: n.config["vlan"]}
		err = n.hostLinks(p, link)
		if err != nil {
			return err
		}

		err = client.ProviderMemberApply(p, member, &link)
		if err != nil {
			return err
		}
	} else {
		err = client.ProviderMemberApply(p, member, nil)
		if err != nil {
			return err
		}

		err = n.removeHostLinks()
	}

	if err != nil {
		return err
	}

	return nil
}

// Stop preserves forwarding and route exchange across daemon restarts.
func (n *ovnBGP) Stop() error { return nil }

// Delete detaches the uplink while preserving the parent bridge and its routing daemon.
func (n *ovnBGP) Delete(clientType request.ClientType) error {
	unlock, err := n.lockProvider()
	if err != nil {
		return err
	}

	defer unlock()
	client, err := openvswitch.NewOVN(n.state.GlobalConfig.NetworkOVNNorthboundConnection(), n.state.GlobalConfig.NetworkOVNSSL)
	if err != nil {
		return err
	}

	if n.state.ServerClustered && n.createRollback {
		// Preparation may fail before this member has even connected to the shared NB.
		// Leave the shared tier for the cluster retry and remove only our contribution.
		err = client.ProviderMemberWithdraw(n.provider(), n.state.DB.Cluster.GetNodeID())
	} else if clientType == request.ClientTypeNormal {
		err = client.ProviderDelete(n.provider())
	}

	if err != nil {
		return err
	}

	err = n.removeHostLinks()
	if err != nil {
		return err
	}

	n.recordError(nil)
	return n.delete()
}

// State reports host attachment state, even when no learn interface was created.
func (n *ovnBGP) State() (*api.NetworkState, error) {
	var candidate bool
	err := n.state.DB.Cluster.Transaction(context.TODO(), func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		candidate, err = n.chassisEnabled(ctx, tx)
		return err
	})
	if err != nil {
		return nil, err
	}

	p := n.provider()
	ovnBGPErrorMu.Lock()
	lastError := ovnBGPErrors[n.id]
	ovnBGPErrorMu.Unlock()
	ch := api.NetworkStateOVNBGPChassis{Candidate: candidate, Parent: n.config["parent"], LearnTable: p.Learn, ExportTable: p.Export, LastError: lastError}
	state := &api.NetworkState{Type: n.Type(), State: "down"}
	ch.ChassisID, err = openvswitch.NewOVS().ChassisID()
	if err != nil && lastError == "" {
		return nil, err
	}

	if candidate {
		ch.LearnInterface = "bgp-" + p.Name
		l, err := providerNetdev(ch.LearnInterface)
		if err != nil {
			return nil, err
		}

		if l != nil && l.Attrs().Alias == fmt.Sprintf("lxd-uplink:%d", n.id) {
			ch.MAC = l.Attrs().HardwareAddr.String()
			state.Hwaddr = ch.MAC
			state.Mtu = l.Attrs().MTU
			if l.Attrs().Flags&net.FlagUp != 0 && lastError == "" {
				state.State = "up"
			}
		}
	}

	state.OVNBGP = []api.NetworkStateOVNBGPChassis{ch}
	return state, nil
}

// Rename updates the network name without rebuilding provider-owned objects.
func (n *ovnBGP) Rename(name string) error { return n.rename(name) }

// Update applies changes that do not replace the provider or its fabric attachment.
func (n *ovnBGP) Update(newNetwork api.NetworkPut, targetNode string, clientType request.ClientType) error {
	if n.Status() == api.NetworkStatusPending {
		return n.update(newNetwork, targetNode, clientType)
	}

	for _, key := range []string{"provider", "vrf.learn.table", "vrf.export.table", "parent", "vlan"} {
		if newNetwork.Config[key] != n.config[key] {
			return fmt.Errorf("Cannot change %q on a created OVN BGP uplink", key)
		}
	}

	var check func(context.Context, *db.ClusterTx) error
	for _, key := range []string{"ipv4.routes", "ipv6.routes", "ipv4.ovn.ranges", "ipv6.ovn.ranges"} {
		if newNetwork.Config[key] != n.config[key] {
			check = func(ctx context.Context, tx *db.ClusterTx) error {
				rows, err := tx.GetOVNUplinkAddresses(ctx, n.Name())
				if err != nil {
					return err
				}

				return validateTransitPools(newNetwork.Config, rows)
			}

			break
		}
	}

	// Reject changes that would strand tenants before touching a host or notifying other members.
	// Recheck in the write transaction in case another tenant reserves an address in the meantime.
	if check != nil && clientType != request.ClientTypeOperationNotifier {
		err := n.state.DB.Cluster.Transaction(n.state.ShutdownCtx, check)
		if err != nil {
			return err
		}
	}

	old := api.NetworkPut{Description: n.description, Config: n.config}
	mtuChanged := old.Config["mtu"] != newNetwork.Config["mtu"]
	// A compensation notification can carry the persisted value even though the live links differ.
	if mtuChanged || clientType == request.ClientTypeOperationNotifier {
		err := n.updateLearnMTU(newNetwork.Config["mtu"])
		if err != nil {
			return err
		}
	}

	err := n.updateWithCheck(newNetwork, targetNode, clientType, check)
	if err != nil {
		n.description, n.config = old.Description, old.Config
		if mtuChanged {
			err = errors.Join(err, n.updateLearnMTU(old.Config["mtu"]))
			if targetNode == "" && clientType != request.ClientTypeOperationNotifier {
				err = errors.Join(err, n.notifyUpdate(old))
			}
		}
	}

	return err
}
