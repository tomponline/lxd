package network

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/bgp"
	clusterConfig "github.com/canonical/lxd/lxd/cluster/config"
	"github.com/canonical/lxd/lxd/db"
	dbCluster "github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/endpoints"
	"github.com/canonical/lxd/lxd/instance"
	"github.com/canonical/lxd/lxd/network/openvswitch"
	"github.com/canonical/lxd/lxd/node"
	"github.com/canonical/lxd/lxd/request"
	"github.com/canonical/lxd/lxd/state"
	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/logger"
	"github.com/canonical/lxd/shared/revert"
)

func TestDeleteInstanceForwards(t *testing.T) {
	for _, tt := range []struct {
		name           string
		member         string
		fail           bool
		wantNATRemoved []string
	}{
		{name: "member spans projects", member: "remote", wantNATRemoved: []string{"192.0.2.11", "192.0.2.12"}},
		{name: "local member", member: "local", wantNATRemoved: []string{"192.0.2.10", "2001:db8::10"}},
		{name: "OVN failure preserves target", member: "remote", fail: true},
		{name: "no targets", member: "missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cluster, cleanup := db.NewTestCluster(t)
			defer cleanup()

			ctx := context.Background()
			var networkID, otherNetworkID int64
			var remoteID int64
			var globalConfig *clusterConfig.Config
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				globalConfig, err = clusterConfig.Load(ctx, tx)
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, `UPDATE nodes SET name = 'local' WHERE id = 1;
INSERT INTO projects (name, description) VALUES ('other', '');`)
				if err != nil {
					return err
				}

				remoteID, err = tx.CreateNode("remote", "127.0.0.1:1")
				if err != nil {
					return err
				}

				_, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "uplink", "", db.NetworkTypeBridge, nil)
				if err != nil {
					return err
				}

				config := map[string]string{"network": "uplink", "ipv4.nat": "true", "ipv6.nat": "true"}
				networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, config)
				if err != nil {
					return err
				}

				otherNetworkID, err = tx.CreateNetwork(ctx, "other", "ovn0", "", db.NetworkTypeOVN, config)
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES
	(1, 'c1', 1, 0, 1, ''),
	(?, 'c2', 1, 0, 1, ''),
	(?, 'c1', 1, 0, (SELECT id FROM projects WHERE name = 'other'), '');
INSERT INTO instances_config (instance_id, key, value)
	SELECT id, 'volatile.uuid', name FROM instances;
INSERT INTO instances_devices (instance_id, name, type)
	SELECT id, 'eth0', 1 FROM instances;
INSERT INTO instances_devices_config (instance_device_id, key, value)
	SELECT id, 'network', 'ovn0' FROM instances_devices;
`, remoteID, remoteID)
				return err
			})
			require.NoError(t, err)

			forwards := []struct {
				network  int64
				address  string
				instance string
			}{
				{networkID, "192.0.2.10", "c1"},
				{networkID, "192.0.2.11", "c2"},
				{otherNetworkID, "192.0.2.12", "c1"},
				{networkID, "2001:db8::10", "c1"},
				{networkID, "192.0.2.20", ""},
			}

			for _, forward := range forwards {
				err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					config := map[string]string{"target_address": "10.0.0.2"}
					if forward.instance != "" {
						config = map[string]string{"target_instance": forward.instance, "target_device": "eth0"}
					}

					_, err := tx.CreateNetworkForward(ctx, forward.network, false, &api.NetworkForwardsPost{
						ListenAddress: forward.address, NetworkForwardPut: api.NetworkForwardPut{Config: config},
					})
					return err
				})
				require.NoError(t, err)
			}

			dir := t.TempDir()
			logPath := filepath.Join(dir, "args")
			script := `#!/bin/sh
printf '%s\n' "$@" >> "$OVN_TEST_LOG"
case " $* " in
	*" lr-nat-del "*)
		if [ "$OVN_TEST_FAIL" = 1 ]; then echo "NAT deletion failed" >&2; exit 1; fi ;;
esac
`
			require.NoError(t, os.WriteFile(filepath.Join(dir, "ovn-nbctl"), []byte(script), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "ovs-vsctl"), []byte("#!/bin/sh\nprintf '%s\\n' '\"\"'\n"), 0o755))
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("OVN_TEST_LOG", logPath)
			t.Setenv("OVN_TEST_FAIL", "")
			if tt.fail {
				t.Setenv("OVN_TEST_FAIL", "1")
			}

			nodeDB, nodeCleanup := db.NewTestNode(t)
			defer nodeCleanup()
			var localConfig *node.Config
			err = nodeDB.Transaction(ctx, func(ctx context.Context, tx *db.NodeTx) error {
				var err error
				localConfig, err = node.ConfigLoad(ctx, tx)
				return err
			})
			require.NoError(t, err)

			cert := shared.TestingKeyPair()
			e := &endpoints.Endpoints{}
			e.NetworkUpdateCert(cert)
			s := &state.State{
				DB: &db.DB{Cluster: cluster}, GlobalConfig: globalConfig, LocalConfig: localConfig,
				Endpoints: e, ServerCert: func() *shared.CertInfo { return cert },
				ServerName: "local", ServerClustered: tt.member == "remote", BGP: bgp.NewServer(),
			}

			if tt.name == "member spans projects" {
				n, err := LoadByName(s, api.ProjectDefaultName, "ovn0")
				require.NoError(t, err)
				ovnNetwork, ok := n.(*ovn)
				require.True(t, ok)
				for _, address := range []string{"192.0.2.10", "192.0.2.20"} {
					err = ovnNetwork.forwardNATDeleteForMember(ctx, address, "remote")
					require.True(t, api.StatusErrorCheck(err, http.StatusConflict), "Unexpected error: %v", err)
				}
			}

			err = DeleteInstanceForwards(ctx, s, tt.member)
			if tt.fail {
				require.ErrorContains(t, err, "NAT deletion failed")
			} else {
				require.NoError(t, err)
			}

			if tt.member != "" && !tt.fail {
				memberID := int64(1)
				if tt.member == "remote" {
					memberID = remoteID
				}

				err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.ClearNode(ctx, memberID)
				})
				require.NoError(t, err)
			}

			var log []byte
			if tt.member != "missing" {
				log, err = os.ReadFile(logPath)
				require.NoError(t, err)
			}

			for _, forward := range forwards {
				natRemoved := slices.Contains(tt.wantNATRemoved, forward.address)
				err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, current, err := tx.GetNetworkForward(ctx, forward.network, false, forward.address)
					require.NoError(t, err)
					if natRemoved {
						require.Empty(t, current.Config["target_instance"])
						require.Empty(t, current.Config["target_device"])
						require.Equal(t, forward.address, current.ListenAddress)
					}

					return nil
				})
				require.NoError(t, err)
				if forward.instance != "" && !tt.fail {
					require.Equal(t, natRemoved, strings.Contains(string(log), fmt.Sprintf("lr-nat-del\nlxd-net%d-lr\ndnat_and_snat\n%s\n", forward.network, forward.address)))
				}
			}
		})
	}
}

func TestForwardValidateInstanceConfig(t *testing.T) {
	tests := []struct {
		name    string
		netType string
		config  map[string]string
		ports   []api.NetworkForwardPort
		wantErr string
	}{
		{name: "existing load balancer", netType: "ovn", config: map[string]string{"target_address": "10.0.0.2"}},
		{name: "existing bridge", netType: "bridge", config: map[string]string{"target_address": "10.0.0.2"}},
		{name: "instance target", netType: "ovn", config: map[string]string{"target_instance": "c1", "target_device": "eth0"}},
		{name: "instance without device", netType: "ovn", config: map[string]string{"target_instance": "c1"}, wantErr: "Both target_instance and target_device"},
		{name: "device without instance", netType: "ovn", config: map[string]string{"target_device": "eth0"}, wantErr: "Both target_instance and target_device"},
		{name: "bridge target", netType: "bridge", config: map[string]string{"target_instance": "c1", "target_device": "eth0"}, wantErr: "Invalid option"},
		{name: "default target with instance", netType: "ovn", config: map[string]string{"target_instance": "c1", "target_device": "eth0", "target_address": "10.0.0.2"}, wantErr: "cannot use target_address or port specifications"},
		{name: "ports with instance", netType: "ovn", config: map[string]string{"target_instance": "c1", "target_device": "eth0"}, ports: []api.NetworkForwardPort{{}}, wantErr: "cannot use target_address or port specifications"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := common{netType: tt.netType, config: map[string]string{"ipv4.address": "10.0.0.1/24"}}
			_, err := n.forwardValidate(net.ParseIP("192.0.2.10"), api.NetworkForwardPut{Config: tt.config, Ports: tt.ports})
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

type forwardRemovalInstance struct {
	instance.Instance
	id       int
	snapshot bool
}

func (i forwardRemovalInstance) ID() int {
	return i.id
}

func (i forwardRemovalInstance) Name() string {
	return "c1"
}

func (i forwardRemovalInstance) IsSnapshot() bool {
	return i.snapshot
}

func TestInstanceDevicePortValidateUseByForward(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	var networkID, forwardID int64
	var instanceID int
	err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
		if err != nil {
			return err
		}

		err = tx.Tx().QueryRowContext(ctx, `
INSERT INTO instances (node_id, name, architecture, type, project_id, description)
VALUES (1, 'c1', 1, 0, 1, '') RETURNING id
`).Scan(&instanceID)
		if err != nil {
			return err
		}

		forwardID, err = tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
			ListenAddress: "192.0.2.10",
			NetworkForwardPut: api.NetworkForwardPut{
				Config: map[string]string{"target_instance": "c1", "target_device": "eth0"},
			},
		})
		return err
	})
	require.NoError(t, err)

	n := ovn{common: common{id: networkID, state: &state.State{DB: &db.DB{Cluster: cluster}}}}

	for _, tt := range []struct {
		name     string
		id       int
		device   string
		snapshot bool
		reject   bool
	}{
		{name: "target NIC", id: instanceID, device: "eth0", reject: true},
		{name: "another NIC", id: instanceID, device: "eth1"},
		{name: "NIC with common prefix", id: instanceID, device: "eth0.100"},
		{name: "same name different instance", id: instanceID + 1, device: "eth0"},
		{name: "snapshot ID can match instance ID", id: instanceID, device: "eth0", snapshot: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inst := forwardRemovalInstance{id: tt.id, snapshot: tt.snapshot}
			err := n.InstanceDevicePortValidateUseByForward(inst, tt.device)
			if tt.reject {
				require.True(t, api.StatusErrorCheck(err, http.StatusBadRequest), "Unexpected error: %v", err)
				require.ErrorContains(t, err, `device "eth0"`)
				require.ErrorContains(t, err, "192.0.2.10")
			} else {
				require.NoError(t, err)
			}
		})
	}

	for _, deleteForward := range []bool{false, true} {
		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			if deleteForward {
				return tx.DeleteNetworkForward(ctx, networkID, forwardID)
			}

			return tx.UpdateNetworkForward(ctx, networkID, forwardID, api.NetworkForwardPut{Config: map[string]string{"target_address": "10.0.0.2"}})
		})
		require.NoError(t, err)
		require.NoError(t, n.InstanceDevicePortValidateUseByForward(forwardRemovalInstance{id: instanceID}, "eth0"))
	}
}

func TestOVNExternalRoutesWithNATForwards(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	networkIDs := map[string]int64{}
	err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "uplink", "", db.NetworkTypeBridge, nil)
		if err != nil {
			return err
		}

		for _, name := range []string{"ovn0", "ovn1", "ovn2"} {
			uplink := "uplink"
			if name == "ovn2" {
				uplink = "other-uplink"
			}

			networkIDs[name], err = tx.CreateNetwork(ctx, api.ProjectDefaultName, name, "", db.NetworkTypeOVN, map[string]string{"network": uplink})
			if err != nil {
				return err
			}
		}

		_, err = tx.Tx().ExecContext(ctx, `INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES (1, 'c1', 1, 0, 1, '')`)
		return err
	})
	require.NoError(t, err)

	tests := []struct {
		name           string
		address        string
		route          string
		ingress        string
		anycast        bool
		lb             bool
		forwardNetwork string
		wantErr        string
	}{
		{name: "default ingress IPv4", address: "192.0.2.10", route: "192.0.2.10/32", wantErr: "overlaps with an instance-targeted network forward"},
		{name: "l2proxy IPv4 subnet", address: "192.0.2.10", route: "192.0.2.0/26", ingress: "l2proxy", wantErr: "overlaps with an instance-targeted network forward"},
		{name: "l2proxy IPv6 subnet", address: "2001:db8::10", route: "2001:db8::/122", ingress: "l2proxy", wantErr: "overlaps with an instance-targeted network forward"},
		{name: "routed IPv4", address: "192.0.2.10", route: "192.0.2.10/32", ingress: "routed", wantErr: "overlaps with an instance-targeted network forward"},
		{name: "anycast IPv4", address: "192.0.2.10", route: "192.0.2.0/24", ingress: "routed", anycast: true, wantErr: "overlaps with an instance-targeted network forward"},
		{name: "anycast IPv6", address: "2001:db8::10", route: "2001:db8::/64", ingress: "routed", anycast: true, wantErr: "overlaps with an instance-targeted network forward"},
		{name: "anycast shared uplink", address: "192.0.2.10", route: "192.0.2.0/24", ingress: "routed", anycast: true, forwardNetwork: "ovn1", wantErr: "overlaps with an instance-targeted network forward"},
		{name: "anycast different uplink", address: "192.0.2.10", route: "192.0.2.0/24", ingress: "routed", anycast: true, forwardNetwork: "ovn2"},
		{name: "adjacent IPv4 subnet", address: "192.0.2.63", route: "192.0.2.64/26", ingress: "l2proxy"},
		{name: "adjacent IPv6 subnet", address: "2001:db8::3f", route: "2001:db8::40/122", ingress: "l2proxy"},
		{name: "other address family", address: "192.0.2.10", route: "2001:db8::/122", ingress: "l2proxy"},
		{name: "anycast LB overlap remains allowed", address: "192.0.2.10", route: "192.0.2.0/24", ingress: "routed", anycast: true, lb: true},
		{name: "l2proxy LB overlap remains rejected", address: "192.0.2.10", route: "192.0.2.0/26", ingress: "l2proxy", lb: true, wantErr: "overlaps with another network or NIC"},
		{name: "no forwards", route: "192.0.2.0/26", ingress: "l2proxy"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				uplinkConfig := map[string]string{
					"ipv4.routes": "192.0.2.0/24", "ipv6.routes": "2001:db8::/64",
					"ovn.ingress_mode": tt.ingress,
				}

				if tt.anycast {
					uplinkConfig["ipv4.routes.anycast"] = "true"
					uplinkConfig["ipv6.routes.anycast"] = "true"
				}

				err := tx.UpdateNetwork(ctx, api.ProjectDefaultName, "uplink", "", uplinkConfig)
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, `DELETE FROM networks_forwards`)
				if err != nil || tt.address == "" {
					return err
				}

				config := map[string]string{"target_instance": "c1", "target_device": "eth0"}
				if tt.lb {
					config = map[string]string{"target_address": "10.0.0.2"}
				}

				forwardNetwork := tt.forwardNetwork
				if forwardNetwork == "" {
					forwardNetwork = "ovn0"
				}

				_, err = tx.CreateNetworkForward(ctx, networkIDs[forwardNetwork], false, &api.NetworkForwardsPost{
					ListenAddress: tt.address, NetworkForwardPut: api.NetworkForwardPut{Config: config},
				})
				return err
			})
			require.NoError(t, err)

			n := ovn{common: common{
				id: networkIDs["ovn0"], name: "ovn0", project: api.ProjectDefaultName,
				config: map[string]string{"network": "uplink"},
				state:  &state.State{DB: &db.DB{Cluster: cluster}},
			}}
			routes, err := SubnetParseAppend(nil, tt.route)
			require.NoError(t, err)
			err = n.InstanceDevicePortValidateExternalRoutes(nil, "eth0", routes)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestOVNUpdateNATWithForwards(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	var networkID, otherNetworkID int64
	err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
		if err != nil {
			return err
		}

		otherNetworkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn1", "", db.NetworkTypeOVN, nil)
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, `INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES (1, 'c1', 1, 0, 1, '')`)
		return err
	})
	require.NoError(t, err)

	tests := []struct {
		name         string
		address      string
		natForward   bool
		otherNetwork bool
		key          string
		value        string
		reject       bool
	}{
		{name: "IPv4 NAT forward", address: "192.0.2.10", natForward: true, key: "ipv4.nat", value: "false", reject: true},
		{name: "IPv6 NAT forward", address: "2001:db8::10", natForward: true, key: "ipv6.nat", value: "false", reject: true},
		{name: "unset NAT", address: "192.0.2.10", natForward: true, key: "ipv4.nat", reject: true},
		{name: "alternate false value", address: "192.0.2.10", natForward: true, key: "ipv4.nat", value: "0", reject: true},
		{name: "IPv4 forward permits disabling IPv6", address: "192.0.2.10", natForward: true, key: "ipv6.nat", value: "false"},
		{name: "IPv6 forward permits disabling IPv4", address: "2001:db8::10", natForward: true, key: "ipv4.nat", value: "false"},
		{name: "LB forward permits disabling NAT", address: "192.0.2.10", key: "ipv4.nat", value: "false"},
		{name: "no forwards", key: "ipv4.nat", value: "false"},
		{name: "another network", address: "192.0.2.10", natForward: true, otherNetwork: true, key: "ipv4.nat", value: "false"},
		{name: "unrelated update", address: "192.0.2.10", natForward: true, key: "user.note", value: "updated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, `DELETE FROM networks_forwards`)
				if err != nil || tt.address == "" {
					return err
				}

				id := networkID
				if tt.otherNetwork {
					id = otherNetworkID
				}

				config := map[string]string{"target_address": "10.0.0.2"}
				if tt.natForward {
					config = map[string]string{"target_instance": "c1", "target_device": "eth0"}
				}

				_, err = tx.CreateNetworkForward(ctx, id, false, &api.NetworkForwardsPost{
					ListenAddress: tt.address, NetworkForwardPut: api.NetworkForwardPut{Config: config},
				})
				return err
			})
			require.NoError(t, err)

			// Pending network notifications exercise accepted updates without requiring OVN setup.
			n := ovn{common: common{
				id: networkID, name: "ovn0", project: api.ProjectDefaultName, status: api.NetworkStatusPending,
				config: map[string]string{"ipv4.nat": "true", "ipv6.nat": "true"},
				state:  &state.State{DB: &db.DB{Cluster: cluster}}, logger: logger.Log,
			}}
			oldConfig := maps.Clone(n.config)
			config := maps.Clone(n.config)
			config[tt.key] = tt.value
			err = n.Update(api.NetworkPut{Config: config}, "", request.ClientTypeOperationNotifier)
			if tt.reject {
				require.True(t, api.StatusErrorCheck(err, http.StatusBadRequest), "Unexpected error: %v", err)
				require.ErrorContains(t, err, `Cannot disable "`+tt.key+`"`)
				require.ErrorContains(t, err, tt.address)
				require.Equal(t, oldConfig, n.config)
			} else {
				require.NoError(t, err)
				require.Equal(t, config, n.config)
			}
		})
	}
}

func TestNATDistributed(t *testing.T) {
	chassis := db.NodeInfo{Roles: []db.ClusterRole{db.ClusterRoleOVNChassis}}
	evacuated := db.NodeInfo{State: db.ClusterMemberStateEvacuated}
	tests := []struct {
		name    string
		ingress string
		members []db.NodeInfo
		member  db.NodeInfo
		want    bool
	}{
		{name: "default without roles", want: true},
		{name: "l2proxy chassis", ingress: "l2proxy", members: []db.NodeInfo{chassis}, member: chassis, want: true},
		{name: "l2proxy non chassis", ingress: "l2proxy", members: []db.NodeInfo{chassis}},
		{name: "evacuated", member: evacuated},
		{name: "routed chassis", ingress: "routed", members: []db.NodeInfo{chassis}, member: chassis},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, natDistributed(map[string]string{"ovn.ingress_mode": tt.ingress}, tt.members, tt.member))
		})
	}
}

func TestNetworkForwardTargetInstanceUsesStoredID(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	var networkID int64
	var forwardID int64
	var target *dbCluster.Instance
	var targetName string
	err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO instances (node_id, name, architecture, type, project_id, description)
VALUES (1, 'c1', 1, 0, 1, '')
`)
		if err != nil {
			return err
		}

		forwardID, err = tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
			ListenAddress: "192.0.2.10",
			NetworkForwardPut: api.NetworkForwardPut{
				Config: map[string]string{"target_instance": "c1", "target_device": "eth0"},
			},
		})
		if err != nil {
			return err
		}

		_, forward, err := tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
		if err != nil {
			return err
		}

		targetName = forward.Config["target_instance"]
		_, err = tx.Tx().ExecContext(ctx, `UPDATE instances SET name = 'renamed' WHERE name = 'c1'`)
		if err != nil {
			return err
		}

		target, err = networkForwardTargetInstance(ctx, tx, forwardID, api.ProjectDefaultName)
		return err
	})
	require.NoError(t, err)
	require.Equal(t, "c1", targetName)
	require.Equal(t, "renamed", target.Name)
}

func TestForwardNATApply(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "args")
	racePath := filepath.Join(dir, "nat-race")
	natPath := filepath.Join(dir, "nat-created")
	nbctl := `#!/bin/sh
	printf '%s\n' "$@" >> "$OVN_TEST_LOG"
	printf '%s\n' --- >> "$OVN_TEST_LOG"
	case " $* " in
		*" lr-nat-del "*)
			if [ "$OVN_TEST_FAIL_DEL" = 1 ]; then echo 'injected NAT delete error' >&2; exit 1; fi
			if [ -n "$OVN_TEST_DELETE_READY" ] && [ ! -f "$OVN_TEST_DELETE_READY" ]; then
				: > "$OVN_TEST_DELETE_READY"
				while [ ! -f "$OVN_TEST_DELETE_RELEASE" ]; do sleep 0.01; done
			fi
			;;
		*" lr-nat-add "*|*" set nat "*)
			if [ "$OVN_TEST_FAIL_ADD" = 1 ]; then echo 'injected NAT error' >&2; exit 1; fi
			if [ "$OVN_TEST_RACE_ADD" = 1 ] && [ ! -f "$OVN_TEST_RACE_MARKER" ]; then
				case " $* " in
					*" lr-nat-add "*)
						: > "$OVN_TEST_RACE_MARKER"
						echo 'a NAT with this external_ip and logical_ip already exists' >&2
						exit 1
						;;
				esac
			fi
			if [ -n "$OVN_TEST_CHANGED" ]; then : > "$OVN_TEST_CHANGED"; fi
			if [ -n "$OVN_TEST_FLAP" ]; then
				read -r address < "$OVN_TEST_FLAP"
				if [ "$address" = "10.0.0.2" ]; then
					printf '%s\n' '10.0.0.3' > "$OVN_TEST_FLAP"
				else
					printf '%s\n' '10.0.0.2' > "$OVN_TEST_FLAP"
				fi
			fi
			if [ -n "$OVN_TEST_READY" ] && [ ! -f "$OVN_TEST_READY" ]; then
				: > "$OVN_TEST_READY"
				while [ ! -f "$OVN_TEST_RELEASE" ]; do sleep 0.01; done
			fi
			: > "$OVN_TEST_NAT_MARKER"
			;;
		*" lb-add "*) if [ "$OVN_TEST_FAIL_LB" = 1 ]; then echo 'injected load balancer error' >&2; exit 1; fi ;;
		*" destroy load_balancer "*)
			if [ -n "$OVN_TEST_LB_READY" ] && [ ! -f "$OVN_TEST_LB_READY" ]; then
				: > "$OVN_TEST_LB_READY"
				while [ ! -f "$OVN_TEST_LB_RELEASE" ]; do sleep 0.01; done
			fi
			;;
	esac
	case " $* " in
		*" find logical_switch_port "*)
			if [ -n "$OVN_TEST_FLAP" ]; then
				read -r address < "$OVN_TEST_FLAP"
				printf '%s\n' "$address"
			elif [ -n "$OVN_TEST_CHANGED" ] && [ -f "$OVN_TEST_CHANGED" ]; then
				printf '%s\n' '10.0.0.3'
			else
				printf '%s\n' "$OVN_TEST_PORT_ADDRESSES"
			fi
			;;
		*" get logical_router "*)
			if [ "$OVN_TEST_INGRESS_CLEANUP" = 1 ]; then
				printf '%s\n' '[22222222-2222-2222-2222-222222222222,33333333-3333-3333-3333-333333333333,44444444-4444-4444-4444-444444444444]'
			elif [ "$OVN_TEST_RACE_ADD" = 1 ] && [ -f "$OVN_TEST_RACE_MARKER" ]; then
				printf '%s\n' '[22222222-2222-2222-2222-222222222222]'
			elif [ -f "$OVN_TEST_NAT_MARKER" ]; then
				printf '%s\n' '[22222222-2222-2222-2222-222222222222]'
			else
				printf '%s\n' "${OVN_TEST_ROUTER_NAT:-[]}"
			fi
			;;
		*" list nat "*)
			if [ "$OVN_TEST_INGRESS_CLEANUP" = 1 ]; then
				printf '%s\n' \
					'22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10' \
					'33333333-3333-3333-3333-333333333333,dnat_and_snat,2001:db8::10' \
					'44444444-4444-4444-4444-444444444444,dnat_and_snat,198.51.100.10'
			elif [ "$OVN_TEST_RACE_ADD" = 1 ] && [ -f "$OVN_TEST_RACE_MARKER" ]; then
				printf '%s\n' '22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10'
			elif [ -f "$OVN_TEST_NAT_MARKER" ]; then
				printf '%s\n' '22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10'
			else
				printf '%s\n' "$OVN_TEST_NAT_ROWS"
			fi
			;;
		*" find load_balancer "*) if [ "$OVN_TEST_LB" = 1 ]; then printf '%s\n' '11111111-1111-1111-1111-111111111111'; fi ;;
	esac
	`
	err := os.WriteFile(filepath.Join(dir, "ovn-nbctl"), []byte(nbctl), 0o755)
	require.NoError(t, err)
	err = os.WriteFile(filepath.Join(dir, "ovs-vsctl"), []byte("#!/bin/sh\nprintf '%s\\n' '\"\"'\n"), 0o755)
	require.NoError(t, err)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("OVN_TEST_LOG", logPath)
	t.Setenv("OVN_TEST_RACE_MARKER", racePath)
	t.Setenv("OVN_TEST_NAT_MARKER", natPath)
	clearNATState := func(t *testing.T) {
		t.Helper()
		for _, path := range []string{racePath, natPath} {
			err := os.Remove(path)
			if !errors.Is(err, os.ErrNotExist) {
				require.NoError(t, err)
			}
		}
	}

	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	var networkID, uplinkID int64
	var globalConfig *clusterConfig.Config
	err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		globalConfig, err = clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		uplinkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "uplink", "", db.NetworkTypeBridge, nil)
		if err != nil {
			return err
		}

		networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, map[string]string{"network": "uplink"})
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, `
	INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES (1, 'c1', 1, 0, 1, '');
	INSERT INTO instances_config (instance_id, key, value) VALUES
		((SELECT id FROM instances WHERE name = 'c1'), 'volatile.uuid', 'test-uuid'),
		((SELECT id FROM instances WHERE name = 'c1'), 'volatile.eth0.hwaddr', '00:16:3e:01:02:03');
	INSERT INTO instances_devices (instance_id, name, type) VALUES ((SELECT id FROM instances WHERE name = 'c1'), 'eth0', 1);
	INSERT INTO instances_devices_config (instance_device_id, key, value)
		VALUES ((SELECT id FROM instances_devices WHERE name = 'eth0'), 'network', 'ovn0');
	`)
		if err != nil {
			return err
		}

		for _, address := range []string{"192.0.2.10", "2001:db8::10"} {
			_, err = tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
				ListenAddress: address,
				NetworkForwardPut: api.NetworkForwardPut{
					Config: map[string]string{"target_instance": "c1", "target_device": "eth0"},
				},
			})
			if err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)

	n := ovn{common: common{
		id: networkID, name: "ovn0", project: api.ProjectDefaultName,
		config: map[string]string{"network": "uplink"},
		state:  &state.State{DB: &db.DB{Cluster: cluster}, GlobalConfig: globalConfig, BGP: bgp.NewServer()},
		logger: logger.Log,
	}}

	t.Run("network start cleans stale LB-mode NAT rules", func(t *testing.T) {
		require.NoError(t, os.WriteFile(logPath, nil, 0o600))
		require.NoError(t, n.forwardNATCleanupLoadBalancers())
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Empty(t, log)

		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			otherNetworkID, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn-other", "", db.NetworkTypeOVN, nil)
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES (1, 'cleanup-target', 1, 0, 1, '');
`)
			if err != nil {
				return err
			}

			for _, entry := range []struct {
				networkID int64
				address   string
				config    map[string]string
			}{
				{networkID, "192.0.2.20", map[string]string{"target_address": "10.0.0.2"}},
				{networkID, "192.0.2.21", map[string]string{"target_instance": "cleanup-target", "target_device": "eth0"}},
				{otherNetworkID, "192.0.2.22", nil},
			} {
				_, err = tx.CreateNetworkForward(ctx, entry.networkID, false, &api.NetworkForwardsPost{
					ListenAddress: entry.address, NetworkForwardPut: api.NetworkForwardPut{Config: entry.config},
				})
				if err != nil {
					return err
				}
			}

			_, err = tx.Tx().ExecContext(ctx, `DELETE FROM instances WHERE name = 'cleanup-target'`)
			return err
		})
		require.NoError(t, err)
		defer func() {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, `DELETE FROM networks_forwards WHERE listen_address IN ('192.0.2.20', '192.0.2.21', '192.0.2.22')`)
				return err
			})
			require.NoError(t, err)
		}()

		t.Run("batch excludes active NAT forwards and other networks", func(t *testing.T) {
			require.NoError(t, os.WriteFile(logPath, nil, 0o600))
			require.NoError(t, n.forwardNATCleanupLoadBalancers())
			log, err := os.ReadFile(logPath)
			require.NoError(t, err)
			output := string(log)
			require.Equal(t, 1, strings.Count(output, "---\n"))
			require.Contains(t, output, "dnat_and_snat\n192.0.2.20\n")
			require.Contains(t, output, "dnat_and_snat\n192.0.2.21\n")
			require.NotContains(t, output, "192.0.2.10")
			require.NotContains(t, output, "2001:db8::10")
			require.NotContains(t, output, "192.0.2.22")
		})

		t.Run("reports OVN deletion failure", func(t *testing.T) {
			t.Setenv("OVN_TEST_FAIL_DEL", "1")
			err := n.forwardNATCleanupLoadBalancers()
			require.ErrorContains(t, err, "injected NAT delete error")
		})

		t.Run("reapplies a forward switched to NAT during cleanup", func(t *testing.T) {
			clearNATState(t)
			t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2")
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				memberID, err := tx.CreateNode("cleanup-remote", "127.0.0.1:8445")
				if err != nil {
					return err
				}

				_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES (?, 'cleanup-remote-target', 1, 0, 1, '');
INSERT INTO instances_config (instance_id, key, value) VALUES
	((SELECT id FROM instances WHERE name = 'cleanup-remote-target'), 'volatile.uuid', 'cleanup-uuid'),
	((SELECT id FROM instances WHERE name = 'cleanup-remote-target'), 'volatile.eth0.hwaddr', '00:16:3e:01:02:04');
INSERT INTO instances_devices (instance_id, name, type) VALUES ((SELECT id FROM instances WHERE name = 'cleanup-remote-target'), 'eth0', 1);
INSERT INTO instances_devices_config (instance_device_id, key, value)
	VALUES ((SELECT id FROM instances_devices WHERE instance_id = (SELECT id FROM instances WHERE name = 'cleanup-remote-target')), 'network', 'ovn0');
`, memberID)
				return err
			})
			require.NoError(t, err)
			defer func() {
				err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, `
DELETE FROM instances WHERE name = 'cleanup-remote-target';
DELETE FROM nodes WHERE name = 'cleanup-remote';
`)
					return err
				})
				require.NoError(t, err)
			}()

			ready := filepath.Join(dir, "delete-ready")
			release := filepath.Join(dir, "delete-release")
			t.Setenv("OVN_TEST_DELETE_READY", ready)
			t.Setenv("OVN_TEST_DELETE_RELEASE", release)
			require.NoError(t, os.WriteFile(logPath, nil, 0o600))

			done := make(chan struct{})
			result := make(chan error, 1)
			go func() {
				result <- n.forwardNATCleanupLoadBalancers()
				close(done)
			}()
			defer func() {
				_ = os.WriteFile(release, nil, 0o600)
				<-done
			}()

			require.Eventually(t, func() bool {
				_, err := os.Stat(ready)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)

			err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, _, err := tx.GetNetworkForward(ctx, networkID, false, "192.0.2.20")
				if err != nil {
					return err
				}

				return tx.UpdateNetworkForward(ctx, networkID, id, api.NetworkForwardPut{
					Config: map[string]string{"target_instance": "cleanup-remote-target", "target_device": "eth0"},
				})
			})
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(release, nil, 0o600))
			require.NoError(t, <-result)

			log, err := os.ReadFile(logPath)
			require.NoError(t, err)
			require.Contains(t, string(log), "dnat_and_snat\n192.0.2.20\n10.0.0.2\n")
		})
	})

	t.Run("NIC start reconciles instance forwards", func(t *testing.T) {
		var instanceID int
		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.Tx().QueryRowContext(ctx, `SELECT id FROM instances WHERE name = 'c1'`).Scan(&instanceID)
		})
		require.NoError(t, err)

		for _, tt := range []struct {
			name         string
			addresses    string
			otherNetwork bool
			otherTarget  bool
			fail         bool
			want         []string
		}{
			{
				name:      "new dual-stack addresses",
				addresses: "10.0.0.3 fd42::3",
				want:      []string{"dnat_and_snat\n192.0.2.10\n10.0.0.3\n", "dnat_and_snat\n2001:db8::10\nfd42::3\n"},
			},
			{
				name: "no addresses removes stale rule",
				want: []string{"lr-nat-del\n" + string(n.getRouterName()) + "\ndnat_and_snat\n192.0.2.10"},
			},
			{name: "another network", addresses: "10.0.0.3 fd42::3", otherNetwork: true},
			{name: "another instance", addresses: "10.0.0.3 fd42::3", otherTarget: true},
			{name: "OVN failure", addresses: "10.0.0.3 fd42::3", fail: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				clearNATState(t)
				t.Setenv("OVN_TEST_PORT_ADDRESSES", tt.addresses)
				t.Setenv("OVN_TEST_ROUTER_NAT", "[]")
				t.Setenv("OVN_TEST_NAT_ROWS", "")
				t.Setenv("OVN_TEST_FAIL_ADD", "")
				if tt.fail {
					t.Setenv("OVN_TEST_FAIL_ADD", "1")
				}

				err := os.WriteFile(logPath, nil, 0o600)
				require.NoError(t, err)
				network := n
				if tt.otherNetwork {
					network.id++
				}

				targetID := instanceID
				if tt.otherTarget {
					targetID++
				}

				err = network.InstanceDevicePortStart(forwardRemovalInstance{id: targetID})
				if tt.fail {
					require.ErrorContains(t, err, "Failed updating NAT forwards for instance")
					require.ErrorContains(t, err, "injected NAT error")
					return
				}

				require.NoError(t, err)
				log, err := os.ReadFile(logPath)
				require.NoError(t, err)
				for _, want := range tt.want {
					require.Contains(t, string(log), want)
				}

				if tt.otherNetwork || tt.otherTarget {
					require.Empty(t, log)
				}
			})
		}
	})

	t.Run("location commit reconciles instance forwards", func(t *testing.T) {
		t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2 fd42::2")
		var instanceID int
		var sourceMember string
		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			member, err := tx.GetNodeByID(ctx, 1)
			if err != nil {
				return err
			}

			sourceMember = member.Name
			_, err = tx.CreateNode("destination", "127.0.0.1:8443")
			if err != nil {
				return err
			}

			err = tx.Tx().QueryRowContext(ctx, `SELECT id FROM instances WHERE name = 'c1'`).Scan(&instanceID)
			if err != nil {
				return err
			}

			return tx.UpdateNodeRoles(1, []db.ClusterRole{db.ClusterRoleOVNChassis})
		})
		require.NoError(t, err)
		defer func() {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, `UPDATE instances SET node_id = 1, name = 'c1' WHERE id = ?`, instanceID)
				if err != nil {
					return err
				}

				return tx.UpdateNodeRoles(1, nil)
			})
			require.NoError(t, err)
		}()

		for _, tt := range []struct {
			name        string
			member      string
			distributed bool
			fail        bool
		}{
			{name: "source chassis", member: sourceMember, distributed: true},
			{name: "destination is not a chassis", member: "destination"},
			{name: "move back to chassis", member: sourceMember, distributed: true},
			{name: "OVN failure is returned after commit", member: "destination", fail: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				clearNATState(t)
				err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					return tx.UpdateInstanceNode(ctx, api.ProjectDefaultName, "c1", "c1", instanceID, tt.member, 0, 0)
				})
				require.NoError(t, err)
				t.Setenv("OVN_TEST_FAIL_ADD", "")
				if tt.fail {
					t.Setenv("OVN_TEST_FAIL_ADD", "1")
				}

				err = os.WriteFile(logPath, nil, 0o600)
				require.NoError(t, err)
				err = UpdateInstanceForwards(ctx, n.state, instanceID)
				if tt.fail {
					require.ErrorContains(t, err, "injected NAT error")
					return
				}

				require.NoError(t, err)
				log, err := os.ReadFile(logPath)
				require.NoError(t, err)
				output := string(log)
				require.Contains(t, output, "dnat_and_snat\n192.0.2.10\n10.0.0.2\n")
				require.Contains(t, output, "dnat_and_snat\n2001:db8::10\nfd42::2\n")
				port := string(n.getInstanceDevicePortName("test-uuid", "eth0"))
				if tt.distributed {
					require.Contains(t, output, "\n"+port+"\n00:16:3e:01:02:03\n")
				} else {
					require.NotContains(t, output, "\n"+port+"\n")
				}
			})
		}

		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)
		require.NoError(t, UpdateInstanceForwards(ctx, n.state, instanceID+1))
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Empty(t, log)

		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, `UPDATE instances SET name = 'renamed' WHERE id = ?`, instanceID)
			return err
		})
		require.NoError(t, err)
		clearNATState(t)
		require.NoError(t, UpdateInstanceForwards(ctx, n.state, instanceID))
		log, err = os.ReadFile(logPath)
		require.NoError(t, err)
		require.Contains(t, string(log), "dnat_and_snat\n192.0.2.10\n10.0.0.2\n")
	})

	t.Run("chassis changes reconcile local instance forwards", func(t *testing.T) {
		t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2 fd42::2")
		var remoteID int64
		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			var err error
			remoteID, err = tx.CreateNode("other-chassis", "127.0.0.1:8444")
			return err
		})
		require.NoError(t, err)
		defer func() {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, `UPDATE nodes SET state = ? WHERE id = 1;
UPDATE instances SET node_id = 1 WHERE name = 'c1'`, db.ClusterMemberStateCreated)
				if err != nil {
					return err
				}

				err = tx.UpdateNodeRoles(1, nil)
				if err != nil {
					return err
				}

				return tx.UpdateNodeRoles(remoteID, nil)
			})
			require.NoError(t, err)
		}()

		for _, tt := range []struct {
			name        string
			chassis     string
			evacuated   bool
			apply       func() error
			distributed bool
			fail        bool
		}{
			{name: "no assigned chassis", apply: n.forwardNATUpdateForLocalInstances, distributed: true},
			{name: "only remote chassis", chassis: "remote", apply: n.forwardNATUpdateForLocalInstances},
			{name: "local chassis", chassis: "local", apply: n.forwardNATUpdateForLocalInstances, distributed: true},
			{name: "evacuate", chassis: "local", evacuated: true, apply: n.Evacuate},
			{name: "restore", chassis: "local", apply: n.Restore, distributed: true},
			{name: "restore reports OVN failure", chassis: "local", apply: n.Restore, fail: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				clearNATState(t)
				err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					for id, member := range map[int64]string{1: "local", remoteID: "remote"} {
						var roles []db.ClusterRole
						if tt.chassis == member {
							roles = []db.ClusterRole{db.ClusterRoleOVNChassis}
						}

						err := tx.UpdateNodeRoles(id, roles)
						if err != nil {
							return err
						}
					}

					memberState := db.ClusterMemberStateCreated
					if tt.evacuated {
						memberState = db.ClusterMemberStateEvacuated
					}

					_, err := tx.Tx().ExecContext(ctx, `UPDATE nodes SET state = ? WHERE id = 1`, memberState)
					return err
				})
				require.NoError(t, err)
				t.Setenv("OVN_TEST_FAIL_ADD", "")
				if tt.fail {
					t.Setenv("OVN_TEST_FAIL_ADD", "1")
				}

				err = os.WriteFile(logPath, nil, 0o600)
				require.NoError(t, err)
				err = tt.apply()
				if tt.fail {
					require.ErrorContains(t, err, "injected NAT error")
					return
				}

				require.NoError(t, err)
				log, err := os.ReadFile(logPath)
				require.NoError(t, err)
				output := string(log)
				require.Contains(t, output, "dnat_and_snat\n192.0.2.10\n10.0.0.2\n")
				require.Contains(t, output, "dnat_and_snat\n2001:db8::10\nfd42::2\n")
				port := string(n.getInstanceDevicePortName("test-uuid", "eth0"))
				if tt.distributed {
					require.Contains(t, output, "\n"+port+"\n00:16:3e:01:02:03\n")
				} else {
					require.NotContains(t, output, "\n"+port+"\n")
				}
			})
		}

		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, `UPDATE instances SET node_id = ? WHERE name = 'c1'`, remoteID)
			return err
		})
		require.NoError(t, err)
		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)
		require.NoError(t, n.forwardNATUpdateForLocalInstances())
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Empty(t, log)

		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, `UPDATE instances SET node_id = 1 WHERE name = 'c1'`)
			return err
		})
		require.NoError(t, err)
		otherNetwork := n
		otherNetwork.id++
		require.NoError(t, otherNetwork.forwardNATUpdateForLocalInstances())
		log, err = os.ReadFile(logPath)
		require.NoError(t, err)
		require.Empty(t, log)
	})

	tests := []struct {
		name      string
		address   string
		addresses string
		ingress   string
		hwaddr    string
		existing  bool
		want      []string
		wantErr   string
	}{
		{name: "IPv4 distributed volatile MAC", address: "192.0.2.10", addresses: "00:16:3e:01:02:03 fd42::2 10.0.0.2", want: []string{"dnat_and_snat\n192.0.2.10\n10.0.0.2\n", string(n.getInstanceDevicePortName("test-uuid", "eth0")) + "\n00:16:3e:01:02:03"}},
		{name: "IPv6 distributed configured MAC", address: "2001:db8::10", addresses: "10.0.0.2 fd42::2", hwaddr: "00:16:3e:04:05:06", want: []string{"dnat_and_snat\n2001:db8::10\nfd42::2\n", string(n.getInstanceDevicePortName("test-uuid", "eth0")) + "\n00:16:3e:04:05:06"}},
		{name: "routed centralized", address: "192.0.2.10", addresses: "10.0.0.2", ingress: "routed", want: []string{"dnat_and_snat\n192.0.2.10\n10.0.0.2\n"}},
		{name: "missing family removes stale rule", address: "192.0.2.10", addresses: "fd42::2", existing: true, want: []string{"lr-nat-del\n" + string(n.getRouterName()) + "\ndnat_and_snat\n192.0.2.10"}},
		{name: "invalid distributed MAC", address: "192.0.2.10", addresses: "10.0.0.2", hwaddr: "bad", wantErr: "Failed parsing MAC address"},
		{name: "absent forward removes stale rule", address: "192.0.2.11", existing: true, want: []string{"lr-nat-del\n" + string(n.getRouterName()) + "\ndnat_and_snat\n192.0.2.11"}},
		{name: "concurrent add collision updates existing rule", address: "192.0.2.10", addresses: "10.0.0.2", want: []string{"set\nnat\n22222222-2222-2222-2222-222222222222\n", `logical_ip="10.0.0.2"`}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearNATState(t)
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, `DELETE FROM networks_config WHERE network_id = ? AND key = 'ovn.ingress_mode';
	DELETE FROM instances_devices_config WHERE instance_device_id = (SELECT id FROM instances_devices WHERE name = 'eth0') AND key = 'hwaddr'`, uplinkID)
				if err != nil {
					return err
				}

				if tt.ingress != "" {
					_, err = tx.Tx().ExecContext(ctx, `INSERT INTO networks_config (network_id, key, value) VALUES (?, 'ovn.ingress_mode', ?)`, uplinkID, tt.ingress)
					if err != nil {
						return err
					}
				}

				if tt.hwaddr != "" {
					_, err = tx.Tx().ExecContext(ctx, `INSERT INTO instances_devices_config (instance_device_id, key, value) VALUES ((SELECT id FROM instances_devices WHERE name = 'eth0'), 'hwaddr', ?)`, tt.hwaddr)
				}

				return err
			})
			require.NoError(t, err)
			err = os.WriteFile(logPath, nil, 0o600)
			require.NoError(t, err)
			t.Setenv("OVN_TEST_PORT_ADDRESSES", tt.addresses)
			raceAdd := ""
			if tt.name == "concurrent add collision updates existing rule" {
				raceAdd = "1"
			}

			t.Setenv("OVN_TEST_RACE_ADD", raceAdd)
			t.Setenv("OVN_TEST_ROUTER_NAT", "[]")
			t.Setenv("OVN_TEST_NAT_ROWS", "")
			if tt.existing {
				t.Setenv("OVN_TEST_ROUTER_NAT", "[22222222-2222-2222-2222-222222222222]")
				t.Setenv("OVN_TEST_NAT_ROWS", "22222222-2222-2222-2222-222222222222,dnat_and_snat,"+tt.address)
			}

			err = n.forwardNATApply(net.ParseIP(tt.address))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			log, err := os.ReadFile(logPath)
			require.NoError(t, err)
			for _, want := range tt.want {
				require.Contains(t, string(log), want)
			}

			require.NotContains(t, string(log), "wait-until")
			require.NotContains(t, string(log), "lxd-forward")
		})
	}

	t.Run("retry when NIC address changes during apply", func(t *testing.T) {
		clearNATState(t)
		t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2")
		t.Setenv("OVN_TEST_ROUTER_NAT", "[]")
		t.Setenv("OVN_TEST_CHANGED", filepath.Join(dir, "changed-address"))
		require.NoError(t, os.WriteFile(logPath, nil, 0o600))

		err := n.forwardNATApply(net.ParseIP("192.0.2.10"))
		require.NoError(t, err)
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Contains(t, string(log), "lr-nat-add")
		require.Contains(t, string(log), `logical_ip="10.0.0.3"`)
	})

	t.Run("retry when target MAC changes during apply", func(t *testing.T) {
		clearNATState(t)
		t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2")
		t.Setenv("OVN_TEST_ROUTER_NAT", "[]")
		ready := filepath.Join(dir, "ready")
		release := filepath.Join(dir, "release")
		t.Setenv("OVN_TEST_READY", ready)
		t.Setenv("OVN_TEST_RELEASE", release)
		require.NoError(t, os.WriteFile(logPath, nil, 0o600))

		done := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- n.forwardNATApply(net.ParseIP("192.0.2.10"))
			close(done)
		}()
		defer func() {
			_ = os.WriteFile(release, nil, 0o600)
			<-done
		}()

		require.Eventually(t, func() bool {
			_, err := os.Stat(ready)
			return err == nil
		}, 5*time.Second, 10*time.Millisecond)

		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, `UPDATE instances_config SET value = '00:16:3e:04:05:06' WHERE key = 'volatile.eth0.hwaddr'`)
			return err
		})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(release, nil, 0o600))
		require.NoError(t, <-result)

		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Contains(t, string(log), "00:16:3e:01:02:03")
		require.Contains(t, string(log), `external_mac="00:16:3e:04:05:06"`)
	})

	t.Run("stop after desired NAT state keeps changing", func(t *testing.T) {
		clearNATState(t)
		addressPath := filepath.Join(dir, "flapping-address")
		require.NoError(t, os.WriteFile(addressPath, []byte("10.0.0.2\n"), 0o600))
		t.Setenv("OVN_TEST_FLAP", addressPath)
		t.Setenv("OVN_TEST_ROUTER_NAT", "[]")

		err := n.forwardNATApply(net.ParseIP("192.0.2.10"))
		require.ErrorContains(t, err, "Forward state keeps changing")
	})

	t.Run("ingress changes reconcile existing NAT forwards", func(t *testing.T) {
		t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2 fd42::2")
		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, `UPDATE instances_config SET value = '00:16:3e:01:02:03' WHERE key = 'volatile.eth0.hwaddr'`)
			return err
		})
		require.NoError(t, err)

		for _, tt := range []struct {
			name string
			mode string
			fail bool
		}{
			{name: "routed", mode: "routed"},
			{name: "l2proxy", mode: "l2proxy"},
			{name: "default"},
			{name: "OVN failure", fail: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				clearNATState(t)
				t.Setenv("OVN_TEST_ROUTER_NAT", "[]")
				t.Setenv("OVN_TEST_NAT_ROWS", "")
				err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
					_, err := tx.Tx().ExecContext(ctx, `DELETE FROM networks_config WHERE network_id = ? AND key = 'ovn.ingress_mode'`, uplinkID)
					if err != nil {
						return err
					}

					if tt.mode != "" {
						_, err = tx.Tx().ExecContext(ctx, `INSERT INTO networks_config (network_id, key, value) VALUES (?, 'ovn.ingress_mode', ?)`, uplinkID, tt.mode)
					}

					return err
				})
				require.NoError(t, err)
				if tt.fail {
					t.Setenv("OVN_TEST_FAIL_ADD", "1")
				}

				err = os.WriteFile(logPath, nil, 0o600)
				require.NoError(t, err)
				err = n.handleDependencyChange("uplink", map[string]string{"ovn.ingress_mode": tt.mode}, []string{"ovn.ingress_mode"})
				if tt.fail {
					require.ErrorContains(t, err, "injected NAT error")
					return
				}

				require.NoError(t, err)
				log, err := os.ReadFile(logPath)
				require.NoError(t, err)
				output := string(log)
				require.Contains(t, output, "dnat_and_snat\n192.0.2.10\n10.0.0.2\n")
				require.Contains(t, output, "dnat_and_snat\n2001:db8::10\nfd42::2\n")
				port := string(n.getInstanceDevicePortName("test-uuid", "eth0"))
				if tt.mode == "routed" {
					require.NotContains(t, output, "\n"+port+"\n")
				} else {
					require.Contains(t, output, "\n"+port+"\n00:16:3e:01:02:03\n")
				}
			})
		}

		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)
		require.NoError(t, n.handleDependencyChange("uplink", nil, []string{"bridge.mtu"}))
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Empty(t, log)
	})

	t.Run("routed ingress cleanup preserves remote NAT forwards only", func(t *testing.T) {
		clearNATState(t)
		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			remoteID, err := tx.CreateNode("remote-ingress", "127.0.0.1:8445")
			if err != nil {
				return err
			}

			_, err = tx.Tx().ExecContext(ctx, `UPDATE instances SET node_id = ? WHERE name = 'c1'`, remoteID)
			return err
		})
		require.NoError(t, err)
		defer func() {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.Tx().ExecContext(ctx, `UPDATE instances SET node_id = 1 WHERE name = 'c1'`)
				return err
			})
			require.NoError(t, err)
		}()
		t.Setenv("OVN_TEST_INGRESS_CLEANUP", "1")
		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)

		err = n.handleDependencyChange("uplink", map[string]string{"ovn.ingress_mode": "routed"}, []string{"ovn.ingress_mode"})
		require.NoError(t, err)
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		output := string(log)
		require.Contains(t, output, "remove\nlogical_router\n"+string(n.getRouterName())+"\nnat\n44444444-4444-4444-4444-444444444444\n")
		mutation := output[strings.Index(output, "\nremove\n"):]
		require.NotContains(t, mutation, "22222222-2222-2222-2222-222222222222")
		require.NotContains(t, mutation, "33333333-3333-3333-3333-333333333333")
		require.NotContains(t, output, "\nlr-nat-del\n")

		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			id, _, err := tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
			if err != nil {
				return err
			}

			return tx.UpdateNetworkForward(ctx, networkID, id, api.NetworkForwardPut{Config: map[string]string{"target_address": "10.0.0.2"}})
		})
		require.NoError(t, err)
		defer func() {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				id, _, err := tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
				if err != nil {
					return err
				}

				return tx.UpdateNetworkForward(ctx, networkID, id, api.NetworkForwardPut{Config: map[string]string{"target_instance": "c1", "target_device": "eth0"}})
			})
			require.NoError(t, err)
		}()
		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)
		err = n.handleDependencyChange("uplink", map[string]string{"ovn.ingress_mode": "routed"}, []string{"ovn.ingress_mode"})
		require.NoError(t, err)
		log, err = os.ReadFile(logPath)
		require.NoError(t, err)
		output = string(log)
		mutation = output[strings.Index(output, "\nremove\n"):]
		require.Contains(t, mutation, "22222222-2222-2222-2222-222222222222")
		require.NotContains(t, mutation, "33333333-3333-3333-3333-333333333333")
	})

	t.Run("mode transitions and rollback", func(t *testing.T) {
		clearNATState(t)
		t.Setenv("OVN_TEST_PORT_ADDRESSES", "10.0.0.2")
		t.Setenv("OVN_TEST_FAIL_ADD", "")
		t.Setenv("OVN_TEST_FAIL_LB", "")
		t.Setenv("OVN_TEST_LB", "1")
		n.config["ipv4.nat"] = "true"
		n.config["ipv4.address"] = "10.0.0.1/24"

		err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			_, err := tx.Tx().ExecContext(ctx, `DELETE FROM instances_devices_config WHERE instance_device_id = (SELECT id FROM instances_devices WHERE name = 'eth0') AND key = 'hwaddr'`)
			return err
		})
		require.NoError(t, err)

		client, err := openvswitch.NewOVN(globalConfig.NetworkOVNNorthboundConnection(), globalConfig.NetworkOVNSSL)
		require.NoError(t, err)

		getForward := func() (int64, *api.NetworkForward) {
			var id int64
			var forward *api.NetworkForward
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				id, forward, err = tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
				return err
			})
			require.NoError(t, err)
			return id, forward
		}

		natConfig := map[string]string{"target_instance": "c1", "target_device": "eth0"}
		lbConfig := map[string]string{"target_address": "10.0.0.3"}
		for _, tt := range []struct {
			name     string
			config   map[string]string
			existing bool
			want     []string
		}{
			{name: "NAT to LB", config: lbConfig, existing: true, want: []string{"lb-add\n", "lr-nat-del\n"}},
			{name: "LB to NAT", config: natConfig, want: []string{"lr-nat-add\n", "destroy\nload_balancer\n"}},
			{name: "NAT update", config: natConfig, existing: true, want: []string{"set\nnat\n"}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				clearNATState(t)
				routerNAT := "[]"
				natRows := ""
				if tt.existing {
					routerNAT = "[22222222-2222-2222-2222-222222222222]"
					natRows = "22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10"
				}

				t.Setenv("OVN_TEST_ROUTER_NAT", routerNAT)
				t.Setenv("OVN_TEST_NAT_ROWS", natRows)
				id, old := getForward()
				next := &api.NetworkForward{ListenAddress: old.ListenAddress}
				next.SetWritable(api.NetworkForwardPut{Config: tt.config})
				err := os.WriteFile(logPath, nil, 0o600)
				require.NoError(t, err)
				reverter := revert.New()
				err = n.forwardUpdateReconciled(client, id, old, next, reverter)
				require.NoError(t, err)
				reverter.Success()
				_, got := getForward()
				require.Equal(t, tt.config, got.Config)
				log, err := os.ReadFile(logPath)
				require.NoError(t, err)
				for _, want := range tt.want {
					require.Contains(t, string(log), want)
				}
			})
		}

		id, old := getForward()
		lb := &api.NetworkForward{ListenAddress: old.ListenAddress}
		lb.SetWritable(api.NetworkForwardPut{Config: lbConfig})
		t.Setenv("OVN_TEST_ROUTER_NAT", "[22222222-2222-2222-2222-222222222222]")
		t.Setenv("OVN_TEST_NAT_ROWS", "22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10")
		reverter := revert.New()
		err = n.forwardUpdateReconciled(client, id, old, lb, reverter)
		require.NoError(t, err)
		reverter.Success()

		id, old = getForward()
		nat := &api.NetworkForward{ListenAddress: old.ListenAddress}
		nat.SetWritable(api.NetworkForwardPut{Config: natConfig})
		t.Setenv("OVN_TEST_ROUTER_NAT", "[]")
		t.Setenv("OVN_TEST_NAT_ROWS", "")
		t.Setenv("OVN_TEST_FAIL_ADD", "1")
		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)
		reverter = revert.New()
		err = n.forwardUpdateReconciled(client, id, old, nat, reverter)
		require.ErrorContains(t, err, "injected NAT error")
		reverter.Fail()
		_, got := getForward()
		require.Equal(t, lbConfig, got.Config)
		log, err := os.ReadFile(logPath)
		require.NoError(t, err)
		require.Contains(t, string(log), "lb-add\n")
		require.Contains(t, string(log), "get\nlogical_router\n")

		t.Setenv("OVN_TEST_FAIL_ADD", "")
		id, old = getForward()
		reverter = revert.New()
		err = n.forwardUpdateReconciled(client, id, old, nat, reverter)
		require.NoError(t, err)
		reverter.Success()

		id, old = getForward()
		t.Setenv("OVN_TEST_FAIL_LB", "1")
		t.Setenv("OVN_TEST_ROUTER_NAT", "[22222222-2222-2222-2222-222222222222]")
		t.Setenv("OVN_TEST_NAT_ROWS", "22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10")
		err = os.WriteFile(logPath, nil, 0o600)
		require.NoError(t, err)
		reverter = revert.New()
		err = n.forwardUpdateReconciled(client, id, old, lb, reverter)
		require.ErrorContains(t, err, "injected load balancer error")
		reverter.Fail()
		_, got = getForward()
		require.Equal(t, natConfig, got.Config)
		log, err = os.ReadFile(logPath)
		require.NoError(t, err)
		require.Contains(t, string(log), "set\nnat\n")
		require.Contains(t, string(log), "destroy\nload_balancer\n")

		t.Setenv("OVN_TEST_FAIL_LB", "")
		id, old = getForward()
		reverter = revert.New()
		err = n.forwardUpdateReconciled(client, id, old, lb, reverter)
		require.NoError(t, err)
		newer := api.NetworkForwardPut{Config: map[string]string{"target_address": "10.0.0.4"}}
		err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
			return tx.UpdateNetworkForward(ctx, networkID, id, newer)
		})
		require.NoError(t, err)

		reverter.Fail()
		_, got = getForward()
		require.Equal(t, newer.Config, got.Config)

		reverter = revert.New()
		err = n.forwardUpdateReconciled(client, id, old, lb, reverter)
		require.True(t, api.StatusErrorCheck(err, http.StatusConflict), "Unexpected error: %v", err)
		_, got = getForward()
		require.Equal(t, newer.Config, got.Config)

		t.Run("concurrent mode switch reconciles latest mode", func(t *testing.T) {
			ready := filepath.Join(dir, "mode-ready")
			release := filepath.Join(dir, "mode-release")
			t.Setenv("OVN_TEST_LB_READY", ready)
			t.Setenv("OVN_TEST_LB_RELEASE", release)
			t.Setenv("OVN_TEST_ROUTER_NAT", "[22222222-2222-2222-2222-222222222222]")
			t.Setenv("OVN_TEST_NAT_ROWS", "22222222-2222-2222-2222-222222222222,dnat_and_snat,192.0.2.10")
			err := os.WriteFile(logPath, nil, 0o600)
			require.NoError(t, err)

			id, before := getForward()
			done := make(chan struct{})
			result := make(chan error, 1)
			go func() {
				reverter := revert.New()
				err := n.forwardUpdateReconciled(client, id, before, nat, reverter)
				if err == nil {
					reverter.Success()
				} else {
					reverter.Fail()
				}

				result <- err
				close(done)
			}()
			defer func() {
				_ = os.WriteFile(release, nil, 0o600)
				<-done
			}()

			require.Eventually(t, func() bool {
				_, err := os.Stat(ready)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)
			err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.UpdateNetworkForward(ctx, networkID, id, newer)
			})
			require.NoError(t, err)
			err = os.WriteFile(release, nil, 0o600)
			require.NoError(t, err)
			require.NoError(t, <-result)
			_, got := getForward()
			require.Equal(t, newer.Config, got.Config)
			log, err := os.ReadFile(logPath)
			require.NoError(t, err)
			output := string(log)
			destroy := strings.Index(output, "\ndestroy\nload_balancer\n")
			lbAdd := strings.LastIndex(output, "\nlb-add\n")
			natRemove := strings.LastIndex(output, "\nlr-nat-del\n")
			require.GreaterOrEqual(t, destroy, 0)
			require.Greater(t, lbAdd, destroy)
			require.Greater(t, natRemove, lbAdd)
		})
	})
}

func TestForwardNATValidate(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	networkID, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
	require.NoError(t, err)

	_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO projects (name, description) VALUES ('other', '');
INSERT INTO instances (node_id, name, architecture, type, project_id, ephemeral, description) VALUES
	(1, 'c1', 1, 0, 1, 0, ''),
	(1, 'ephemeral', 1, 0, 1, 1, ''),
	(1, 'profiled', 1, 0, 1, 0, ''),
	(1, 'foreign', 1, 0, (SELECT id FROM projects WHERE name = 'other'), 0, '');
INSERT INTO instances_devices (instance_id, name, type) VALUES
	((SELECT id FROM instances WHERE name = 'c1'), 'eth0', 1),
	((SELECT id FROM instances WHERE name = 'c1'), 'eth1', 1),
	((SELECT id FROM instances WHERE name = 'c1'), 'wrong', 1),
	((SELECT id FROM instances WHERE name = 'c1'), 'disk', 2),
	((SELECT id FROM instances WHERE name = 'ephemeral'), 'eth0', 1);
INSERT INTO instances_devices_config (instance_device_id, key, value)
	SELECT id, 'network', CASE WHEN name = 'wrong' THEN 'other' ELSE 'ovn0' END
	FROM instances_devices WHERE name IN ('eth0', 'eth1', 'wrong');
INSERT INTO profiles (name, description, project_id) VALUES ('forward-profile', '', 1);
INSERT INTO profiles_devices (profile_id, name, type) VALUES ((SELECT id FROM profiles WHERE name = 'forward-profile'), 'eth0', 1);
INSERT INTO profiles_devices_config (profile_device_id, key, value)
	VALUES ((SELECT id FROM profiles_devices WHERE profile_id = (SELECT id FROM profiles WHERE name = 'forward-profile')), 'network', 'ovn0');
INSERT INTO instances_profiles (instance_id, profile_id, apply_order)
	VALUES ((SELECT id FROM instances WHERE name = 'profiled'), (SELECT id FROM profiles WHERE name = 'forward-profile'), 1);
`)
	require.NoError(t, err)

	existingID, err := tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
		ListenAddress:     "192.0.2.10",
		NetworkForwardPut: api.NetworkForwardPut{Config: map[string]string{"target_instance": "c1", "target_device": "eth0"}},
	})
	require.NoError(t, err)

	baseConfig := map[string]string{
		"ipv4.nat":                      "true",
		"ipv6.nat":                      "true",
		"ipv4.address":                  "10.0.0.1/24",
		"ipv6.address":                  "fd42::1/64",
		"volatile.network.ipv4.address": "192.0.2.1",
		"volatile.network.ipv6.address": "2001:db8::1",
	}

	tests := []struct {
		name      string
		address   string
		instance  string
		device    string
		forwardID int64
		config    map[string]string
		wantErr   string
	}{
		{name: "different address family", address: "2001:db8::10", instance: "c1", device: "eth0", forwardID: -1},
		{name: "same forward update", address: "192.0.2.10", instance: "c1", device: "eth0", forwardID: existingID},
		{name: "different device", address: "192.0.2.11", instance: "c1", device: "eth1", forwardID: -1},
		{name: "profile NIC", address: "192.0.2.11", instance: "profiled", device: "eth0", forwardID: -1},
		{name: "duplicate target", address: "192.0.2.11", instance: "c1", device: "eth0", forwardID: -1, wantErr: "already has a forward"},
		{name: "IPv4 NAT disabled", address: "192.0.2.11", instance: "c1", device: "eth0", forwardID: -1, config: map[string]string{"ipv4.nat": "false"}, wantErr: "ipv4.nat=true"},
		{name: "IPv6 NAT disabled", address: "2001:db8::10", instance: "c1", device: "eth0", forwardID: -1, config: map[string]string{"ipv6.nat": "false"}, wantErr: "ipv6.nat=true"},
		{name: "IPv4 subnet", address: "10.0.0.20", instance: "c1", device: "eth0", forwardID: -1, wantErr: "within the network subnet"},
		{name: "IPv6 subnet", address: "fd42::20", instance: "c1", device: "eth0", forwardID: -1, wantErr: "within the network subnet"},
		{name: "IPv4 uplink", address: "192.0.2.1", instance: "c1", device: "eth0", forwardID: -1, wantErr: "network uplink address"},
		{name: "IPv6 uplink", address: "2001:db8::1", instance: "c1", device: "eth0", forwardID: -1, wantErr: "network uplink address"},
		{name: "missing instance", address: "192.0.2.11", instance: "missing", device: "eth0", forwardID: -1, wantErr: "does not exist"},
		{name: "other project", address: "192.0.2.11", instance: "foreign", device: "eth0", forwardID: -1, wantErr: "does not exist"},
		{name: "ephemeral target", address: "192.0.2.11", instance: "ephemeral", device: "eth0", forwardID: -1},
		{name: "missing device", address: "192.0.2.11", instance: "c1", device: "missing", forwardID: -1, wantErr: "not a NIC connected"},
		{name: "wrong type", address: "192.0.2.11", instance: "c1", device: "disk", forwardID: -1, wantErr: "not a NIC connected"},
		{name: "wrong network", address: "192.0.2.11", instance: "c1", device: "wrong", forwardID: -1, wantErr: "not a NIC connected"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := maps.Clone(baseConfig)
			maps.Copy(config, tt.config)
			n := ovn{common: common{name: "ovn0", project: api.ProjectDefaultName, config: config}}
			forward := api.NetworkForwardPut{Config: map[string]string{"target_instance": tt.instance, "target_device": tt.device}}
			err := n.forwardNATValidate(ctx, tx, net.ParseIP(tt.address), tt.forwardID, forward)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}
