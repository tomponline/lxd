package network

import (
	"context"
	"maps"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/shared/api"
)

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
