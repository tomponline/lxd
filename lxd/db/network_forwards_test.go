//go:build linux && cgo && !agent

package db_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/shared/api"
)

func TestNetworkForwardInstanceTarget(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	defer cleanup()

	ctx := context.Background()
	networkID, err := tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
	require.NoError(t, err)

	_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO projects (name, description) VALUES ('other', '');
INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES
	(1, 'c1', 1, 0, 1, ''),
	(1, 'c2', 1, 0, 1, ''),
	(1, 'c1', 1, 0, (SELECT id FROM projects WHERE name = 'other'), '');
`)
	require.NoError(t, err)

	config := map[string]string{"target_instance": "c1", "target_device": "eth0", "user.note": "value"}
	forwardID, err := tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
		ListenAddress:     "192.0.2.10",
		NetworkForwardPut: api.NetworkForwardPut{Config: config},
	})
	require.NoError(t, err)

	var projectName string
	err = tx.Tx().QueryRowContext(ctx, `
SELECT projects.name
FROM networks_forwards_instances
JOIN instances ON instances.id = networks_forwards_instances.instance_id
JOIN projects ON projects.id = instances.project_id
WHERE network_forward_id = ?
`, forwardID).Scan(&projectName)
	require.NoError(t, err)
	require.Equal(t, api.ProjectDefaultName, projectName)

	var count int
	err = tx.Tx().QueryRowContext(ctx, `
SELECT COUNT(*) FROM networks_forwards_config
WHERE network_forward_id = ? AND key IN ('target_instance', 'target_device')
`, forwardID).Scan(&count)
	require.NoError(t, err)
	require.Zero(t, count)

	_, forward, err := tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
	require.NoError(t, err)
	require.Equal(t, config, forward.Config)

	lbID, err := tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
		ListenAddress:     "192.0.2.11",
		NetworkForwardPut: api.NetworkForwardPut{Config: map[string]string{"target_address": "10.0.0.2"}},
	})
	require.NoError(t, err)
	forwards, err := tx.GetNetworkForwards(ctx, networkID, false)
	require.NoError(t, err)
	require.Len(t, forwards, 2)
	require.Equal(t, config, forwards[forwardID].Config)
	require.Equal(t, map[string]string{"target_address": "10.0.0.2"}, forwards[lbID].Config)

	_, err = tx.Tx().ExecContext(ctx, `UPDATE instances SET name = 'renamed' WHERE name = 'c1' AND project_id = 1`)
	require.NoError(t, err)
	_, forward, err = tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
	require.NoError(t, err)
	require.Equal(t, "renamed", forward.Config["target_instance"])
	require.Equal(t, "c1", config["target_instance"])

	err = tx.UpdateNetworkForward(ctx, networkID, forwardID, api.NetworkForwardPut{Config: map[string]string{
		"target_instance": "c2",
		"target_device":   "eth1",
	}})
	require.NoError(t, err)
	_, forward, err = tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"target_instance": "c2", "target_device": "eth1"}, forward.Config)

	err = tx.UpdateNetworkForward(ctx, networkID, forwardID, api.NetworkForwardPut{Config: map[string]string{
		"target_address": "10.0.0.2",
	}})
	require.NoError(t, err)
	_, forward, err = tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"target_address": "10.0.0.2"}, forward.Config)
	err = tx.Tx().QueryRowContext(ctx, `SELECT COUNT(*) FROM networks_forwards_instances WHERE network_forward_id = ?`, forwardID).Scan(&count)
	require.NoError(t, err)
	require.Zero(t, count)

	err = tx.UpdateNetworkForward(ctx, networkID, forwardID, api.NetworkForwardPut{Config: map[string]string{
		"target_instance": "renamed",
		"target_device":   "eth0",
	}})
	require.NoError(t, err)
	err = tx.DeleteNetworkForward(ctx, networkID, forwardID)
	require.NoError(t, err)
	err = tx.Tx().QueryRowContext(ctx, `SELECT COUNT(*) FROM networks_forwards_instances WHERE network_forward_id = ?`, forwardID).Scan(&count)
	require.NoError(t, err)
	require.Zero(t, count)
}

func TestNetworkForwardInstanceTargetInvalidUpdateRollsBack(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	var networkID, forwardID int64
	err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO projects (name, description) VALUES ('other', '');
INSERT INTO instances (node_id, name, architecture, type, project_id, description) VALUES
	(1, 'c1', 1, 0, 1, ''),
	(1, 'foreign', 1, 0, (SELECT id FROM projects WHERE name = 'other'), '');
`)
		if err != nil {
			return err
		}

		forwardID, err = tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
			ListenAddress: "192.0.2.10",
			NetworkForwardPut: api.NetworkForwardPut{
				Description: "original",
				Config:      map[string]string{"target_instance": "c1", "target_device": "eth0"},
			},
		})
		return err
	})
	require.NoError(t, err)

	for name, config := range map[string]map[string]string{
		"missing device":   {"target_instance": "c1"},
		"missing instance": {"target_device": "eth0"},
		"unknown instance": {"target_instance": "missing", "target_device": "eth0"},
		"other project":    {"target_instance": "foreign", "target_device": "eth0"},
	} {
		t.Run(name, func(t *testing.T) {
			err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				return tx.UpdateNetworkForward(ctx, networkID, forwardID, api.NetworkForwardPut{
					Description: "changed",
					Config:      config,
				})
			})
			require.True(t, api.StatusErrorCheck(err, http.StatusBadRequest), "Unexpected error: %v", err)

			err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				_, err := tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
					ListenAddress:     "192.0.2.11",
					NetworkForwardPut: api.NetworkForwardPut{Config: config},
				})
				return err
			})
			require.True(t, api.StatusErrorCheck(err, http.StatusBadRequest), "Unexpected error: %v", err)

			var forward *api.NetworkForward
			var missingErr error
			err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
				var err error
				_, forward, err = tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
				if err != nil {
					return err
				}

				_, _, missingErr = tx.GetNetworkForward(ctx, networkID, false, "192.0.2.11")
				return nil
			})
			require.NoError(t, err)
			require.True(t, api.StatusErrorCheck(missingErr, http.StatusNotFound), "Unexpected error: %v", missingErr)
			require.Equal(t, "original", forward.Description)
			require.Equal(t, map[string]string{"target_instance": "c1", "target_device": "eth0"}, forward.Config)
		})
	}
}
