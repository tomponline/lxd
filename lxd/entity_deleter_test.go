package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	clusterConfig "github.com/canonical/lxd/lxd/cluster/config"
	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/request"
	"github.com/canonical/lxd/lxd/state"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/entity"
)

func TestProjectForceDeleteDoesNotPreDeleteNetworkForwards(t *testing.T) {
	cluster, cleanup := db.NewTestCluster(t)
	defer cleanup()

	ctx := context.Background()
	var networkID int64
	var globalConfig *clusterConfig.Config
	err := cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		var err error
		globalConfig, err = clusterConfig.Load(ctx, tx)
		if err != nil {
			return err
		}

		networkID, err = tx.CreateNetwork(ctx, api.ProjectDefaultName, "ovn0", "", db.NetworkTypeOVN, nil)
		if err != nil {
			return err
		}

		_, err = tx.Tx().ExecContext(ctx, `
INSERT INTO instances (node_id, name, architecture, type, project_id, description)
VALUES (1, 'c1', 1, 0, 1, '')`)
		if err != nil {
			return err
		}

		_, err = tx.CreateNetworkForward(ctx, networkID, false, &api.NetworkForwardsPost{
			ListenAddress: "192.0.2.10",
			NetworkForwardPut: api.NetworkForwardPut{
				Config: map[string]string{"target_instance": "c1", "target_device": "eth0"},
			},
		})
		return err
	})
	require.NoError(t, err)

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ovs-vsctl"), []byte("#!/bin/sh\necho 'OVN unavailable' >&2\nexit 1\n"), 0o755))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	s := &state.State{DB: &db.DB{Cluster: cluster}, GlobalConfig: globalConfig}
	entities := map[entity.Type]map[int]*api.URL{}
	err = doProjectForceDelete(ctx, request.ClientTypeNormal, nil, s, api.ProjectDefaultName, entities)
	require.NoError(t, err)

	err = cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		_, _, err := tx.GetNetworkForward(ctx, networkID, false, "192.0.2.10")
		require.NoError(t, err)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, doProjectForceDelete(ctx, request.ClientTypeNotifier, nil, s, api.ProjectDefaultName, entities))
}

// TestGetEntityDeleterCoversAllProjectEntityTypes checks that every entity type
// that requires a project has a corresponding deleter registered in
// getEntityDeleter. If a new project-level entity type is added without a
// deleter, this test will fail.
func TestGetEntityDeleterCoversAllProjectEntityTypes(t *testing.T) {
	// These project-level entity types are intentionally excluded: they are
	// sub-entities that are deleted implicitly when their parent is deleted,
	// so no top-level deleter is needed.
	noDeleterNeeded := map[entity.Type]bool{
		entity.TypeContainer:             true, // alias for TypeInstance; deleted via instanceDeleter
		entity.TypeInstanceBackup:        true, // deleted when instance is deleted
		entity.TypeInstanceSnapshot:      true, // deleted when instance is deleted
		entity.TypeStorageVolumeBackup:   true, // deleted when volume is deleted
		entity.TypeStorageVolumeSnapshot: true, // deleted when volume is deleted
		entity.TypeImageAlias:            true, // deleted when image is deleted
	}

	for _, entityType := range entity.AllTypes() {
		requiresProject, err := entityType.RequiresProject()
		require.NoError(t, err, "entity type %q failed RequiresProject", entityType)

		if !requiresProject || noDeleterNeeded[entityType] {
			continue
		}

		_, err = getEntityDeleter(entityType)
		assert.NoError(t, err, "entity type %q requires a project but has no deleter registered in getEntityDeleter", entityType)
	}
}
