package filters_test

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/instance/instancetype"
)

// candidatesNamed returns the candidates with the given names, in candidate order.
func candidatesNamed(candidates []db.NodeInfo, names ...string) []db.NodeInfo {
	filtered := make([]db.NodeInfo, 0, len(names))
	for _, candidate := range candidates {
		if slices.Contains(names, candidate.Name) {
			filtered = append(filtered, candidate)
		}
	}

	return filtered
}

// createInstance records a container of the default project on a member, in a placement group when
// group is not empty.
func createInstance(t *testing.T, testCluster *db.Cluster, name string, node string, group string) {
	err := testCluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		instanceID, err := cluster.CreateInstance(ctx, tx.Tx(), cluster.Instance{
			Name:    name,
			Node:    node,
			Project: "default",
			Type:    instancetype.Container,
		})
		if err != nil {
			return err
		}

		if group == "" {
			return nil
		}

		return cluster.CreateInstanceConfig(ctx, tx.Tx(), instanceID, map[string]string{"placement.group": group})
	})
	require.NoError(t, err)
}
