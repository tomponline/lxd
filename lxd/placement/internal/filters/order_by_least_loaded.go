package filters

import (
	"cmp"
	"context"
	"fmt"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

// OrderByLeastLoaded reorders the candidates within each preference tier from least to most
// loaded, counting both the instances already on each member and those being created on it. It
// never excludes or demotes anything, and members with equal load keep their relative order.
func OrderByLeastLoaded(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	members := candidates.All()
	counts, err := tx.GetNodesInstanceCounts(ctx, members)
	if err != nil {
		return models.Candidates{}, fmt.Errorf("Failed counting instances on %d candidate cluster members: %w", len(members), err)
	}

	return candidates.Sort(func(a, b db.NodeInfo) int {
		return cmp.Compare(counts[a.ID], counts[b.ID])
	}), nil
}
