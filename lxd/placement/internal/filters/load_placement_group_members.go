package filters

import (
	"context"
	"errors"
	"fmt"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

// LoadPlacementGroupMembers fetches this placement group's current per-member instance counts
// into args.MemberToInst (excluding the source member during evacuation) and, when needed,
// args.MemberDomains.
func LoadPlacementGroupMembers(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	if args.PlacementGroup == nil {
		return models.Candidates{}, errors.New("Missing placement group")
	}

	if args.PlacementGroup.Name == "" {
		return models.Candidates{}, errors.New("Missing placement group name")
	}

	if args.PlacementGroup.Project == "" {
		return models.Candidates{}, errors.New("Missing placement group project")
	}

	apiPlacementGroup := args.PlacementGroup
	scope := apiPlacementGroup.Config["scope"]

	var memberID *int64
	if args.Evacuation {
		sourceMemberID := tx.GetNodeID()
		memberID = &sourceMemberID
	}

	memberToInst, err := cluster.GetInstancesInPlacementGroup(ctx, tx.Tx(), apiPlacementGroup.Name, apiPlacementGroup.Project, memberID)
	if err != nil {
		return models.Candidates{}, fmt.Errorf("Failed loading members of placement group %q: %w", apiPlacementGroup.Name, err)
	}

	args.MemberToInst = memberToInst

	if scope == api.PlacementScopeFailureDomain || len(args.ExcludedFailureDomains) > 0 {
		args.MemberDomains, err = cluster.GetNodesFailureDomainNames(ctx, tx.Tx())
		if err != nil {
			return models.Candidates{}, fmt.Errorf("Failed loading failure domains of cluster members: %w", err)
		}
	}

	return candidates, nil
}
