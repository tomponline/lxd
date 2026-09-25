package filters

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

// FilterByPlacementGroup applies args.PlacementGroup's policy: as a requirement under strict
// rigor, as a preference under permissive rigor.
func FilterByPlacementGroup(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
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
	// Get policy and rigor from config.
	policy := apiPlacementGroup.Config["policy"]
	rigor := apiPlacementGroup.Config["rigor"]

	// If this is an evacuation request, exclude instances on the source cluster member.
	var memberID *int64
	if args.Evacuation {
		sourceMemberID := tx.GetNodeID()
		memberID = &sourceMemberID
	}

	memberToInst, err := cluster.GetInstancesInPlacementGroup(ctx, tx.Tx(), apiPlacementGroup.Name, apiPlacementGroup.Project, memberID)
	if err != nil {
		return models.Candidates{}, fmt.Errorf("Failed loading members of placement group %q: %w", apiPlacementGroup.Name, err)
	}

	if rigor == api.PlacementRigorPermissive {
		ranked, err := rankByPolicy(policy, candidates, func(c db.NodeInfo) int { return len(memberToInst[c.ID]) })
		if err != nil {
			return models.Candidates{}, fmt.Errorf("Failed filtering candidate cluster members using placement group %q with %q policy and %q rigor: %w", apiPlacementGroup.Name, policy, rigor, err)
		}

		return ranked, nil
	}

	// Get compliant cluster members using the placement group.
	compliantMembers, err := getCompliantMembers(policy, rigor, candidates.All(), memberToInst)
	if err != nil {
		return models.Candidates{}, fmt.Errorf("Failed filtering candidate cluster members using placement group %q with %q policy and %q rigor: %w", apiPlacementGroup.Name, policy, rigor, err)
	}

	compliant := make(map[int64]struct{}, len(compliantMembers))
	for _, m := range compliantMembers {
		compliant[m.ID] = struct{}{}
	}

	isCompliant := func(c db.NodeInfo) bool {
		_, ok := compliant[c.ID]
		return ok
	}

	return candidates.Keep(isCompliant), nil
}

// rankByPolicy orders the candidates of a permissive placement group by the number of instances of
// the group in their bucket: spread prefers fewer, compact prefers more. Every bucket keeps its own
// tier, so a later requirement falls back in policy order.
func rankByPolicy(policy string, candidates models.Candidates, count func(db.NodeInfo) int) (models.Candidates, error) {
	switch policy {
	case api.PlacementPolicySpread:
		return candidates.Rank(count), nil
	case api.PlacementPolicyCompact:
		return candidates.Rank(func(c db.NodeInfo) int { return -count(c) }), nil
	default:
		return models.Candidates{}, fmt.Errorf("Unsupported policy %q", policy)
	}
}

// FilterByClusterGroup narrows candidates to members of args.ClusterGroupName.
func FilterByClusterGroup(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	if args.ClusterGroupName == "" {
		return models.Candidates{}, errors.New("Missing cluster group name")
	}

	inGroup := func(member db.NodeInfo) bool {
		return slices.Contains(member.Groups, args.ClusterGroupName)
	}

	filtered := candidates.Keep(inGroup)
	if filtered.Len() == 0 && candidates.Len() > 0 {
		return models.Candidates{}, &NoCandidatesError{Reason: fmt.Sprintf("No candidate belongs to cluster group %q", args.ClusterGroupName)}
	}

	return filtered, nil
}

// getCompliantMembers gets the cluster members that comply with a strict placement policy from the provided candidates.
func getCompliantMembers(policy string, rigor string, candidates []db.NodeInfo, memberToInst map[int64][]int64) ([]db.NodeInfo, error) {
	var compliantCandidates []db.NodeInfo

	switch {
	case policy == api.PlacementPolicySpread && rigor == api.PlacementRigorStrict:
		// Spread + Strict: Place at most one instance per cluster member.
		// Filter out candidates that already have instances.
		for _, c := range candidates {
			_, hasInst := memberToInst[c.ID]
			if !hasInst {
				compliantCandidates = append(compliantCandidates, c)
			}
		}

		if len(compliantCandidates) == 0 {
			return nil, &NoCandidatesError{Reason: "Every candidate already hosts an instance from this placement group"}
		}

		return compliantCandidates, nil

	case policy == api.PlacementPolicyCompact && rigor == api.PlacementRigorStrict:
		// Compact + Strict: Place all instances on the same cluster member.
		// The member with the most instances determines the cluster member.
		if len(memberToInst) == 0 {
			// No instances yet.
			// All candidates are valid (first instance determines the member).
			return candidates, nil
		}

		// Every candidate with the maximum count complies, so a tie never excludes an eligible member.
		maxInstances := 0
		for _, instances := range memberToInst {
			maxInstances = max(maxInstances, len(instances))
		}

		for _, c := range candidates {
			if len(memberToInst[c.ID]) == maxInstances {
				compliantCandidates = append(compliantCandidates, c)
			}
		}

		if len(compliantCandidates) == 0 {
			return nil, &NoCandidatesError{Reason: "No candidate cluster member hosts the most instances of this placement group"}
		}

		return compliantCandidates, nil

	default:
		return nil, fmt.Errorf("Unsupported policy %q and rigor %q combination", policy, rigor)
	}
}
