package filters

import (
	"context"
	"errors"
	"fmt"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/db/cluster"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

// FilterByProjectFootprint applies a project's limits.placement.hosts.max bound: at or above the
// cap, only already-used hosts remain; below it, unused hosts are preferred. The cap is always
// strict, regardless of a placement group's own rigor.
func FilterByProjectFootprint(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	if args.ProjectName == "" {
		return models.Candidates{}, errors.New("Missing project name")
	}

	if args.ProjectMaxHosts <= 0 {
		return models.Candidates{}, fmt.Errorf("Invalid project member limit %d", args.ProjectMaxHosts)
	}

	used, err := cluster.GetProjectMemberIDs(ctx, tx.Tx(), args.ProjectName)
	if err != nil {
		return models.Candidates{}, fmt.Errorf("Failed loading hosts used by project %q: %w", args.ProjectName, err)
	}

	isUsed := func(c db.NodeInfo) bool {
		_, ok := used[c.ID]
		return ok
	}

	if len(used) >= args.ProjectMaxHosts {
		used := candidates.Keep(isUsed)
		if used.Len() == 0 && candidates.Len() > 0 {
			return models.Candidates{}, &NoCandidatesError{Reason: fmt.Sprintf("Project %q already spans its limits.placement.hosts.max of %d hosts and no candidate is among them", args.ProjectName, args.ProjectMaxHosts)}
		}

		return used, nil
	}

	// Below the cap, growing onto an unused host is preferred; reusing one is still within it.
	return candidates.Prefer(func(c db.NodeInfo) bool { return !isUsed(c) }), nil
}
