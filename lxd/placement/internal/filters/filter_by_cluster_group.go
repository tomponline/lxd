package filters

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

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
