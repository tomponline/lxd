package filters

import (
	"context"
	"errors"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

// FilterBySpreadWithinDomain prefers, within the compliant failure domains, the hosts this group
// hasn't already placed an instance on.
func FilterBySpreadWithinDomain(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	if args.MemberToInst == nil {
		return models.Candidates{}, errors.New("Missing placement group members")
	}

	isUnused := func(c db.NodeInfo) bool {
		_, used := args.MemberToInst[c.ID]
		return !used
	}

	return candidates.Prefer(isUnused), nil
}
