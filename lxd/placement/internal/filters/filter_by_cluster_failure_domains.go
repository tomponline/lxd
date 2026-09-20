package filters

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

// FilterByClusterFailureDomains drops the candidates in a failure domain of the cluster-wide exclude
// list (args.ExcludedFailureDomains). A candidate with no failure domain is in no excluded domain,
// so it stays.
func FilterByClusterFailureDomains(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	if len(args.ExcludedFailureDomains) == 0 {
		return models.Candidates{}, errors.New("Missing excluded failure domains")
	}

	if args.MemberDomains == nil {
		return models.Candidates{}, errors.New("Missing failure domains of cluster members")
	}

	isExcluded := func(c db.NodeInfo) bool {
		domain, ok := args.MemberDomains[c.ID]
		return ok && slices.Contains(args.ExcludedFailureDomains, domain)
	}

	allowed := candidates.Keep(func(c db.NodeInfo) bool { return !isExcluded(c) })
	if allowed.Len() == 0 && candidates.Len() > 0 {
		return models.Candidates{}, &NoCandidatesError{Reason: fmt.Sprintf("Every candidate is in one of the excluded failure domains %q", args.ExcludedFailureDomains)}
	}

	return allowed, nil
}
