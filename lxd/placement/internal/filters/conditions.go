package filters

import (
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

// HasPlacementGroup reports whether the instance belongs to a placement group.
func HasPlacementGroup(args *models.PlacementArgs) bool {
	return args.PlacementGroup != nil
}

// HasClusterGroupWithoutPlacementGroup reports whether a cluster group restricts the instance and no
// placement group replaces that restriction.
func HasClusterGroupWithoutPlacementGroup(args *models.PlacementArgs) bool {
	return args.ClusterGroupName != "" && !HasPlacementGroup(args)
}

// HasPlacementGroupAndExcludedFailureDomains reports whether the cluster-wide failure domain
// exclude list applies to the instance.
func HasPlacementGroupAndExcludedFailureDomains(args *models.PlacementArgs) bool {
	return HasPlacementGroup(args) && len(args.ExcludedFailureDomains) > 0
}

// HasFailureDomainScope reports whether the placement group applies its policy to failure domains.
func HasFailureDomainScope(args *models.PlacementArgs) bool {
	return HasPlacementGroup(args) && args.PlacementGroup.Config["scope"] == api.PlacementScopeFailureDomain
}

// HasProjectMemberLimit reports whether the project limits the number of cluster members that its
// instances use.
func HasProjectMemberLimit(args *models.PlacementArgs) bool {
	return args.ProjectMaxHosts != 0
}
