package filters

import (
	"github.com/canonical/lxd/lxd/placement/internal/models"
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
