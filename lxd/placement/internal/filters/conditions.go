package filters

import (
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

// HasPlacementGroup reports whether the instance belongs to a placement group.
func HasPlacementGroup(args *models.PlacementArgs) bool {
	return args.PlacementGroup != nil
}
