package models

import (
	"github.com/canonical/lxd/shared/api"
)

// PlacementArgs bundles every parameter any FilterStage might need. The engine builds one
// per placement decision and sets only the fields the stages it runs actually use.
type PlacementArgs struct {
	// PlacementGroup is the group the instance belongs to, or nil.
	PlacementGroup *api.PlacementGroup
	Evacuation     bool

	// Consulted by FilterByClusterGroup.
	ClusterGroupName string
}
