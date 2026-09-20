package models

import (
	"github.com/canonical/lxd/shared/api"
)

// PlacementArgs bundles every parameter any FilterStage might need. The engine builds one
// per placement decision and sets only the fields the stages it runs actually use.
type PlacementArgs struct {
	// PlacementGroup is the group the instance belongs to, or nil. Its scope, policy and rigor drive
	// the placement-group stages, which run only when it is set.
	PlacementGroup *api.PlacementGroup

	// Evacuation excludes the local member's own instances from the placement group's
	// accounting, since they are about to leave it.
	Evacuation bool

	// ExcludedFailureDomains is the cluster-wide instances.placement.failure_domain.exclude list.
	ExcludedFailureDomains []string

	// ClusterGroupName restricts candidates to a cluster group when no placement group applies.
	ClusterGroupName string

	// MemberToInst and MemberDomains are populated by LoadPlacementGroupMembers for the
	// placement-group stages that follow it in the chain.
	MemberToInst  map[int64][]int64
	MemberDomains MemberFailureDomains

	// ProjectName and ProjectMaxHosts are the instance's project and its limits.placement.hosts.max
	// bound, 0 meaning unset.
	ProjectName     string
	ProjectMaxHosts int
}
