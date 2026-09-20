package placement

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/engine"
	"github.com/canonical/lxd/lxd/placement/internal/filters"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/features"
)

// ErrNoEligibleCandidate marks the error that PlaceInstance returns when a stage legitimately leaves
// no candidate cluster member. The error wraps the stage error, which carries the reason.
var ErrNoEligibleCandidate = errors.New("No eligible candidate cluster member")

// Request holds the inputs of one placement decision.
type Request struct {
	// Candidates are the cluster members to choose from.
	Candidates []db.NodeInfo

	// PlacementGroup is the group the instance belongs to, or nil.
	PlacementGroup *api.PlacementGroup

	// ClusterGroupName restricts the candidates to a cluster group when no placement group applies.
	ClusterGroupName string

	// ExcludedFailureDomains is the cluster-wide instances.placement.failure_domain.exclude list.
	ExcludedFailureDomains []string

	// Project is the project of the instance. Its limits.placement.hosts.max applies while the
	// failure_domain_placement preview is on.
	Project api.Project

	// Evacuation excludes the instances of the local member from the placement group accounting,
	// because they are about to leave it.
	Evacuation bool
}

// projectMemberLimitStage applies limits.placement.hosts.max of the project.
var projectMemberLimitStage = engine.Stage{
	Label:     "project member limit",
	Condition: filters.HasProjectMemberLimit,
	Filter:    filters.FilterByProjectFootprint,
}

// newPlacementArgs converts req into the arguments of the placement stages.
func newPlacementArgs(req Request) (*models.PlacementArgs, error) {
	args := &models.PlacementArgs{
		PlacementGroup:         req.PlacementGroup,
		ClusterGroupName:       req.ClusterGroupName,
		ExcludedFailureDomains: req.ExcludedFailureDomains,
		ProjectName:            req.Project.Name,
		Evacuation:             req.Evacuation,
	}

	// The project limit exists only while the failure_domain_placement preview is on.
	raw := ""
	if features.IsEnabled(features.FailureDomainPlacement) {
		raw = req.Project.Config["limits.placement.hosts.max"]
	}

	if raw != "" {
		maxHosts, err := strconv.Atoi(raw)
		if err != nil {
			return nil, fmt.Errorf("Invalid value for \"limits.placement.hosts.max\": %w", err)
		}

		args.ProjectMaxHosts = maxHosts
	}

	return args, nil
}

// PlaceInstance applies the placement stages to req.Candidates and returns the most preferred
// cluster member that remains. When a stage excludes every candidate, the error wraps
// ErrNoEligibleCandidate (check with errors.Is) and the reason. Any other failure is returned as-is,
// including the NotFound error for an empty candidates list.
func PlaceInstance(ctx context.Context, tx *db.ClusterTx, req Request) (*db.NodeInfo, error) {
	args, err := newPlacementArgs(req)
	if err != nil {
		return nil, err
	}

	stages := []engine.Stage{
		{
			Label:     "cluster group",
			Condition: filters.HasClusterGroupWithoutPlacementGroup,
			Filter:    filters.FilterByClusterGroup,
		},
		{
			Label:     "placement group members",
			Condition: filters.HasPlacementGroup,
			Filter:    filters.LoadPlacementGroupMembers,
		},
		{
			Label:     "excluded failure domains",
			Condition: filters.HasPlacementGroupAndExcludedFailureDomains,
			Filter:    filters.FilterByClusterFailureDomains,
		},
		{
			Label:     "placement policy and rigor",
			Condition: filters.HasPlacementGroup,
			Filter:    filters.FilterByPolicyAndRigor,
		},
		{
			Label:     "spread within failure domain",
			Condition: filters.HasFailureDomainScope,
			Filter:    filters.FilterBySpreadWithinDomain,
		},
		projectMemberLimitStage,
		{
			Label:  "least loaded order",
			Filter: filters.OrderByLeastLoaded,
		},
	}

	placementEngine := engine.New(ctx, tx, args, req.Candidates)
	for _, stage := range stages {
		err := placementEngine.Apply(stage)
		if err != nil {
			return nil, placementError(err)
		}
	}

	return placementEngine.Result()
}

// placementError wraps the error of a stage that legitimately left no candidate in
// ErrNoEligibleCandidate, and returns any other error as-is.
func placementError(err error) error {
	_, isNoCandidates := errors.AsType[*filters.NoCandidatesError](err)
	if !isNoCandidates {
		return err
	}

	return fmt.Errorf("%w: %w", ErrNoEligibleCandidate, err)
}

// CheckProjectMemberLimit applies limits.placement.hosts.max of project to an instance that a client
// placed on target. Only the project member limit stage runs. The error wraps ErrNoEligibleCandidate
// when target would push the project over the limit.
func CheckProjectMemberLimit(ctx context.Context, tx *db.ClusterTx, target db.NodeInfo, project api.Project) error {
	args, err := newPlacementArgs(Request{Project: project})
	if err != nil {
		return err
	}

	err = engine.New(ctx, tx, args, []db.NodeInfo{target}).Apply(projectMemberLimitStage)
	if err != nil {
		return placementError(err)
	}

	return nil
}
