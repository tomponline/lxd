package engine

import (
	"context"
	"fmt"
	"net/http"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

// FilterStage narrows or reorders the candidates using whatever models.PlacementArgs fields
// its own algorithm needs — dropping members for a requirement, demoting them for a preference —
// or returns an error when it lacks a required input or no candidates remain.
type FilterStage func(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error)

// Condition reports whether a stage applies to a placement decision.
type Condition func(args *models.PlacementArgs) bool

// Stage is one step of a placement decision.
type Stage struct {
	// Label identifies the stage in errors.
	Label string

	// Condition decides if Filter runs. A nil Condition means that the stage always applies.
	Condition Condition

	// Filter narrows or reorders the candidates.
	Filter FilterStage
}

// PlacementEngine narrows a candidate cluster member list by applying a sequence of FilterStages
// using ctx/tx/models.PlacementArgs.
type PlacementEngine struct {
	ctx        context.Context
	tx         *db.ClusterTx
	args       *models.PlacementArgs
	candidates models.Candidates
}

// New starts a placement decision over the given members.
func New(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, members []db.NodeInfo) *PlacementEngine {
	return &PlacementEngine{
		ctx:        ctx,
		tx:         tx,
		args:       args,
		candidates: models.NewCandidates(members),
	}
}

// Apply runs the filter of an applicable stage against the engine's current candidates, and
// replaces them only when the filter succeeds. It skips the filter when no candidates remain. It
// returns the error of the filter with the stage label added to identify the failed stage.
func (e *PlacementEngine) Apply(stage Stage) error {
	if stage.Condition != nil && !stage.Condition(e.args) {
		return nil
	}

	if stage.Filter == nil {
		return fmt.Errorf("Failed applying placement stage %q: Missing filter", stage.Label)
	}

	if e.candidates.Len() == 0 {
		return nil
	}

	candidates, err := stage.Filter(e.ctx, e.tx, e.args, e.candidates)
	if err != nil {
		return fmt.Errorf("Failed applying placement stage %q: %w", stage.Label, err)
	}

	e.candidates = candidates

	return nil
}

// Result returns the most preferred candidate left by the applied FilterStages, so an ordering
// stage applied last yields that ordering's top pick. It returns NotFound when no candidates
// remain.
func (e *PlacementEngine) Result() (*db.NodeInfo, error) {
	first, ok := e.candidates.First()
	if !ok {
		return nil, api.StatusErrorf(http.StatusNotFound, "No suitable cluster member found")
	}

	return &first, nil
}
