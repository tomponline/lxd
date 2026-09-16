package engine

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

func TestPlacementEngineApplyRunsStagesInOrder(t *testing.T) {
	candidates := []db.NodeInfo{{ID: 1}, {ID: 2}, {ID: 3}}

	// keepFirst and dropByID(1) only compose to a non-empty result in one order: dropping ID 1
	// first leaves [2, 3] for keepFirst to reduce to [2], whereas keepFirst first leaves [1] for
	// dropByID(1) to empty out.
	keepFirst := func(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
		first, _ := candidates.First()
		return candidates.Keep(func(c db.NodeInfo) bool { return c.ID == first.ID }), nil
	}

	dropByID := func(id int64) FilterStage {
		return func(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
			return candidates.Keep(func(c db.NodeInfo) bool { return c.ID != id }), nil
		}
	}

	e := New(context.Background(), nil, &models.PlacementArgs{}, candidates)
	require.NoError(t, e.Apply(Stage{
		Label:  "drop",
		Filter: dropByID(1),
	}))
	require.NoError(t, e.Apply(Stage{
		Label:  "keep first",
		Filter: keepFirst,
	}))

	got, err := e.Result()
	require.NoError(t, err)
	require.Equal(t, &db.NodeInfo{ID: 2}, got)
}

func TestPlacementEngineApplyLabelsErrorAndKeepsCandidates(t *testing.T) {
	candidates := []db.NodeInfo{{ID: 1}}
	wantErr := errors.New("boom")

	fail := func(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
		return models.Candidates{}, wantErr
	}

	e := New(context.Background(), nil, &models.PlacementArgs{}, candidates)

	err := e.Apply(Stage{
		Label:  "failing",
		Filter: fail,
	})
	require.ErrorIs(t, err, wantErr)
	require.EqualError(t, err, `Failed applying placement stage "failing": boom`)

	got, err := e.Result()
	require.NoError(t, err)
	require.Equal(t, &candidates[0], got)
}

func TestPlacementEngineApplyRunsFilterOnlyWhenStageApplies(t *testing.T) {
	for _, applies := range []bool{true, false} {
		ran := false
		stage := Stage{
			Label: "conditional",
			Condition: func(args *models.PlacementArgs) bool {
				return applies
			},
			Filter: func(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
				ran = true
				return candidates, nil
			},
		}

		err := New(context.Background(), nil, &models.PlacementArgs{}, []db.NodeInfo{{ID: 1}}).Apply(stage)
		require.NoError(t, err)
		require.Equal(t, applies, ran)
	}
}

func TestPlacementEngineApplyRejectsStageWithoutFilter(t *testing.T) {
	err := New(context.Background(), nil, &models.PlacementArgs{}, nil).Apply(Stage{Label: "empty"})
	require.EqualError(t, err, `Failed applying placement stage "empty": Missing filter`)
}

func TestPlacementEngineApplySkipsFilterWithoutCandidates(t *testing.T) {
	ran := false
	stage := Stage{
		Label: "unreached",
		Filter: func(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
			ran = true
			return candidates, nil
		},
	}

	err := New(context.Background(), nil, &models.PlacementArgs{}, nil).Apply(stage)
	require.NoError(t, err)
	require.False(t, ran, "a filter must not run when no candidates remain")
}

func TestPlacementEngineResultWithNoFiltersApplied(t *testing.T) {
	candidates := []db.NodeInfo{{ID: 1}, {ID: 2}}

	got, err := New(context.Background(), nil, &models.PlacementArgs{}, candidates).Result()
	require.NoError(t, err)
	require.Equal(t, &candidates[0], got)
}

func TestPlacementEngineResultWithNoCandidatesIsNotFound(t *testing.T) {
	got, err := New(context.Background(), nil, &models.PlacementArgs{}, nil).Result()
	require.True(t, api.StatusErrorCheck(err, http.StatusNotFound))
	require.Nil(t, got)
}
