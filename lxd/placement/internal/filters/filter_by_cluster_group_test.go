package filters_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/filters"
	"github.com/canonical/lxd/lxd/placement/internal/models"
)

func TestFilterByClusterGroup(t *testing.T) {
	inG1 := db.NodeInfo{
		ID:     1,
		Name:   "member01",
		Groups: []string{"g1"},
	}

	inG1AndG2 := db.NodeInfo{
		ID:     2,
		Name:   "member02",
		Groups: []string{"g1", "g2"},
	}

	inG2 := db.NodeInfo{
		ID:     3,
		Name:   "member03",
		Groups: []string{"g2"},
	}

	candidates := []db.NodeInfo{inG1, inG1AndG2, inG2}

	tests := []struct {
		name       string
		args       models.PlacementArgs
		candidates []db.NodeInfo
		want       []db.NodeInfo
		wantErr    bool
	}{
		{
			name:       "keeps only members of the group",
			args:       models.PlacementArgs{ClusterGroupName: "g1"},
			candidates: candidates,
			want:       []db.NodeInfo{inG1, inG1AndG2},
		},
		{
			name:       "no member of the group among candidates",
			args:       models.PlacementArgs{ClusterGroupName: "g3"},
			candidates: candidates,
			wantErr:    true,
		},
		{
			name:       "empty candidates: empty result, not an error",
			args:       models.PlacementArgs{ClusterGroupName: "g1"},
			candidates: nil,
			want:       nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := filters.FilterByClusterGroup(context.Background(), nil, &tt.args, models.NewCandidates(tt.candidates))
			if tt.wantErr {
				_, isNoCandidates := errors.AsType[*filters.NoCandidatesError](err)
				require.True(t, isNoCandidates, "Expected a NoCandidatesError, got: %v", err)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got.All())
		})
	}
}
