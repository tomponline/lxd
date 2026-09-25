package filters_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/placement/internal/engine"
	"github.com/canonical/lxd/lxd/placement/internal/filters"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

type conditionTest struct {
	name string
	args models.PlacementArgs
	want bool
}

func runConditionTests(t *testing.T, condition engine.Condition, tests []conditionTest) {
	t.Helper()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, condition(&tt.args))
		})
	}
}

func TestHasPlacementGroup(t *testing.T) {
	runConditionTests(t, filters.HasPlacementGroup, []conditionTest{
		{
			name: "no placement group",
			args: models.PlacementArgs{},
			want: false,
		},
		{
			name: "placement group",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{Name: "pg1"},
			},
			want: true,
		},
	})
}
