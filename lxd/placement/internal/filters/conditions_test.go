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

func TestHasClusterGroupWithoutPlacementGroup(t *testing.T) {
	runConditionTests(t, filters.HasClusterGroupWithoutPlacementGroup, []conditionTest{
		{
			name: "no cluster group",
			args: models.PlacementArgs{},
			want: false,
		},
		{
			name: "cluster group",
			args: models.PlacementArgs{
				ClusterGroupName: "g1",
			},
			want: true,
		},
		{
			name: "cluster group and placement group",
			args: models.PlacementArgs{
				ClusterGroupName: "g1",
				PlacementGroup:   &api.PlacementGroup{Name: "pg1"},
			},
			want: false,
		},
	})
}

func TestHasPlacementGroupAndExcludedFailureDomains(t *testing.T) {
	runConditionTests(t, filters.HasPlacementGroupAndExcludedFailureDomains, []conditionTest{
		{
			name: "no exclude list",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{Name: "pg1"},
			},
			want: false,
		},
		{
			name: "no placement group",
			args: models.PlacementArgs{
				ExcludedFailureDomains: []string{"rack1"},
			},
			want: false,
		},
		{
			name: "placement group and exclude list",
			args: models.PlacementArgs{
				PlacementGroup:         &api.PlacementGroup{Name: "pg1"},
				ExcludedFailureDomains: []string{"rack1"},
			},
			want: true,
		},
	})
}

func TestHasFailureDomainScope(t *testing.T) {
	runConditionTests(t, filters.HasFailureDomainScope, []conditionTest{
		{
			name: "no placement group",
			args: models.PlacementArgs{},
			want: false,
		},
		{
			name: "host scope",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{
					Config: map[string]string{"scope": api.PlacementScopeHost},
				},
			},
			want: false,
		},
		{
			name: "failure domain scope",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{
					Config: map[string]string{"scope": api.PlacementScopeFailureDomain},
				},
			},
			want: true,
		},
	})
}

func TestHasProjectMemberLimit(t *testing.T) {
	runConditionTests(t, filters.HasProjectMemberLimit, []conditionTest{
		{
			name: "no limit",
			args: models.PlacementArgs{},
			want: false,
		},
		{
			name: "limit",
			args: models.PlacementArgs{
				ProjectMaxHosts: 1,
			},
			want: true,
		},
	})
}
