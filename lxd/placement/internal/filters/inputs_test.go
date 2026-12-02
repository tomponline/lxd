package filters_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/engine"
	"github.com/canonical/lxd/lxd/placement/internal/filters"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

type missingInputTest struct {
	name    string
	args    models.PlacementArgs
	wantErr string
}

// runMissingInputTests runs filter without a database transaction, because a filter must check its
// inputs before it uses one.
func runMissingInputTests(t *testing.T, filter engine.FilterStage, tests []missingInputTest) {
	t.Helper()

	candidates := models.NewCandidates([]db.NodeInfo{{ID: 1}})
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := filter(context.Background(), nil, &tt.args, candidates)
			require.EqualError(t, err, tt.wantErr)
		})
	}
}

func TestFilterByClusterGroupRequiresInputs(t *testing.T) {
	runMissingInputTests(t, filters.FilterByClusterGroup, []missingInputTest{
		{
			name:    "no cluster group name",
			args:    models.PlacementArgs{},
			wantErr: "Missing cluster group name",
		},
	})
}

func TestLoadPlacementGroupMembersRequiresInputs(t *testing.T) {
	runMissingInputTests(t, filters.LoadPlacementGroupMembers, []missingInputTest{
		{
			name:    "no placement group",
			args:    models.PlacementArgs{},
			wantErr: "Missing placement group",
		},
		{
			name: "no placement group name",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{},
			},
			wantErr: "Missing placement group name",
		},
		{
			name: "no placement group project",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{Name: "pg1"},
			},
			wantErr: "Missing placement group project",
		},
	})
}

func TestFilterByClusterFailureDomainsRequiresInputs(t *testing.T) {
	runMissingInputTests(t, filters.FilterByClusterFailureDomains, []missingInputTest{
		{
			name:    "no excluded failure domains",
			args:    models.PlacementArgs{},
			wantErr: "Missing excluded failure domains",
		},
		{
			name: "failure domains not loaded",
			args: models.PlacementArgs{
				ExcludedFailureDomains: []string{"rack1"},
			},
			wantErr: "Missing failure domains of cluster members",
		},
	})
}

func TestFilterByPolicyAndRigorRequiresInputs(t *testing.T) {
	runMissingInputTests(t, filters.FilterByPolicyAndRigor, []missingInputTest{
		{
			name:    "no placement group",
			args:    models.PlacementArgs{},
			wantErr: "Missing placement group",
		},
		{
			name: "placement group members not loaded",
			args: models.PlacementArgs{
				PlacementGroup: &api.PlacementGroup{Name: "pg1"},
			},
			wantErr: "Missing placement group members",
		},
		{
			name: "failure domains not loaded",
			args: models.PlacementArgs{
				MemberToInst: map[int64][]int64{},
				PlacementGroup: &api.PlacementGroup{
					Config: map[string]string{"scope": api.PlacementScopeFailureDomain},
				},
			},
			wantErr: "Missing failure domains of cluster members",
		},
	})
}

func TestFilterBySpreadWithinDomainRequiresInputs(t *testing.T) {
	runMissingInputTests(t, filters.FilterBySpreadWithinDomain, []missingInputTest{
		{
			name:    "placement group members not loaded",
			args:    models.PlacementArgs{},
			wantErr: "Missing placement group members",
		},
	})
}

func TestFilterByProjectFootprintRequiresInputs(t *testing.T) {
	runMissingInputTests(t, filters.FilterByProjectFootprint, []missingInputTest{
		{
			name: "no project name",
			args: models.PlacementArgs{
				ProjectMaxHosts: 1,
			},
			wantErr: "Missing project name",
		},
		{
			name: "no project member limit",
			args: models.PlacementArgs{
				ProjectName: "default",
			},
			wantErr: "Invalid project member limit 0",
		},
	})
}
