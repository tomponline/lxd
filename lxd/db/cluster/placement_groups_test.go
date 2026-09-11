package cluster

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/lxd/shared/features"
)

// TestPlacementGroupToAPIScopeBackwardCompatibility asserts a missing scope key normalizes to host.
func TestPlacementGroupToAPIScopeBackwardCompatibility(t *testing.T) {
	if !features.IsEnabled(features.FailureDomainPlacement) {
		t.Skip("requires LXD_FEATURES=failure_domain_placement")
	}

	group := PlacementGroup{
		Row: PlacementGroupsRow{
			ID:   1,
			Name: "pg1",
		},
		ProjectName: "default",
	}

	cases := []struct {
		name      string
		configs   map[int64]map[string]string
		wantScope string
	}{
		{
			name:      "no config entry at all for this group",
			configs:   map[int64]map[string]string{},
			wantScope: api.PlacementScopeHost,
		},
		{
			name: "config present but scope key absent (pre-scope group)",
			configs: map[int64]map[string]string{
				1: {"policy": api.PlacementPolicySpread, "rigor": api.PlacementRigorStrict},
			},
			wantScope: api.PlacementScopeHost,
		},
		{
			name: "scope explicitly set to host",
			configs: map[int64]map[string]string{
				1: {"policy": api.PlacementPolicySpread, "rigor": api.PlacementRigorStrict, "scope": api.PlacementScopeHost},
			},
			wantScope: api.PlacementScopeHost,
		},
		{
			name: "scope explicitly set to failure-domain is preserved unchanged",
			configs: map[int64]map[string]string{
				1: {"policy": api.PlacementPolicySpread, "rigor": api.PlacementRigorStrict, "scope": api.PlacementScopeFailureDomain},
			},
			wantScope: api.PlacementScopeFailureDomain,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			got := group.ToAPI(tt.configs)
			assert.Equal(t, tt.wantScope, got.Config["scope"])
		})
	}
}

// TestPlacementGroupToAPIDoesNotMutateInputConfigs asserts ToAPI never writes scope back into
// its input configs map.
func TestPlacementGroupToAPIDoesNotMutateInputConfigs(t *testing.T) {
	if !features.IsEnabled(features.FailureDomainPlacement) {
		t.Skip("requires LXD_FEATURES=failure_domain_placement")
	}

	group := PlacementGroup{
		Row: PlacementGroupsRow{
			ID:   1,
			Name: "pg1",
		},
		ProjectName: "default",
	}

	configs := map[int64]map[string]string{
		1: {"policy": api.PlacementPolicySpread, "rigor": api.PlacementRigorStrict},
	}

	got := group.ToAPI(configs)

	assert.Equal(t, api.PlacementScopeHost, got.Config["scope"])
	_, ok := configs[1]["scope"]
	assert.False(t, ok, "ToAPI must not write scope back into the caller's configs map")
}
