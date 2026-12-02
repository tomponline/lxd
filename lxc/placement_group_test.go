package main

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/canonical/lxd/shared/api"
)

// TestPlacementGroupListColumnData covers the scope column, including a group with none of the
// new keys set (rendering empty, not erroring).
func TestPlacementGroupListColumnData(t *testing.T) {
	c := &cmdPlacementGroupList{}

	plain := api.PlacementGroup{
		Config: map[string]string{"policy": "spread", "rigor": "strict"},
	}

	assert.Empty(t, c.scopeColumnData(plain))

	groupA := api.PlacementGroup{
		Name: "group-a",
		Config: map[string]string{
			"policy": "spread",
			"rigor":  "permissive",
			"scope":  api.PlacementScopeFailureDomain,
		},
	}

	assert.Equal(t, api.PlacementScopeFailureDomain, c.scopeColumnData(groupA))
}
