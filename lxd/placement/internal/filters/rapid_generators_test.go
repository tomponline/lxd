package filters

import (
	"pgregory.net/rapid"

	"github.com/canonical/lxd/shared/api"
)

// genPolicy draws a placement policy.
func genPolicy(t *rapid.T) string {
	return rapid.SampledFrom([]string{api.PlacementPolicySpread, api.PlacementPolicyCompact}).Draw(t, "policy")
}
