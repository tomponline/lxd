package main

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/canonical/lxd/shared/features"
)

func TestPlacementGroupDefaultConfig(t *testing.T) {
	if !features.IsEnabled(features.FailureDomainPlacement) {
		t.Skip("requires LXD_FEATURES=failure_domain_placement")
	}

	// Nil config (e.g. a create request that omits "config" entirely): must not panic, and scope
	// still ends up defaulted.
	got := placementGroupDefaultConfig(nil)
	assert.Equal(t, "host", got["scope"])

	// scope missing alongside other keys: defaulted, other keys untouched.
	got = placementGroupDefaultConfig(map[string]string{"policy": "spread", "rigor": "strict"})
	assert.Equal(t, map[string]string{"policy": "spread", "rigor": "strict", "scope": "host"}, got)

	// scope already set to a non-empty value: left unchanged.
	got = placementGroupDefaultConfig(map[string]string{"scope": "failure-domain"})
	assert.Equal(t, "failure-domain", got["scope"])

	got = placementGroupDefaultConfig(map[string]string{"scope": "bogus"})
	assert.Equal(t, "bogus", got["scope"])
}
