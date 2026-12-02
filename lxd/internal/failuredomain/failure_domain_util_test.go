package failuredomain

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"pgregory.net/rapid"

	"github.com/canonical/lxd/lxd/internal/failuredomain/failuredomaintest"
)

// stringSet builds a map[string]struct{} from items.
func stringSet(items ...string) map[string]struct{} {
	s := make(map[string]struct{}, len(items))
	for _, item := range items {
		s[item] = struct{}{}
	}

	return s
}

// TestValidateFailureDomainsProperty asserts a name is accepted only if it's present in known.
func TestValidateFailureDomainsProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		known := failuredomaintest.GenSubset(t, failuredomaintest.Pool, "known")
		names := failuredomaintest.GenSubset(t, failuredomaintest.Pool, "names")

		err := ValidateFailureDomains(stringSet(known...), names)

		allKnown := true
		for _, name := range names {
			if !slices.Contains(known, name) {
				allKnown = false
				break
			}
		}

		if allKnown {
			assert.NoError(t, err)
		} else {
			assert.Error(t, err)
		}
	})
}

func TestValidateFailureDomainsEmptyNamesAlwaysValid(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		known := failuredomaintest.GenSubset(t, failuredomaintest.Pool, "known")

		assert.NoError(t, ValidateFailureDomains(stringSet(known...), nil))
	})
}

// TestValidateFailureDomainsReportsAllInvalidNames asserts every unknown name is identified in
// the returned error, not just the first one.
func TestValidateFailureDomainsReportsAllInvalidNames(t *testing.T) {
	err := ValidateFailureDomains(stringSet("fd1", "fd2"), []string{"fd1", "bogus1", "fd2", "bogus2"})
	if !assert.Error(t, err) {
		return
	}

	assert.Contains(t, err.Error(), "bogus1")
	assert.Contains(t, err.Error(), "bogus2")
	assert.NotContains(t, err.Error(), "fd1", "a known name should never be reported as invalid")
	assert.NotContains(t, err.Error(), "fd2", "a known name should never be reported as invalid")
}

// TestValidateFailureDomainsNilAndEmptyInputs covers nil vs. empty names and known inputs.
func TestValidateFailureDomainsNilAndEmptyInputs(t *testing.T) {
	for _, names := range [][]string{nil, {}} {
		for _, known := range []map[string]struct{}{nil, {}} {
			assert.NoError(t, ValidateFailureDomains(known, names), "empty names is always valid, even against nil/empty known")
		}
	}

	// A non-empty names against a nil/empty known is always rejected.
	for _, known := range []map[string]struct{}{nil, {}} {
		assert.Error(t, ValidateFailureDomains(known, []string{"fd1"}))
	}
}

func TestParseFailureDomains(t *testing.T) {
	assert.Nil(t, ParseFailureDomains(""))
	assert.Nil(t, ParseFailureDomains("  "))
	assert.Equal(t, []string{"a"}, ParseFailureDomains("a"))
	assert.Equal(t, []string{"a", "b"}, ParseFailureDomains(" a , b "))
	assert.Equal(t, []string{"a", "b"}, ParseFailureDomains("a,,b,"))
}
