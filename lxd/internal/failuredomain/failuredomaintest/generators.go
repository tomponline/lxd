// Package failuredomaintest provides rapid generators of failure domain names for property tests.
package failuredomaintest

import (
	"pgregory.net/rapid"
)

// Pool is a small set of failure domain names. Random subsets of a small pool overlap often, so a
// property test exercises real narrowing and intersection.
var Pool = []string{"fd1", "fd2", "fd3", "fd4", "fd5"}

// GenSubset draws a random subset of pool. It keeps the order of pool, so the result has no
// duplicates.
func GenSubset(t *rapid.T, pool []string, label string) []string {
	var subset []string
	for _, name := range pool {
		if rapid.Bool().Draw(t, label+"-"+name) {
			subset = append(subset, name)
		}
	}

	return subset
}
