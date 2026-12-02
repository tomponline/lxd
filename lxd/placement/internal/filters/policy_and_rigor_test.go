package filters

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/internal/failuredomain/failuredomaintest"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

// The bucket functions are exercised here with string keys standing in for failure domain names.

// genNonEmptyDomainSubset draws a non-empty random subset of pool.
func genNonEmptyDomainSubset(t *rapid.T, pool []string, label string) []string {
	subset := failuredomaintest.GenSubset(t, pool, label)
	if len(subset) == 0 {
		return []string{rapid.SampledFrom(pool).Draw(t, label+"-fallback")}
	}

	return subset
}

// genBucketInstanceCounts assigns each candidate key an independently-drawn number of instances
// (0-3), used as bucketToInst's per-key instance list length. Keys with 0 are omitted, matching
// how real callers never store an empty instance list for a bucket.
func genBucketInstanceCounts(t *rapid.T, keys []string) map[string][]int64 {
	counts := make(map[string][]int64, len(keys))
	var nextID int64
	for _, k := range keys {
		n := rapid.IntRange(0, 3).Draw(t, "count-"+k)
		if n == 0 {
			continue
		}

		instances := make([]int64, n)
		for i := range instances {
			instances[i] = nextID
			nextID++
		}

		counts[k] = instances
	}

	return counts
}

// membersIn returns one member per key, with the member IDs 1..n, and the bucket function that maps
// a member back to its key.
func membersIn(keys []string) ([]db.NodeInfo, func(db.NodeInfo) string) {
	members := make([]db.NodeInfo, 0, len(keys))
	for i := range keys {
		members = append(members, db.NodeInfo{ID: int64(i + 1)})
	}

	return members, func(c db.NodeInfo) string { return keys[c.ID-1] }
}

// TestCompliantBucketsSubsetProperty asserts the result is always a subset of the candidate keys.
func TestCompliantBucketsSubsetProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		keys := genNonEmptyDomainSubset(t, failuredomaintest.Pool, "keys")
		bucketToInst := genBucketInstanceCounts(t, keys)
		policy := genPolicy(t)

		compliant, err := compliantBuckets(policy, keys, bucketToInst)
		if err != nil {
			return
		}

		for _, k := range compliant {
			assert.Contains(t, keys, k)
		}
	})
}

// TestCompliantBucketsSpreadExcludesUsedProperty asserts spread's defining invariant: a bucket that
// already has any instance is never compliant.
func TestCompliantBucketsSpreadExcludesUsedProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		keys := genNonEmptyDomainSubset(t, failuredomaintest.Pool, "keys")
		bucketToInst := genBucketInstanceCounts(t, keys)

		compliant, err := compliantBuckets(api.PlacementPolicySpread, keys, bucketToInst)
		if err != nil {
			// Only possible when every key already has an instance.
			for _, k := range keys {
				assert.NotEmpty(t, bucketToInst[k])
			}

			return
		}

		for _, k := range compliant {
			assert.Empty(t, bucketToInst[k])
		}
	})
}

// TestCompliantBucketsCompactValidTieBreakSetProperty asserts the result is always a subset of the
// keys tied for the maximum instance count.
func TestCompliantBucketsCompactValidTieBreakSetProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		keys := genNonEmptyDomainSubset(t, failuredomaintest.Pool, "keys")
		bucketToInst := genBucketInstanceCounts(t, keys)

		compliant, err := compliantBuckets(api.PlacementPolicyCompact, keys, bucketToInst)

		if len(bucketToInst) == 0 {
			assert.NoError(t, err)
			assert.ElementsMatch(t, keys, compliant)
			return
		}

		// An error here would be a real regression, not an expected outcome.
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		maxCount := -1
		for _, k := range keys {
			if len(bucketToInst[k]) > maxCount {
				maxCount = len(bucketToInst[k])
			}
		}

		for _, k := range compliant {
			assert.Len(t, bucketToInst[k], maxCount)
		}
	})
}

// TestCompliantBucketsCompactKeepsEveryTiedCandidate asserts a tie for the maximum count never
// excludes an eligible bucket: fd1 and fd2 both hold two instances, fd1 is not a candidate, and fd2
// complies.
func TestCompliantBucketsCompactKeepsEveryTiedCandidate(t *testing.T) {
	bucketToInst := map[string][]int64{
		"fd1": {1, 2},
		"fd2": {3, 4},
		"fd3": {5},
	}

	compliant, err := compliantBuckets(api.PlacementPolicyCompact, []string{"fd2", "fd3"}, bucketToInst)
	require.NoError(t, err)
	require.Equal(t, []string{"fd2"}, compliant)

	// With both tied buckets as candidates, both comply.
	compliant, err = compliantBuckets(api.PlacementPolicyCompact, []string{"fd1", "fd2", "fd3"}, bucketToInst)
	require.NoError(t, err)
	require.Equal(t, []string{"fd1", "fd2"}, compliant)

	// Only the tied bucket that is not a candidate remains: nothing complies.
	_, err = compliantBuckets(api.PlacementPolicyCompact, []string{"fd3"}, bucketToInst)
	_, isNoCandidates := errors.AsType[*NoCandidatesError](err)
	require.True(t, isNoCandidates, "Expected a NoCandidatesError, got: %v", err)
}

// TestApplyPolicyAndRigorPermissiveRanksByCount asserts the rank order of a permissive policy on a
// fixed example: spread puts the bucket with the fewest instances first, compact the one with the
// most, and every candidate stays.
func TestApplyPolicyAndRigorPermissiveRanksByCount(t *testing.T) {
	keys := []string{"fd1", "fd2", "fd3"}
	members, bucketOf := membersIn(keys)
	bucketToInst := map[string][]int64{
		"fd2": {1},
		"fd3": {2, 3, 4},
	}

	spread, err := applyPolicyAndRigor(api.PlacementPolicySpread, api.PlacementRigorPermissive, models.NewCandidates(members), bucketOf, bucketToInst)
	require.NoError(t, err)
	require.Equal(t, []db.NodeInfo{members[0], members[1], members[2]}, spread.All())
	require.Equal(t, []db.NodeInfo{members[0]}, spread.Preferred())

	compact, err := applyPolicyAndRigor(api.PlacementPolicyCompact, api.PlacementRigorPermissive, models.NewCandidates(members), bucketOf, bucketToInst)
	require.NoError(t, err)
	require.Equal(t, []db.NodeInfo{members[2], members[1], members[0]}, compact.All())
	require.Equal(t, []db.NodeInfo{members[2]}, compact.Preferred())
}

// TestApplyPolicyAndRigorPermissiveOrderProperty asserts the rigor fallback contract: a permissive
// policy never fails, keeps every candidate, and orders them by the instance count of their bucket.
func TestApplyPolicyAndRigorPermissiveOrderProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		keys := genNonEmptyDomainSubset(t, failuredomaintest.Pool, "keys")
		bucketToInst := genBucketInstanceCounts(t, keys)
		policy := genPolicy(t)
		members, bucketOf := membersIn(keys)

		ranked, err := applyPolicyAndRigor(policy, api.PlacementRigorPermissive, models.NewCandidates(members), bucketOf, bucketToInst)
		require.NoError(t, err)
		require.Equal(t, len(members), ranked.Len())
		require.ElementsMatch(t, members, ranked.All())

		counts := make([]int, 0, len(members))
		for _, c := range ranked.All() {
			counts = append(counts, len(bucketToInst[bucketOf(c)]))
		}

		if policy == api.PlacementPolicyCompact {
			slices.Reverse(counts)
		}

		assert.True(t, slices.IsSorted(counts), "counts along the ranking: %v", counts)
	})
}
