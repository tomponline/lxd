package filters

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/canonical/lxd/lxd/db"
	"github.com/canonical/lxd/lxd/placement/internal/models"
	"github.com/canonical/lxd/shared/api"
)

// FilterByPolicyAndRigor applies a placement group's policy, branching on scope: scope=failure-domain
// buckets candidates by failure domain, any other scope buckets them by cluster member. The policy
// is a requirement under strict rigor and a preference under permissive rigor.
func FilterByPolicyAndRigor(ctx context.Context, tx *db.ClusterTx, args *models.PlacementArgs, candidates models.Candidates) (models.Candidates, error) {
	if args.PlacementGroup == nil {
		return models.Candidates{}, errors.New("Missing placement group")
	}

	if args.MemberToInst == nil {
		return models.Candidates{}, errors.New("Missing placement group members")
	}

	if args.PlacementGroup.Config["scope"] == api.PlacementScopeFailureDomain && args.MemberDomains == nil {
		return models.Candidates{}, errors.New("Missing failure domains of cluster members")
	}

	apiPlacementGroup := args.PlacementGroup
	scope := apiPlacementGroup.Config["scope"]
	policy := apiPlacementGroup.Config["policy"]
	rigor := apiPlacementGroup.Config["rigor"]

	var result models.Candidates
	var err error

	if scope == api.PlacementScopeFailureDomain {
		// A candidate with no failure domain assigned can never belong to a domain bucket, so it
		// is excluded regardless of rigor.
		assigned := candidates.Keep(func(c db.NodeInfo) bool {
			_, ok := args.MemberDomains[c.ID]
			return ok
		})

		if assigned.Len() == 0 {
			err = &NoCandidatesError{Reason: "No candidate has an assigned failure domain"}
		} else {
			domainOf := func(c db.NodeInfo) string { return args.MemberDomains[c.ID] }
			result, err = applyPolicyAndRigor(policy, rigor, assigned, domainOf, groupInstancesByDomain(args.MemberToInst, args.MemberDomains))
		}
	} else {
		memberOf := func(c db.NodeInfo) int64 { return c.ID }
		result, err = applyPolicyAndRigor(policy, rigor, candidates, memberOf, args.MemberToInst)
	}

	if err != nil {
		return models.Candidates{}, fmt.Errorf("Failed filtering candidate cluster members using placement group %q with %q scope, %q policy and %q rigor: %w", apiPlacementGroup.Name, scope, policy, rigor, err)
	}

	return result, nil
}

// applyPolicyAndRigor applies policy and rigor to candidates. bucketOf gives the bucket of a
// candidate, and bucketToInst the instances of the placement group in every bucket. Strict rigor
// keeps the compliant buckets. Permissive rigor ranks every bucket by its number of instances.
func applyPolicyAndRigor[K comparable](policy string, rigor string, candidates models.Candidates, bucketOf func(db.NodeInfo) K, bucketToInst map[K][]int64) (models.Candidates, error) {
	switch rigor {
	case api.PlacementRigorPermissive:
		return rankByPolicy(policy, candidates, func(c db.NodeInfo) int { return len(bucketToInst[bucketOf(c)]) })
	case api.PlacementRigorStrict:
		compliant, err := compliantBuckets(policy, candidateBuckets(candidates.All(), bucketOf), bucketToInst)
		if err != nil {
			return models.Candidates{}, err
		}

		return candidates.Keep(func(c db.NodeInfo) bool { return slices.Contains(compliant, bucketOf(c)) }), nil
	default:
		return models.Candidates{}, fmt.Errorf("Unsupported rigor %q", rigor)
	}
}

// rankByPolicy orders the candidates of a permissive placement group by the number of instances of
// the group in their bucket: spread prefers fewer, compact prefers more. Every bucket keeps its own
// tier, so a later requirement falls back in policy order.
func rankByPolicy(policy string, candidates models.Candidates, count func(db.NodeInfo) int) (models.Candidates, error) {
	switch policy {
	case api.PlacementPolicySpread:
		return candidates.Rank(count), nil
	case api.PlacementPolicyCompact:
		return candidates.Rank(func(c db.NodeInfo) int { return -count(c) }), nil
	default:
		return models.Candidates{}, fmt.Errorf("Unsupported policy %q", policy)
	}
}

// compliantBuckets returns the buckets of keys that comply with a strict policy, using bucketToInst
// for the instances of the placement group in every bucket.
func compliantBuckets[K comparable](policy string, keys []K, bucketToInst map[K][]int64) ([]K, error) {
	switch policy {
	case api.PlacementPolicySpread:
		// Spread: place at most one instance per bucket.
		var compliant []K
		for _, k := range keys {
			_, hasInst := bucketToInst[k]
			if !hasInst {
				compliant = append(compliant, k)
			}
		}

		if len(compliant) == 0 {
			return nil, &NoCandidatesError{Reason: "Every candidate bucket already hosts an instance from this placement group"}
		}

		return compliant, nil

	case api.PlacementPolicyCompact:
		// Compact: place all instances in a bucket that has the most of them. Every candidate
		// bucket with the maximum count complies, so a tie never excludes an eligible bucket.
		if len(bucketToInst) == 0 {
			// No instances yet: the first instance determines the bucket.
			return keys, nil
		}

		maxInstances := 0
		for _, instances := range bucketToInst {
			maxInstances = max(maxInstances, len(instances))
		}

		var compliant []K
		for _, k := range keys {
			if len(bucketToInst[k]) == maxInstances {
				compliant = append(compliant, k)
			}
		}

		if len(compliant) == 0 {
			return nil, &NoCandidatesError{Reason: "No candidate bucket hosts the most instances of this placement group"}
		}

		return compliant, nil

	default:
		return nil, fmt.Errorf("Unsupported policy %q", policy)
	}
}

// candidateBuckets lists each bucket that appears among candidates, in first-seen order.
func candidateBuckets[K comparable](candidates []db.NodeInfo, bucketOf func(db.NodeInfo) K) []K {
	seen := make(map[K]struct{}, len(candidates))
	var buckets []K
	for _, c := range candidates {
		k := bucketOf(c)
		_, alreadySeen := seen[k]
		if !alreadySeen {
			seen[k] = struct{}{}
			buckets = append(buckets, k)
		}
	}

	return buckets
}

// groupInstancesByDomain sums each domain's instance IDs from memberToInst, using each member's
// domain assignment.
func groupInstancesByDomain(memberToInst map[int64][]int64, memberDomains models.MemberFailureDomains) map[string][]int64 {
	domainToInst := make(map[string][]int64, len(memberToInst))
	for memberID, instances := range memberToInst {
		domain, ok := memberDomains[memberID]
		if !ok {
			continue
		}

		domainToInst[domain] = append(domainToInst[domain], instances...)
	}

	return domainToInst
}
