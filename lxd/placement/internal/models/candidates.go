package models

import (
	"slices"

	"github.com/canonical/lxd/lxd/db"
)

// Candidates holds the cluster members a placement decision is choosing between, in tiers from
// most to least preferred. A requirement (Keep) drops members from every tier, while a preference
// (Prefer) only demotes the members missing it below those meeting it, so a later stage can still
// fall back to them after rejecting every preferred member.
type Candidates struct {
	tiers [][]db.NodeInfo
}

// NewCandidates returns members as a single, equally preferred tier.
func NewCandidates(members []db.NodeInfo) Candidates {
	return Candidates{}.withTier(slices.Clone(members))
}

// withTier returns a copy of c with tier appended as the least preferred one, unless it's empty.
func (c Candidates) withTier(tier []db.NodeInfo) Candidates {
	return Candidates{tiers: appendTier(slices.Clone(c.tiers), tier)}
}

// appendTier appends tier to tiers as the least preferred one, unless it's empty.
func appendTier(tiers [][]db.NodeInfo, tier []db.NodeInfo) [][]db.NodeInfo {
	if len(tier) == 0 {
		return tiers
	}

	return append(tiers, tier)
}

// Keep drops every member for which keep returns false, from every tier.
func (c Candidates) Keep(keep func(db.NodeInfo) bool) Candidates {
	var out Candidates
	for _, tier := range c.tiers {
		out.tiers = appendTier(out.tiers, slices.DeleteFunc(slices.Clone(tier), func(m db.NodeInfo) bool { return !keep(m) }))
	}

	return out
}

// Prefer demotes, within every tier, the members for which preferred returns false below those
// for which it returns true. An earlier Prefer keeps precedence over a later one.
func (c Candidates) Prefer(preferred func(db.NodeInfo) bool) Candidates {
	var out Candidates
	for _, tier := range c.tiers {
		var preferredMembers, others []db.NodeInfo
		for _, m := range tier {
			if preferred(m) {
				preferredMembers = append(preferredMembers, m)
			} else {
				others = append(others, m)
			}
		}

		out.tiers = appendTier(appendTier(out.tiers, preferredMembers), others)
	}

	return out
}

// Rank splits every tier into one tier per distinct rank, from the lowest rank to the highest.
// Members with the same rank keep their relative order.
func (c Candidates) Rank(rank func(db.NodeInfo) int) Candidates {
	var out Candidates
	for _, tier := range c.tiers {
		byRank := make(map[int][]db.NodeInfo)
		var ranks []int
		for _, m := range tier {
			r := rank(m)
			_, seen := byRank[r]
			if !seen {
				ranks = append(ranks, r)
			}

			byRank[r] = append(byRank[r], m)
		}

		slices.Sort(ranks)
		for _, r := range ranks {
			out.tiers = appendTier(out.tiers, byRank[r])
		}
	}

	return out
}

// Sort stably orders the members within every tier by cmp, without moving any across tiers.
func (c Candidates) Sort(cmp func(a, b db.NodeInfo) int) Candidates {
	var out Candidates
	for _, tier := range c.tiers {
		sorted := slices.Clone(tier)
		slices.SortStableFunc(sorted, cmp)
		out.tiers = appendTier(out.tiers, sorted)
	}

	return out
}

// First returns the most preferred member, and whether there is one at all.
func (c Candidates) First() (db.NodeInfo, bool) {
	if len(c.tiers) == 0 {
		return db.NodeInfo{}, false
	}

	return c.tiers[0][0], true
}

// Preferred returns the members of the most preferred tier.
func (c Candidates) Preferred() []db.NodeInfo {
	if len(c.tiers) == 0 {
		return nil
	}

	return slices.Clone(c.tiers[0])
}

// All returns every member, most preferred first.
func (c Candidates) All() []db.NodeInfo {
	return slices.Concat(c.tiers...)
}

// Len returns the number of members across every tier.
func (c Candidates) Len() int {
	n := 0
	for _, tier := range c.tiers {
		n += len(tier)
	}

	return n
}
