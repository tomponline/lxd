package models

import (
	"cmp"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/canonical/lxd/lxd/db"
)

func member(id int64) db.NodeInfo { return db.NodeInfo{ID: id} }

func ids(members []db.NodeInfo) []int64 {
	out := make([]int64, 0, len(members))
	for _, m := range members {
		out = append(out, m.ID)
	}

	return out
}

func TestCandidatesKeepDropsFromEveryTier(t *testing.T) {
	even := func(m db.NodeInfo) bool { return m.ID%2 == 0 }
	c := NewCandidates([]db.NodeInfo{member(1), member(2), member(3), member(4)}).Prefer(even)

	odd := func(m db.NodeInfo) bool { return m.ID%2 == 1 }
	kept := c.Keep(odd)
	require.Equal(t, []int64{1, 3}, ids(kept.All()))
	require.Equal(t, []int64{1, 3}, ids(kept.Preferred()), "an emptied preferred tier is dropped, promoting the next one")

	require.Zero(t, c.Keep(func(db.NodeInfo) bool { return false }).Len())
}

func TestCandidatesPreferDemotesWithoutDropping(t *testing.T) {
	c := NewCandidates([]db.NodeInfo{member(1), member(2), member(3)})

	preferred := c.Prefer(func(m db.NodeInfo) bool { return m.ID == 2 })
	require.Equal(t, []int64{2}, ids(preferred.Preferred()))
	require.Equal(t, []int64{2, 1, 3}, ids(preferred.All()), "demoted members keep their relative order")
	require.Equal(t, 3, preferred.Len())

	// A preference nobody meets changes nothing.
	require.Equal(t, []int64{1, 2, 3}, ids(c.Prefer(func(db.NodeInfo) bool { return false }).All()))
	require.Equal(t, []int64{1, 2, 3}, ids(c.Prefer(func(db.NodeInfo) bool { return false }).Preferred()))
}

func TestCandidatesEarlierPreferenceTakesPrecedence(t *testing.T) {
	c := NewCandidates([]db.NodeInfo{member(1), member(2), member(3), member(4)}).
		Prefer(func(m db.NodeInfo) bool { return m.ID <= 2 }).  // {1,2} over {3,4}
		Prefer(func(m db.NodeInfo) bool { return m.ID%2 == 0 }) // even over odd, within each

	require.Equal(t, []int64{2, 1, 4, 3}, ids(c.All()))
	require.Equal(t, []int64{2}, ids(c.Preferred()))
}

func TestCandidatesRankOrdersTiersByRank(t *testing.T) {
	// Ranks 1, 2, 0, 1 give the tiers [3] [1, 4] [2].
	c := NewCandidates([]db.NodeInfo{member(1), member(2), member(3), member(4)}).
		Rank(func(m db.NodeInfo) int { return int(m.ID % 3) })

	require.Equal(t, []int64{3, 1, 4, 2}, ids(c.All()))
	require.Equal(t, []int64{3}, ids(c.Preferred()))
	require.Equal(t, 4, c.Len())

	// Rank never moves a member across the tiers that an earlier preference made: a sort of the
	// whole list by rank would put member 1 first.
	ranked := NewCandidates([]db.NodeInfo{member(1), member(2)}).
		Prefer(func(m db.NodeInfo) bool { return m.ID == 2 }).
		Rank(func(m db.NodeInfo) int { return int(m.ID) })
	require.Equal(t, []int64{2, 1}, ids(ranked.All()))
}

func TestCandidatesSortStaysWithinTiers(t *testing.T) {
	byID := func(a, b db.NodeInfo) int { return cmp.Compare(a.ID, b.ID) }
	c := NewCandidates([]db.NodeInfo{member(4), member(3), member(2), member(1)}).
		Prefer(func(m db.NodeInfo) bool { return m.ID >= 3 }).
		Sort(byID)

	require.Equal(t, []int64{3, 4, 1, 2}, ids(c.All()))
}

func TestCandidatesFirstAndEmpty(t *testing.T) {
	_, ok := NewCandidates(nil).First()
	require.False(t, ok)
	require.Nil(t, NewCandidates(nil).Preferred())
	require.Empty(t, NewCandidates(nil).All())

	first, ok := NewCandidates([]db.NodeInfo{member(7), member(8)}).First()
	require.True(t, ok)
	require.Equal(t, int64(7), first.ID)
}
