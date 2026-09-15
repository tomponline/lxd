package iterutil

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFilter(t *testing.T) {
	even := func(n int) bool { return n%2 == 0 }

	got := slices.Collect(Filter(slices.Values([]int{1, 2, 3, 4, 5, 6}), even))
	assert.Equal(t, []int{2, 4, 6}, got)

	// Both nil and empty input produce an empty result.
	assert.Empty(t, slices.Collect(Filter(slices.Values[[]int](nil), even)))
	assert.Empty(t, slices.Collect(Filter(slices.Values([]int{}), even)))

	// A nil seq itself (not just a seq over a nil slice) yields nothing rather than panicking.
	assert.Empty(t, slices.Collect(Filter(nil, even)))

	// A nil keep keeps every element rather than panicking.
	assert.Equal(t, []int{1, 2, 3}, slices.Collect(Filter(slices.Values([]int{1, 2, 3}), nil)))

	// A nil seq and a nil keep together still yield nothing rather than panicking.
	assert.Empty(t, slices.Collect(Filter[int](nil, nil)))

	// Stops pulling from seq once yield returns false: the source sees 1 and 2, then the consumer
	// breaks on 2.
	var pulled []int
	source := func(yield func(int) bool) {
		for _, v := range []int{1, 2, 3, 4, 5} {
			pulled = append(pulled, v)
			if !yield(v) {
				return
			}
		}
	}

	for range Filter(source, even) {
		break
	}

	assert.Equal(t, []int{1, 2}, pulled)
}
