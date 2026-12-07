package mergeplan

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlannerPromotions(t *testing.T) {
	t.Parallel()

	var planner Planner
	for range fineBurst {
		require.Empty(t, slices.Collect(planner.Promotions(3, false)))
		require.Equal(t, []int{1, 2}, slices.Collect(planner.Promotions(3, true)))
		planner.Published(0)
	}
	// Inspecting and passing up the promotion keeps it due even as fine work publishes.
	for range 2 {
		for tier := range planner.Promotions(3, false) {
			require.Equal(t, 1, tier)
			break
		}
		planner.Published(0)
	}
	require.Equal(t, []int{1, 2}, slices.Collect(planner.Promotions(3, false)))

	planner.Published(1)
	require.Empty(t, slices.Collect(planner.Promotions(3, false)))
	for range fineBurst {
		planner.Published(0)
	}
	require.Equal(t, []int{2, 1}, slices.Collect(planner.Promotions(3, false)))
	planner.Published(2)
	require.Equal(t, []int{1, 2}, slices.Collect(planner.Promotions(3, true)))
	require.Empty(t, slices.Collect(planner.Promotions(1, true)))
}
