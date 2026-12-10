package mergeplan

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/diskguard"
)

type batchSpace struct {
	backend.Backend

	bytes, inodes int64
}

func (s batchSpace) FreeSpace(context.Context) (int64, error)  { return s.bytes, nil }
func (s batchSpace) FreeInodes(context.Context) (int64, error) { return s.inodes, nil }

func TestBatchClaimsInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		parts []int
	}{
		{name: "publication order", parts: []int{1, 2, 3, 4, 5, 6}},
		{name: "reverse order", parts: []int{6, 5, 4, 3, 2, 1}},
		{name: "interleaved jobs", parts: []int{4, 1, 6, 2, 5, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			inventory := slices.Clone(tc.parts)
			first := diskguard.Reserve{Bytes: 10, Inodes: 2}
			second := diskguard.Reserve{Bytes: 20, Inodes: 3}
			batch := NewBatch(inventory, []int{1, 3}, first)
			guard := diskguard.New(diskguard.Reserve{Bytes: 1, Inodes: 1})
			disk := batchSpace{Backend: backend.Memory(), bytes: 30, inodes: 6}
			unclaimed := slices.DeleteFunc(slices.Clone(inventory), func(p int) bool { return p == 1 || p == 3 })
			require.Equal(t, unclaimed, batch.Remaining())
			require.ErrorIs(t, batch.Claim(t.Context(), disk, guard, []int{2, 5}, second), backend.ErrNoSpace)
			require.Equal(t, unclaimed, batch.Remaining())
			require.Equal(t, first, batch.size)

			disk.bytes, disk.inodes = 31, 5
			require.ErrorIs(t, batch.Claim(t.Context(), disk, guard, []int{2, 5}, second), backend.ErrNoSpace)
			require.Equal(t, unclaimed, batch.Remaining())
			require.Equal(t, first, batch.size)

			disk.inodes = 6
			require.NoError(t, batch.Claim(t.Context(), disk, guard, []int{2, 5}, second))
			want := slices.DeleteFunc(unclaimed, func(p int) bool { return p == 2 || p == 5 })
			require.Equal(t, want, batch.Remaining())
			require.Equal(t, diskguard.Reserve{Bytes: 30, Inodes: 5}, batch.size)
			require.Equal(t, tc.parts, inventory, "planning must preserve the pinned snapshot")
		})
	}
}

func TestRunPublishesInPlanOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		secondBuilt := make(chan struct{})
		var published []int
		Run([]int{1, 2}, func(job *int) {
			if *job == 1 {
				<-secondBuilt
			} else {
				close(secondBuilt)
			}
		}, func(job *int) {
			published = append(published, *job)
		})
		require.Equal(t, []int{1, 2}, published)
	})
}

func TestCursorResumesAndParks(t *testing.T) {
	t.Parallel()
	var cursor Cursor
	var visited [][2]int
	for i := range 4 {
		remaining := 1
		want := Paused
		if i >= 2 {
			want = Selected
		}
		require.Equal(t, want, cursor.Scan(3, 2, 3, &remaining, func(lo, hi int) bool {
			visited = append(visited, [2]int{lo, hi})
			return lo == 0 && hi == 2
		}))
	}
	require.Equal(t, [][2]int{{0, 3}, {1, 3}, {0, 2}, {0, 2}}, visited)
	remaining := 1
	require.Equal(t, Exhausted, cursor.Scan(3, 2, 3, &remaining, func(int, int) bool { return false }))
	remaining = 1
	require.Equal(t, Exhausted, cursor.Scan(3, 2, 3, &remaining, func(int, int) bool {
		t.Fatal("exhausted cursor repeated a run")
		return false
	}))
}
