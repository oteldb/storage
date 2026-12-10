package mergeplan

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/diskguard"
)

func TestBatchClaimsInputs(t *testing.T) {
	t.Parallel()
	batch := NewBatch([]int{1, 2, 3, 4, 5}, []int{1, 3}, diskguard.Reserve{Bytes: 10, Inodes: 2})
	require.Equal(t, []int{2, 4, 5}, batch.Remaining())
	require.NoError(t, batch.Claim(t.Context(), nil, &diskguard.Guard{}, []int{2, 5}, diskguard.Reserve{Bytes: 20, Inodes: 2}))
	require.Equal(t, []int{4}, batch.Remaining())
	require.Equal(t, diskguard.Reserve{Bytes: 30, Inodes: 4}, batch.size)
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
