package recordengine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/memlimit"
)

func TestMergeWriterUsesSparePoolCapacity(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	for _, tc := range []struct {
		name string
		used int64
		wait bool
		src  int
		want int64
	}{
		{name: "unused capacity", used: 128 * mib, src: 2, want: 64 * mib},
		{name: "full pool", used: 256 * mib, src: 2, want: 8 * mib},
		{name: "foreground merge", used: 128 * mib, wait: true, src: 2, want: 8 * mib},
		{name: "one input", used: 128 * mib, src: 1, want: 8 * mib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pool := memlimit.NewPool(256 * mib)
			release, ok := pool.TryAcquire(tc.used)
			require.True(t, ok)
			g := &mergeGrant{bytes: tc.used, release: release, wait: tc.wait, admit: func(_ context.Context, n int64, wait bool) (func(), bool, error) {
				require.False(t, wait, "the output allowance must not queue behind another writer")
				release, ok := pool.TryAcquire(n)
				return release, ok, nil
			}}
			e := New(Config{Schema: headTestSchema, MergeMemoryBytes: 128 * mib})
			room, err := e.topMergeWriter(t.Context(), g, 8*mib, tc.src)
			require.NoError(t, err)
			require.Equal(t, tc.want, room)
			require.Equal(t, tc.used+room-8*mib, pool.State().UsedBytes)
			g.done()
			require.Zero(t, pool.State().UsedBytes)
		})
	}
}
