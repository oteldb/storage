//go:build oteldb_metric_series_ids_64

package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func prepareReplicaTrimRepeat(tb testing.TB, n int) (*replicaColumnarFixture, []byte, context.Context) {
	tb.Helper()
	f := newReplicaColumnarFixtureWithCache(tb, true, 0)
	old, oldCtx := f.write(tb, n, []int64{100, 103}, []float64{1, 4}, nil)
	require.NoError(tb, f.owner.Flush(tb.Context()))
	late, lateCtx := f.write(tb, n, []int64{101, 102}, []float64{2, 3}, nil)
	require.NoError(tb, f.replica.ApplyReplicatedContext(lateCtx, late))
	require.NoError(tb, f.replica.RefreshReplica(tb.Context()))
	require.Len(tb, f.replica.head.replicaTrim.parts, 1)
	return f, old, oldCtx
}

func TestReplicaTrimStampSkipsOnlyUnchangedSamples(t *testing.T) {
	t.Parallel()
	f, old, oldCtx := prepareReplicaTrimRepeat(t, 12)
	replica := f.replica
	ctx := t.Context()
	require.Equal(t, 24, replica.HeadSampleCount())

	f.files.Reset()
	require.NoError(t, replica.RefreshReplica(ctx))
	// Catalog refresh can itself read storage. An unchanged trim can avoid all data reads.
	f.files.Reset()
	replica.mu.Lock()
	_, err := replica.trimDiskReplicaLocked(ctx)
	replica.mu.Unlock()
	require.NoError(t, err)
	require.Zero(t, f.files.Bytes(), "an identical trim should not read samples")

	require.NoError(t, replica.ApplyReplicatedContext(oldCtx, old))
	require.Equal(t, 48, replica.HeadSampleCount())
	f.files.Reset()
	require.NoError(t, replica.RefreshReplica(ctx))
	require.Equal(t, 24, replica.HeadSampleCount(), "a late copy must invalidate the unchanged stamp")
	require.Positive(t, f.files.Bytes())
}

func TestReplicaTrimStampRejectsPartReplacement(t *testing.T) {
	t.Parallel()
	first, replacement := &part{prefix: "same"}, &part{prefix: "same"}
	var stamp replicaTrimStamp
	stamp.remember("version", 7, []*part{first})
	require.True(t, stamp.matches("version", 7, []*part{first}))
	require.False(t, stamp.matches("version", 7, []*part{replacement}))
	require.False(t, stamp.matches("version", 8, []*part{first}))
}

func BenchmarkReplicaTrimUnchangedRefresh(b *testing.B) {
	for _, path := range []string{"trim", "refresh"} {
		for _, mode := range []struct {
			name string
			skip bool
		}{{"full", false}, {"skip", true}} {
			b.Run(path+"/"+mode.name, func(b *testing.B) {
				benchmarkReplicaTrimRepeat(b, path, mode.skip)
			})
		}
	}
}

func benchmarkReplicaTrimRepeat(b *testing.B, path string, skip bool) {
	b.Helper()
	f, _, _ := prepareReplicaTrimRepeat(b, 8192)
	e, ctx := f.replica, b.Context()
	f.files.Reset()
	b.ReportAllocs()
	for b.Loop() {
		e.mu.Lock()
		if !skip {
			e.head.replicaTrim.dirty = true
		}
		if path == "refresh" {
			e.mu.Unlock()
			if err := e.RefreshReplica(ctx); err != nil {
				b.Fatal(err)
			}
		} else {
			_, err := e.trimDiskReplicaLocked(ctx)
			e.mu.Unlock()
			if err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportMetric(float64(f.files.Bytes())/float64(b.N), "backend-B/op")
	require.Equal(b, 16384, e.HeadSampleCount())
}
