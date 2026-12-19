//go:build oteldb_metric_series_ids_64

package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
)

func TestAssignedBindingSurvivesRotationAndUnrelatedRoot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	reads := &cpuFixtureFile{File: files}
	e := New(Config{
		Backend: reads, Prefix: "assigned-binding", DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, OOOWindow: 10,
	})
	require.NoError(t, e.LoadParts(ctx))
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })

	s := stagedTestSeries("returning")
	raw := s.AppendHashInput(nil)
	fingerprint := signal.MetricFingerprint(raw)
	ok, err := e.Append(s, 100, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.Flush(ctx))
	lineage := e.seriesTable.membershipLineage()
	// A dictionary-verified return populates the cache.
	ok, err = e.Append(s, 200, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, fingerprint, e.assignedBindings.lookup(lineage, fingerprint, raw))
	ok, err = e.Append(stagedTestSeries("another root"), 200, 1)
	require.NoError(t, err)
	require.True(t, ok)
	first := e.seriesTable
	require.NoError(t, e.Flush(ctx))
	require.NotSame(t, first, e.seriesTable)
	require.Equal(t, lineage, e.seriesTable.membershipLineage())

	reads.Reset()
	_, before, _ := e.AssignedBindingCacheStats()
	ok, err = e.Append(s, 189, 1)
	require.NoError(t, err)
	require.False(t, ok, "the current watermark still governs a verified descriptor")
	_, after, _ := e.AssignedBindingCacheStats()
	require.Equal(t, before.Hits+1, after.Hits)
	require.Zero(t, reads.Bytes(), "an exact binding and watermark hit require no dictionary I/O")
}

func BenchmarkAssignedHistoricalBinding(b *testing.B) {
	fixture := makeAssignedBenchSeries(b, false)
	files, err := backendfile.New(b.TempDir())
	require.NoError(b, err)
	e := New(Config{
		Backend: backend.Cached(files, 64<<20), Prefix: "assigned-binding-bench",
		DiskSeries: true, SeparateSeries: true, MetricSeriesChunks: true,
	})
	require.NoError(b, e.LoadParts(b.Context()))
	b.Cleanup(func() { require.NoError(b, e.CloseWAL()) })
	for i := range fixture {
		ok, err := e.Append(fixture[i].series, 100, 1)
		require.NoError(b, err)
		require.True(b, ok)
	}
	require.NoError(b, e.Flush(b.Context()))

	for _, variant := range []struct {
		name  string
		limit int64
	}{
		{"page-cache", 0},
		{"verified-binding", 32 << 20},
	} {
		b.Run(variant.name, func(b *testing.B) {
			e.assignedBindings = newAssignedBindingCache(variant.limit)
			for i := range fixture {
				item := &fixture[i]
				id, _, _, err := e.lookupAssigned(b.Context(), signal.MetricSeriesID(item.id.Lo), item.raw, false)
				require.NoError(b, err)
				require.Equal(b, item.id.Lo, uint64(id))
			}
			_, start, _ := e.AssignedBindingCacheStats()
			b.ReportAllocs()
			at := 0
			for b.Loop() {
				item := &fixture[at]
				id, _, _, err := e.lookupAssigned(b.Context(), signal.MetricSeriesID(item.id.Lo), item.raw, false)
				if err != nil || uint64(id) != item.id.Lo {
					b.Fatalf("lookup for series %d returned ID %d: %v", at, id, err)
				}
				at = (at + assignedBenchStride) % len(fixture)
			}
			_, final, _ := e.AssignedBindingCacheStats()
			b.ReportMetric(100*float64(final.Hits-start.Hits)/float64(b.N), "binding-hit-%")
			b.ReportMetric(float64(final.Bytes), "binding-B")
		})
	}
}
