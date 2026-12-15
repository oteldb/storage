package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
)

func BenchmarkMetricReferenceIndexLookup(b *testing.B) {
	const n = 4096
	for _, mode := range []struct {
		name    string
		compact bool
	}{
		{name: "canonical"},
		{name: "reference", compact: true},
	} {
		b.Run(mode.name, func(b *testing.B) {
			ctx := b.Context()
			be, err := backendfile.New(b.TempDir())
			require.NoError(b, err)
			e := separateCatalogEngine(be)
			e.cfg.MetricSeriesReferences = mode.compact
			ids := make([]signal.SeriesID, n)
			for phase := range 2 {
				for i := range n {
					s := benchSeries(i)
					ids[i] = s.Hash()
					ok, err := e.Append(s, int64(phase+1), float64(i))
					require.NoError(b, err)
					require.True(b, ok)
				}
				require.NoError(b, e.Flush(ctx))
			}
			b.Cleanup(func() { require.NoError(b, e.Close(ctx)) })
			pt := e.parts[len(e.parts)-1]
			require.Equal(b, mode.compact, pt.reader.Manifest().RequiresMetricReferences())
			idx := pt.index
			require.NotEmpty(b, idx.paged.fences)
			sidxBytes, err := backend.SizeOf(ctx, be, sidxKey(pt.prefix))
			require.NoError(b, err)
			var cursor sidxPositionCursor
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				_, found, err := cursor.position(ctx, idx, ids[i])
				if err != nil || !found {
					b.Fatalf("series %d: found=%v err=%v", i, found, err)
				}
				i = (i + 1) % n
			}
			b.ReportMetric(float64(sidxBytes)/n, "sidx-B/series")
		})
	}
}
