package engine

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/signal"
)

func BenchmarkAssignedMetricIndexLookup(b *testing.B) {
	const n = 64 << 10
	const rowsPerSeries = 3
	for _, mode := range []struct {
		name     string
		assigned bool
	}{{"wide", false}, {"assigned", true}} {
		b.Run(mode.name, func(b *testing.B) {
			ctx := b.Context()
			be, err := backendfile.New(b.TempDir())
			require.NoError(b, err)
			const prefix = "metrics/part"
			id := func(i int) signal.SeriesID {
				if mode.assigned {
					return signal.SeriesID{Lo: uint64(i + 1)}
				}
				return signal.SeriesID{Hi: 1, Lo: uint64(i + 1)}
			}
			if mode.assigned {
				runs := make([]assignedMetricRun, n)
				for i := range runs {
					runs[i] = assignedMetricRun{id: signal.MetricSeriesID(id(i).Lo), rows: rowsPerSeries}
				}
				_, err := writeAssignedSidx(ctx, be, prefix, runs)
				require.NoError(b, err)
			} else {
				runs := make([]chunk.U128Run, n)
				for i := range runs {
					runs[i] = chunk.U128Run{Value: idToU128(id(i)), Count: rowsPerSeries}
				}
				require.NoError(b, be.Write(ctx, sidxKey(prefix), encodeSeriesIndexRuns(runs)))
			}
			idx, err := loadPagedIndex(ctx, be, prefix, n*rowsPerSeries)
			require.NoError(b, err)
			require.NotEmpty(b, idx.fences)
			bytes, err := backend.SizeOf(ctx, be, sidxKey(prefix))
			require.NoError(b, err)
			i := 0
			var cursor sidxPositionCursor
			b.ReportAllocs()
			for b.Loop() {
				_, rr, found, err := idx.lookupPositionCursor(ctx, id(i), indexPageEntries, &cursor)
				if err != nil || !found || rr.start != i*rowsPerSeries {
					b.Fatalf("lookup %d: range=%+v found=%v err=%v", i, rr, found, err)
				}
				i = (i + 8191) % n
			}
			b.ReportMetric(float64(bytes)/n, "sidx-B/series")
		})
	}
}
