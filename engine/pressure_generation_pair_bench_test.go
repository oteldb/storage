package engine

import (
	"os"
	"testing"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
)

func BenchmarkFrozenGenerationPair(b *testing.B) {
	const seriesCount = 8192
	series := make([]signal.Series, seriesCount)
	ids := make([]signal.SeriesID, seriesCount)
	values, timestamps := make([]float64, seriesCount), make([]int64, seriesCount)
	for i := range series {
		series[i] = benchSeries(i)
		ids[i], values[i] = series[i].Hash(), float64(i)
	}
	for _, paired := range []bool{false, true} {
		name := "independent"
		if paired {
			name = "paired"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(2 * seriesCount * 32)
			var parts, indexBytes int64
			for b.Loop() {
				b.StopTimer()
				dir := b.TempDir()
				be, err := file.New(dir)
				if err != nil {
					b.Fatal(err)
				}
				e := New(Config{Backend: be, Prefix: "pair", DiskSeries: true,
					SeparateSeries: true, MetricSeriesChunks: true, AsyncPressureFlush: true,
					PressureGenerations: 2, ResidentHeadBytes: 64 << 20,
				})
				for _, ts := range []int64{100, 200} {
					for i := range timestamps {
						timestamps[i] = ts
					}
					if res, err := e.AppendBatch(ids, timestamps, values, nil, func(i int) signal.Series {
						return series[i]
					}, AppendLimits{}); err != nil || res.Accepted != seriesCount {
						b.Fatalf("append %d rows: accepted %d: %v", seriesCount, res.Accepted, err)
					}
					e.mu.Lock()
					err = e.freezePressureGenerationLocked(b.Context())
					e.mu.Unlock()
					if err != nil {
						b.Fatal(err)
					}
				}
				e.pressureGenerations[0].triedPair = !paired
				b.StartTimer()
				err = e.Flush(b.Context())
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				parts += int64(e.PartCount())
				for _, p := range e.parts {
					n, err := backend.SizeOf(b.Context(), be, sidxKey(p.prefix))
					if err != nil {
						b.Fatal(err)
					}
					indexBytes += n
				}
				if err := e.Close(b.Context()); err != nil {
					b.Fatal(err)
				}
				if err := os.RemoveAll(dir); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(parts)/float64(b.N), "parts/op")
			b.ReportMetric(float64(indexBytes)/float64(b.N*2*seriesCount), "SIDX-B/sample")
		})
	}
}
