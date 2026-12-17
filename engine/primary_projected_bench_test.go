package engine

import (
	"bytes"
	"fmt"
	"testing"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal/metric"
	"github.com/oteldb/storage/wal"
)

func BenchmarkPrimaryLocalProjection(b *testing.B) {
	const rows = 1024
	var payload bytes.Buffer
	writer := wal.NewWriter(&payload)
	identities := make([]metric.Identity, rows)
	source := metric.NewSource(metric.NewMaterializer(func(_, point int) metric.Identity {
		return identities[point]
	}), 0)
	points := make([]PrimaryMetricPoint, rows)
	for i := range points {
		identities[i] = metric.Identity{Name: []byte(fmt.Sprintf("series_%d", i))}
		s := source.Series(i)
		points[i] = PrimaryMetricPoint{ID: s.Hash(), Source: source, Point: i, Timestamp: 100, Value: 1, Weight: 1}
		if err := seriesRun(s, []int64{100}, []float64{1})(writer); err != nil {
			b.Fatal(err)
		}
	}
	for _, name := range []string{"framed", "projected"} {
		b.Run(name, func(b *testing.B) {
			be, err := backendfile.New(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			e := New(Config{Backend: be, Prefix: "local-projection", SeparateSeries: true,
				DiskSeries: true, MetricSeriesChunks: true})
			b.Cleanup(func() {
				if err := e.CloseWAL(); err != nil {
					b.Error(err)
				}
			})
			if err := e.LoadParts(b.Context()); err != nil {
				b.Fatal(err)
			}
			appendBatch := func() (AppendResult, error) {
				if name == "framed" {
					return e.ApplyPrimaryLocal(b.Context(), payload.Bytes(), AppendLimits{})
				}
				_, got, _, err := e.ApplyPrimaryProjected(b.Context(), points, AppendLimits{}, false)
				return got, err
			}
			if _, err := appendBatch(); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(rows * SampleBytes)
			b.ReportAllocs()
			const keep = 16
			var appended int
			for b.Loop() {
				result, err := appendBatch()
				if err != nil || result.Accepted != rows {
					b.Fatalf("accepted %d of %d: %v", result.Accepted, rows, err)
				}
				appended++
				if appended == keep {
					b.StopTimer()
					for _, buf := range e.head.sampleEntries() {
						buf.ts, buf.values = buf.ts[:1], buf.values[:1]
					}
					e.head.bytes = rows * SampleBytes
					appended = 0
					b.StartTimer()
				}
			}
			b.ReportMetric(float64(rows*b.N)/b.Elapsed().Seconds(), "samples/s")
		})
	}
}
