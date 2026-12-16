//go:build oteldb_metric_series_ids_64

package storage

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
)

// BenchmarkAssignedNativeSeries measures shared-attribute series as produced by remote write.
func BenchmarkAssignedNativeSeries(b *testing.B) {
	const rows = 4095
	for _, points := range []int{1, 15} {
		b.Run("points-per-series="+strconv.Itoa(points), func(b *testing.B) {
			var input metric.Metrics
			scope := input.AddResource().AddScope()
			for i := range rows / points {
				attrs := signal.NewAttributes(
					signal.KeyValue{Key: []byte("instance"), Value: signal.StringValue([]byte("host-" + strconv.Itoa(i)))},
					signal.KeyValue{Key: []byte("job"), Value: signal.StringValue([]byte("node-exporter"))},
					signal.KeyValue{Key: []byte("mode"), Value: signal.StringValue([]byte("idle"))},
				)
				m := scope.AddMetric()
				m.Name = []byte("node_cpu_seconds_total")
				m.Kind = metric.KindGauge
				for point := range points {
					p := m.AddPoint()
					p.Attributes = attrs
					p.Ts = int64(point + 1)
					p.Value = float64(point)
				}
			}

			be, err := file.New(b.TempDir())
			require.NoError(b, err)
			store, err := Open(b.Context(), Options{Backend: be, WALSync: WALNone,
				FlushInterval: -1, FlushThresholdBytes: -1, MetricResidentHeadBytes: 2 << 30})
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, store.Close(context.Background())) })
			require.True(b, store.Uses64BitMetricSeriesIDs())
			accepted, err := store.WriteMetrics(b.Context(), input)
			require.NoError(b, err)
			require.EqualValues(b, rows, accepted.Accepted)
			b.ReportAllocs()
			b.SetBytes(rows * 16)
			for b.Loop() {
				accepted, err := store.WriteMetrics(b.Context(), input)
				if err != nil || accepted.Accepted != rows {
					b.Fatalf("accepted %d of %d: %v", accepted.Accepted, rows, err)
				}
			}
			samples := float64(b.N) * rows
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/samples, "ns/sample")
		})
	}
}
