package engine

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal/metric"
	"github.com/oteldb/storage/wal"
)

func TestProjectedPrimaryMatchesFramedAdmission(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	newEngine := func() *Engine {
		be, err := backendfile.New(t.TempDir())
		require.NoError(t, err)
		e := New(Config{Backend: be, Prefix: "projected-primary", SeparateSeries: true,
			DiskSeries: true, MetricSeriesChunks: true, OOOWindow: 10})
		require.NoError(t, e.LoadParts(ctx))
		t.Cleanup(func() { require.NoError(t, e.Close(context.WithoutCancel(ctx))) })
		return e
	}
	framed, projected := newEngine(), newEngine()
	identity := metric.Identity{Name: []byte("requests"), Kind: metric.KindSum, Monotonic: true}
	source := metric.NewSource(metric.NewMaterializer(func(int, int) metric.Identity { return identity }), 0)
	s := source.Series(0)
	id := s.Hash()

	for _, samples := range [][]int64{{100, 120, 105}, {130, 140}} {
		var data bytes.Buffer
		writer := wal.NewWriter(&data)
		require.NoError(t, writer.WriteSeries(id, s))
		points := make([]PrimaryMetricPoint, 0, len(samples))
		for _, ts := range samples {
			v := float64(ts)
			require.NoError(t, writer.WriteSamplesSF(id, []int64{ts}, []float64{v}, []float64{2}))
			points = append(points, PrimaryMetricPoint{
				ID: id, Source: source, Timestamp: ts, Value: v, Weight: 2,
			})
		}
		wantWire, want, err := framed.ApplyPrimary(data.Bytes(), AppendLimits{})
		require.NoError(t, err)
		gotWire, got, _, err := projected.ApplyPrimaryProjected(ctx, points, AppendLimits{}, true)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, wantWire, gotWire)
	}
	require.Equal(t, framed.HeadSampleCount(), projected.HeadSampleCount())
	require.Equal(t, 4, projected.HeadSampleCount())
}
