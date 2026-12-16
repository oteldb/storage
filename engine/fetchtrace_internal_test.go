package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestFetchTracePhases(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	observation, err := obs.New(obs.Config{TracerProvider: provider})
	require.NoError(t, err)
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := newCanonicalTestEngine(Config{
		Backend: files, Prefix: "fetch-trace", Obs: observation, DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, DecodeCacheBytes: 8 << 20,
		DecodeBudget: NewDecodeBudget(8 << 20),
	})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })

	s := signal.Series{}
	ids := make([]signal.SeriesID, 256)
	ts := make([]int64, len(ids))
	values := make([]float64, len(ids))
	for i := range ids {
		ids[i], ts[i], values[i] = s.Hash(), int64(i+1), float64(i*i)
	}
	for lo := 0; lo < len(ids); lo += 128 {
		hi := lo + 128
		_, err := e.AppendBatch(ids[lo:hi], ts[lo:hi], values[lo:hi], nil,
			func(int) signal.Series { return s }, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}
	require.Len(t, e.parts, 2)

	for _, cold := range []bool{true, false} {
		it, err := e.Fetch(ctx, fetch.Request{Start: 1, End: ts[len(ts)-1]})
		require.NoError(t, err)
		batch, err := it.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, values, batch.Values)
		batch.Release()
		require.NoError(t, it.Close())

		ended := spans.Ended()
		span := ended[len(ended)-1]
		require.Equal(t, "engine.fetch", span.Name())
		attrs := attribute.NewSet(span.Attributes()...)
		for _, key := range []attribute.Key{
			"storage.fetch.plan_ns", "storage.fetch.disk_index_ns", "storage.fetch.decode_setup_ns",
			"storage.fetch.prefetch_ns", "storage.fetch.scan_ns", "storage.fetch.sample_merge_ns",
		} {
			value, ok := attrs.Value(key)
			require.True(t, ok, "missing %s", key)
			require.GreaterOrEqual(t, value.AsInt64(), int64(0), key)
		}
		reads, ok := attrs.Value("storage.fetch.frame_reads")
		require.True(t, ok)
		require.Equal(t, cold, reads.AsInt64() > 0)
		require.Empty(t, span.Events())
	}
}
