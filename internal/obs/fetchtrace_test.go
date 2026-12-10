package obs_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/oteldb/storage/internal/obs"
)

func TestFetchTraceKeepsMeasuredZeroDurations(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	ctx, span := provider.Tracer("test").Start(t.Context(), "fetch")
	_, timing := obs.WithFetchTrace(ctx, span)
	timing.Add(obs.FetchPartSelection, 0)
	timing.Add(obs.FetchScan, 0)
	timing.Add(obs.FetchScan, 2*time.Nanosecond)
	timing.Add(obs.FetchScan, 3*time.Nanosecond)
	timing.SetAttributes(span)
	span.End()

	ended := spans.Ended()
	require.Len(t, ended, 1)
	attrs := attribute.NewSet(ended[0].Attributes()...)
	selection, ok := attrs.Value("storage.fetch.part_selection_ns")
	require.True(t, ok)
	require.Zero(t, selection.AsInt64())
	scan, ok := attrs.Value("storage.fetch.scan_ns")
	require.True(t, ok)
	require.EqualValues(t, 5, scan.AsInt64())
	require.False(t, attrs.HasValue("storage.fetch.prefetch_ns"))
}
