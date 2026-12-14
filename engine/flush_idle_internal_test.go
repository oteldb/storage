package engine

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/query/fetch"
)

func TestFlushIfIdleOwnership(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"exclusive", "flush-owned", "catalog-owned"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{Backend: backend.Memory(), Prefix: "idle"}
			if name != "exclusive" {
				cfg.FlushAdmission = func(context.Context, int64) (func(), error) { return func() {}, nil }
			}
			e := New(cfg)
			_, err := e.Append(apiSeries(), 1, 1)
			require.NoError(t, err)
			var release func()
			if name == "catalog-owned" {
				e.flushMu.Lock()
				release = e.flushMu.Unlock
			} else {
				release = e.lockFlush()
			}
			require.NoError(t, e.FlushIfIdle(t.Context()))
			assert.Zero(t, e.PartCount())
			assert.EqualValues(t, 1, e.Stats().HeadSamples)
			release()
			require.NoError(t, e.FlushIfIdle(t.Context()), "a skipped catalog lock must release flush ownership")
			assert.Equal(t, 1, e.PartCount())
			assert.Zero(t, e.Stats().HeadSamples)
		})
	}
}

func TestFlushIfIdleCancellation(t *testing.T) {
	t.Parallel()
	e := New(Config{Backend: backend.Memory(), Prefix: "canceled"})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, e.FlushIfIdle(ctx))
	_, err := e.Append(apiSeries(), 1, 1)
	require.NoError(t, err)
	require.ErrorIs(t, e.FlushIfIdle(ctx), context.Canceled)
	assert.Zero(t, e.PartCount())
	assert.EqualValues(t, 1, e.Stats().HeadSamples)
}

func TestFlushPeriodicLetsYoungHeadAccumulate(t *testing.T) {
	t.Parallel()
	for _, skipBusy := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			e := New(Config{Backend: backend.Memory(), Prefix: "age"})
			_, err := e.Append(apiSeries(), 1, 1)
			require.NoError(t, err)
			require.NoError(t, e.Flush(ctx))
			_, err = e.Append(apiSeries(), 2, 2)
			require.NoError(t, err)
			firstAppend := time.Now()
			require.NoError(t, e.FlushPeriodic(ctx, firstAppend.Add(-time.Nanosecond), skipBusy))
			require.Equal(t, 1, e.PartCount())
			it, err := e.Fetch(ctx, fetch.Request{Start: 2, End: 3})
			require.NoError(t, err)
			batches, err := fetch.Drain(ctx, it)
			require.NoError(t, err)
			require.Len(t, batches, 1)
			require.Equal(t, []float64{2}, batches[0].Values)
			_, err = e.Append(apiSeries(), 3, 3)
			require.NoError(t, err)
			require.NoError(t, e.FlushPeriodic(ctx, firstAppend, skipBusy))
			require.Equal(t, 2, e.PartCount())
			require.Zero(t, e.HeadBytes())
			require.NoError(t, e.Close(ctx))
		})
	}
}
