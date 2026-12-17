package engine

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestRetainedRegistryAcceptsWhileDescriptorBuildIsBlocked(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		gate := &generationGateBackend{
			Backend: backend.Memory(), first: make(chan struct{}), resume: make(chan struct{}), markerSuffix: "/series-index",
		}
		resume := sync.OnceFunc(func() { close(gate.resume) })
		defer resume()
		e, fs := newReturningIDEngine(t, gate)
		e.cfg.RetainedHeadIdentityBytes = 256 << 20
		e.enableRetainedRegistry()
		require.NotNil(t, e.head.sampleRefs)
		series := benchSeries(1)
		id := series.Hash()
		accepted, err := e.Append(series, 100, 1)
		require.NoError(t, err)
		require.True(t, accepted)
		registry := e.head.series
		ref, ok := registry.Ref(id)
		require.True(t, ok)

		flushed := make(chan error, 1)
		go func() { flushed <- e.Flush(ctx) }()
		<-gate.first
		synctest.Wait()
		require.Same(t, registry, e.head.series)
		require.Len(t, e.pressureGenerations, 1)
		require.NotNil(t, e.pressureGenerations[0].registry)
		require.Zero(t, e.PartCount())
		require.False(t, e.head.descriptorProofs.has(ref))

		result, err := e.AppendBatch([]signal.SeriesID{id}, []int64{200}, []float64{2}, nil,
			func(int) signal.Series {
				t.Error("known series should reuse its descriptor")
				return series
			}, AppendLimits{})
		require.NoError(t, err)
		require.Equal(t, 1, result.Accepted)
		fresh := benchSeries(2)
		accepted, err = e.Append(fresh, 205, 3)
		require.NoError(t, err)
		require.True(t, accepted)
		accepted, err = e.Append(series, 189, 4)
		require.NoError(t, err)
		require.False(t, accepted, "the latest in-memory sample still applies out-of-order policy")

		it, err := e.Fetch(ctx, fetch.Request{Start: 100, End: 205})
		require.NoError(t, err)
		batches, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.Len(t, batches, 2)
		for _, batch := range batches {
			if batch.ID == id {
				require.Equal(t, []int64{100, 200}, batch.Timestamps)
			} else {
				require.Equal(t, fresh.Hash(), batch.ID)
				require.Equal(t, []int64{205}, batch.Timestamps)
			}
		}
		// A WAL reference would fail here because no descriptor root has been published.
		replayed := replayedHead(t, fs)
		require.Equal(t, []int64{100, 200}, headTS(replayed, series))
		require.Equal(t, []int64{205}, headTS(replayed, fresh))
		resume()
		require.NoError(t, <-flushed)
		require.True(t, e.head.descriptorProofs.has(ref))
		require.Equal(t, 2, e.HeadSampleCount())
		require.NoError(t, e.Flush(ctx))
		require.Same(t, registry, e.head.series)
		require.Zero(t, e.HeadSampleCount())

		result, err = e.AppendBatch([]signal.SeriesID{id}, []int64{300}, []float64{5}, nil,
			func(int) signal.Series { return series }, AppendLimits{})
		require.NoError(t, err)
		require.Equal(t, 1, result.Accepted)
		files, err := fs.ReadDir(".")
		require.NoError(t, err)
		require.Len(t, files, 1)
		payload, err := fs.ReadFile(files[0].Name())
		require.NoError(t, err)
		var refs []signal.SeriesID
		require.NoError(t, wal.Replay(payload, wal.Handlers{
			OnDescriptorReference: func(id signal.SeriesID) error { refs = append(refs, id); return nil },
		}))
		require.Equal(t, []signal.SeriesID{id}, refs)
		cfg := e.cfg
		cfg.WAL = nil
		reopened := New(cfg)
		require.NoError(t, reopened.LoadPartsReadOnly(ctx))
		require.NoError(t, wal.Replay(payload, reopened.salvageHandlers(ctx, "")))
		require.Equal(t, []int64{300}, headTS(reopened.head, series))
		require.NoError(t, reopened.CloseWAL())
		require.NoError(t, e.Close(ctx))
	})
}

func TestRetainedRegistryBudgetRestoresWholeRegistryRotation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e, _ := newReturningIDEngine(t, backend.Memory())
	e.cfg.RetainedHeadIdentityBytes = 1
	e.enableRetainedRegistry()
	series := benchSeries(1)
	accepted, err := e.Append(series, 100, 1)
	require.NoError(t, err)
	require.True(t, accepted)
	registry := e.head.series
	require.NoError(t, e.Flush(ctx))
	require.NotSame(t, registry, e.head.series)
	require.NotNil(t, e.head.sampleRefs)
	require.Zero(t, e.HeadSampleCount())
	accepted, err = e.Append(series, 89, 2)
	require.NoError(t, err)
	require.False(t, accepted)
	require.NoError(t, e.Close(ctx))
}

func TestRetainedRegistryPublishesTwoFrozenGenerations(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	e, _ := newReturningIDEngine(t, backendtest.NewStreamingMemory())
	e.cfg.RetainedHeadIdentityBytes = 256 << 20
	e.enableRetainedRegistry()
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })

	series := benchSeries(1)
	for _, ts := range []int64{100, 200} {
		accepted, err := e.Append(series, ts, float64(ts))
		require.NoError(t, err)
		require.True(t, accepted)
		e.mu.Lock()
		err = e.freezePressureGenerationLocked(ctx)
		e.mu.Unlock()
		require.NoError(t, err)
	}
	require.Len(t, e.pressureGenerations, 2)
	for _, g := range e.pressureGenerations {
		require.NotNil(t, g.registry)
		require.Nil(t, g.head.samples)
	}
	require.Nil(t, e.head.samples)
	fresh := benchSeries(2)
	accepted, err := e.Append(fresh, 300, 300)
	require.NoError(t, err)
	require.True(t, accepted)

	window := fetch.Request{Start: 100, End: 300}
	it, err := e.Fetch(ctx, window)
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 2)
	for _, batch := range batches {
		if batch.ID == series.Hash() {
			require.Equal(t, []int64{100, 200}, batch.Timestamps)
		} else {
			require.Equal(t, fresh.Hash(), batch.ID)
			require.Equal(t, []int64{300}, batch.Timestamps)
		}
	}
	values, err := e.LabelValues(ctx, window, []byte("instance"))
	require.NoError(t, err)
	require.Equal(t, []string{"1", "2"}, values)
	counts, err := e.CountGrid(ctx, window, fetch.WindowGrid{Start: 100, Step: 100, Width: 1, NumSteps: 3}, nil)
	require.NoError(t, err)
	require.Equal(t, []int{1, 1, 1}, counts[""])

	require.NoError(t, e.Flush(ctx))
	require.Empty(t, e.pressureGenerations)
	require.Equal(t, 3, e.PartCount())
	require.Zero(t, e.HeadSampleCount())

	it, err = e.Fetch(ctx, fetch.Request{Start: 100, End: 200})
	require.NoError(t, err)
	batches, err = fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Equal(t, []int64{100, 200}, batches[0].Timestamps)
	require.Equal(t, []float64{100, 200}, batches[0].Values)

	accepted, err = e.Append(fresh, 400, 400)
	require.NoError(t, err)
	require.True(t, accepted)
	e.mu.Lock()
	e.compactDiskHeadLocked()
	e.mu.Unlock()
	require.Equal(t, 1, e.head.series.Len())
	require.Nil(t, e.head.samples)
	require.Equal(t, []int64{400}, headTS(e.head, fresh))
	require.NoError(t, e.Close(ctx))
}
