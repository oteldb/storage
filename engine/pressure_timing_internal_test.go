package engine

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/obs/obstest"
)

func TestHeadPressureWaitReasons(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		bytes int64
	}{
		{name: "frozen_slots_wait", bytes: 256 << 20},
		{name: "resident_budget_wait", bytes: 1 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				e, _ := newReturningIDEngine(t, backend.Memory())
				o, metrics := obstest.New(t)
				e.cfg.Obs = o
				e.head.bytes = tc.bytes
				e.pressureGenerations = make([]*pressureGeneration, 2)
				job := &pressureJob{done: make(chan struct{}), err: errInjectedWAL}
				e.pressure.job = job
				done := make(chan error, 1)
				go func() { done <- e.pipelineResidentPressure() }()
				synctest.Wait()
				time.Sleep(time.Second)
				close(job.done)
				require.ErrorIs(t, <-done, errInjectedWAL)
				for _, phase := range []string{"resident_wait", tc.name} {
					sum, count := metrics.FloatHistogram("storage.flush.head_phase", "phase", phase)
					require.Equal(t, uint64(1), count)
					require.InDelta(t, 1.0, sum, 1e-9)
				}
			})
		})
	}
}

func TestOldestReadyGenerationMeasuresWarmerWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e, _ := newReturningIDEngine(t, backend.Memory())
		o, metrics := obstest.New(t)
		e.cfg.Obs = o
		for _, ts := range []int64{100, 200} {
			for i := range 258 {
				accepted, err := e.Append(benchSeries(i), ts, 1)
				require.NoError(t, err)
				require.True(t, accepted)
			}
			e.mu.Lock()
			err := e.freezePressureGenerationLocked(t.Context())
			e.mu.Unlock()
			require.NoError(t, err)
		}
		refreshing, proceed := make(chan struct{}), make(chan struct{})
		resume := sync.OnceFunc(func() { close(proceed) })
		defer resume()
		var once sync.Once
		e.parallel.hooks = &parallelHeadHooks{afterFrozenCacheBatch: func() {
			once.Do(func() { close(refreshing); <-proceed })
		}}
		done := make(chan error, 1)
		go func() { done <- e.Flush(t.Context()) }()
		<-refreshing
		synctest.Wait()
		require.Len(t, e.pressureGenerations, 1)
		require.True(t, e.pressureGenerations[0].ready)
		time.Sleep(time.Second)
		resume()
		require.NoError(t, <-done)
		sum, count := metrics.FloatHistogram("storage.flush.head_phase", "phase", "publication_warmer_wait")
		require.Equal(t, uint64(1), count)
		require.InDelta(t, 1.0, sum, 1e-9)
		require.NoError(t, e.Close(t.Context()))
	})
}
