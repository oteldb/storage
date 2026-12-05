package recordengine

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
)

type partReadGate struct {
	backend.Backend

	keys    map[string]bool
	started chan string
	resume  chan struct{}
}

func (g *partReadGate) ReadView(ctx context.Context, key string) ([]byte, error) {
	if g.keys[key] {
		g.started <- key
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-g.resume:
		}
	}
	return backend.ReadView(ctx, g.Backend, key)
}

func TestRecordReadAheadStartsTwoPartReads(t *testing.T) {
	t.Parallel()
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("part read-ahead requires at least two Go processors")
	}

	for _, cancelFetch := range []bool{false, true} {
		name := "success"
		if cancelFetch {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				gate := &partReadGate{
					Backend: backend.Memory(),
					started: make(chan string, 4),
					resume:  make(chan struct{}),
				}
				e := projectedBudgetEngineOn(t, 4, "part", gate)
				ctx := t.Context()
				for i := range 2 {
					_, err := e.AppendBatch(testBatchColumns(e.cfg.Schema, []int64{int64(i + 10), int64(i + 20)}), AppendLimits{})
					require.NoError(t, err)
					require.NoError(t, e.Flush(ctx))
				}
				require.Len(t, e.parts, 3)
				gate.keys = make(map[string]bool)
				for _, part := range e.parts {
					// c/0 is the stream key. The timestamp decode reads c/1 once.
					gate.keys[part.prefix+"/c/1"] = true
				}
				const allowance = 64 << 20
				budget := readbudget.New(allowance)
				ctx, cancel := context.WithCancel(readbudget.With(ctx, budget))
				defer cancel()
				type result struct {
					rows int
					err  error
				}
				done := make(chan result, 1)
				go func() {
					it, err := e.Fetch(ctx, fetch.Request{Start: 0, End: 30, Projection: []string{"severity"}})
					if err != nil {
						done <- result{err: err}
						return
					}
					got, err := fetch.Drain(ctx, it)
					var rows int
					for _, b := range got {
						rows += len(b.Timestamps)
					}
					done <- result{rows: rows, err: err}
				}()
				synctest.Wait()
				started := len(gate.started)
				if cancelFetch {
					cancel()
				} else {
					close(gate.resume)
				}
				got := <-done
				require.Equal(t, 2, started)
				if cancelFetch {
					require.ErrorIs(t, got.err, context.Canceled)
				} else {
					require.NoError(t, got.err)
					require.Equal(t, 8, got.rows)
				}
				assert.Equal(t, int64(allowance), budget.Remaining())
				for _, part := range e.parts {
					assert.Zero(t, part.refs.Load())
				}
			})
		})
	}
}

func TestRecordReadAheadYieldsReservation(t *testing.T) {
	t.Parallel()
	for _, shared := range []bool{false, true} {
		name := "query"
		if shared {
			name = "shared"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			limit := readbudget.New(128)
			mem := newFetchMemory(readbudget.With(t.Context(), limit), nil)
			if shared {
				mem = newFetchMemory(t.Context(), limit)
			}
			require.NoError(t, mem.reserve(16))
			mem.dropReadAhead = func() { mem.release(16) }
			require.NoError(t, mem.reserve(120))
			assert.Equal(t, int64(8), limit.Remaining())
			mem.done()
			assert.Equal(t, int64(128), limit.Remaining())
		})
	}
}
