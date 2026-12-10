package recordengine

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

type filteredPartGate struct {
	backend.Backend

	keys    map[string]bool
	seen    sync.Map
	started chan string
	resume  chan struct{}
	failKey string
}

func (g *filteredPartGate) ReadAt(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := g.beforeRead(ctx, key); err != nil {
		return nil, err
	}
	return backend.ReadAt(ctx, g.Backend, key, off, n)
}

func (g *filteredPartGate) ReadViewAt(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := g.beforeRead(ctx, key); err != nil {
		return nil, err
	}
	return backend.ReadViewAt(ctx, g.Backend, key, off, n)
}

func (g *filteredPartGate) beforeRead(ctx context.Context, key string) error {
	if !g.keys[key] {
		return nil
	}
	if _, loaded := g.seen.LoadOrStore(key, struct{}{}); loaded {
		return nil
	}
	select {
	case g.started <- key:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-g.resume:
		if key == g.failKey {
			return readbudget.ErrExceeded
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

//nolint:paralleltest // These cases assert admission and release against the process-wide reader slots.
func TestParallelFilteredPartReads(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("parallel part reads require two Go processors")
	}
	for _, mode := range []string{"parallel", "small window", "serial callback", "tight budget", "budget fallback", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				checkParallelFilteredPartRead(t, mode)
			})
		})
	}
}

func checkParallelFilteredPartRead(t *testing.T, mode string) {
	t.Helper()
	gate := &filteredPartGate{
		Backend: backend.Memory(), started: make(chan string, 2), resume: make(chan struct{}),
	}
	e, req := parallelFilteredFixture(t, gate)

	type result struct {
		batches []*fetch.Batch
		err     error
	}
	run := func(ctx context.Context, r fetch.Request) result {
		it, err := e.Fetch(ctx, r)
		if err != nil {
			return result{err: err}
		}
		got, err := fetch.Drain(ctx, it)
		return result{batches: got, err: err}
	}
	if mode == "small window" {
		req.Start, req.End = parallelMinPartRows/2, parallelMinPartRows/2
	}
	budget := readbudget.New(64 << 20)
	want := run(readbudget.With(t.Context(), budget), req)
	require.NoError(t, want.err)
	require.Len(t, want.batches, 1)
	require.Len(t, want.batches[0].Timestamps, 2, "both parts contribute a row at the same timestamp")
	if mode == "tight budget" {
		budget = readbudget.New(budget.Peak())
	}
	gate.keys = make(map[string]bool)
	for _, part := range e.parts {
		columns := part.reader.Manifest().Columns
		for i := range columns {
			if columns[i].Name == "body" {
				key := fmt.Sprintf("%s/c/%d", part.prefix, i)
				gate.keys[key] = true
				if mode == "budget fallback" && gate.failKey == "" {
					gate.failKey = key
				}
			}
		}
	}
	require.Len(t, gate.keys, 2)

	req.ConcurrentConditions = mode != "serial callback"
	ctx, prof := profile.WithCollector(readbudget.With(t.Context(), budget))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan result, 1)
	go func() { done <- run(ctx, req) }()
	synctest.Wait()
	active := len(gate.started)
	if mode == "cancel" {
		cancel()
	} else {
		close(gate.resume)
	}
	got := <-done

	wantActive := 2
	switch mode {
	case "small window", "serial callback", "tight budget":
		wantActive = 1
	}
	require.Equal(t, wantActive, active)
	_, held := budget.Usage()
	require.Zero(t, held, "iterator and workers must return all reservations")
	require.Zero(t, extraPartReaders.Load())
	for _, part := range e.parts {
		require.Zero(t, part.refs.Load())
	}
	if mode == "cancel" {
		require.ErrorIs(t, got.err, context.Canceled)
		return
	}
	require.NoError(t, got.err)
	require.Equal(t, want.batches, got.batches)
	trace := prof.Root().Children[0]
	if mode == "budget fallback" {
		require.EqualValues(t, 1, trace.Counters["read_parallel_fallbacks"])
	}
	if mode == "parallel" {
		require.EqualValues(t, 2, trace.Counters["parts_read_parallel"])
	}
}

func parallelFilteredFixture(tb testing.TB, be backend.Backend) (*Engine, fetch.Request) {
	tb.Helper()
	e := New(Config{
		Backend: be, Prefix: "parallel", OOOWindow: parallelMinPartRows + 8,
		Schema: NewSchema(Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText}),
	})
	tb.Cleanup(func() { require.NoError(tb, e.Close(context.Background())) })
	s := signal.Series{}
	for part := range 2 {
		n := parallelMinPartRows + 4
		b := Batch{Stream: s.Hash(), Identity: func() signal.Series { return s },
			Ts: make([]int64, n), Bytes: [][][]byte{make([][]byte, n)}}
		for row := range b.Ts {
			b.Ts[row] = int64(row)
			b.Bytes[0][row] = []byte("routine event")
		}
		b.Bytes[0][parallelMinPartRows/2] = fmt.Appendf(nil, "target part %d", part)
		res, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(tb, err)
		require.Equal(tb, n, res.Accepted)
		require.NoError(tb, e.Flush(tb.Context()))
	}
	require.Len(tb, e.parts, 2)
	return e, fetch.Request{
		Start: 0, End: parallelMinPartRows + 3, AllConditions: true,
		Conditions: []fetch.Condition{{
			Column: "body", Match: func(v signal.Value) bool { return bytes.HasPrefix(v.Str(), []byte("target")) },
			Tokens: [][]byte{[]byte("target")},
		}},
	}
}
