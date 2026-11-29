package recordengine

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestTimestampFirstTopNMatchesFullScan(t *testing.T) {
	t.Parallel()
	e := New(Config{Backend: backend.Memory(), Prefix: "topn",
		Schema: NewSchema(Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict})})
	ctx := t.Context()
	appendRows := func(stream int, source string, times ...int64) {
		t.Helper()
		series := signal.Series{Attributes: signal.NewAttributes(
			signal.KeyValue{Key: []byte("service.name"), Value: signal.IntValue(int64(stream))},
		)}
		body := make([][]byte, len(times))
		for i := range times {
			body[i] = fmt.Appendf(nil, "%s:%d:%d", source, stream, i)
		}
		_, err := e.AppendBatch(&Batch{
			Stream: series.Hash(), Identity: func() signal.Series { return series },
			Ts: times, Bytes: [][][]byte{body},
		}, AppendLimits{})
		require.NoError(t, err)
	}
	appendRows(0, "part-a", 12, 4, 11, 10, 10)
	appendRows(1, "part-a", 2, 10, 10)
	require.NoError(t, e.Flush(ctx))
	appendRows(0, "part-b", 10, 10, 3, 11)
	appendRows(1, "part-b", 10, 5, 6)
	require.NoError(t, e.Flush(ctx))
	appendRows(0, "flushing", 11, 10, 4)
	appendRows(1, "flushing", 3, 10, 10)
	e.flushing, _ = e.head.detach()
	appendRows(0, "active", 10, 12, 9, 10)
	appendRows(1, "active", 8, 2, 10)

	req := fetch.Request{Start: 3, End: 11, Projection: []string{"body"}}
	all, err := topNRows(ctx, e, req)
	require.NoError(t, err)
	for _, reverse := range []bool{false, true} {
		for _, budgeted := range []bool{false, true} {
			t.Run(fmt.Sprintf("reverse=%t/budgeted=%t", reverse, budgeted), func(t *testing.T) {
				t.Parallel()
				const limitBytes = 8 << 20
				ctx := t.Context()
				budget := readbudget.New(limitBytes)
				if budgeted {
					ctx = readbudget.With(ctx, budget)
				}
				ordered := slices.Clone(all)
				slices.SortFunc(ordered, func(a, b topNTestRow) int {
					if reverse {
						return int(b.ts - a.ts)
					}
					return int(a.ts - b.ts)
				})
				for _, n := range []int{1, 3, 6, len(all) + 1} {
					request := req
					request.Limit, request.Reverse = n, reverse
					actual, err := topNRows(ctx, e, request)
					require.NoError(t, err)
					want := ordered
					if n < len(ordered) {
						end := n
						for end < len(ordered) && ordered[end].ts == ordered[n-1].ts {
							end++
						}
						want = ordered[:end]
					}
					assert.ElementsMatch(t, want, actual, "limit %d", n)
					assert.EqualValues(t, limitBytes, budget.Remaining())
				}
			})
		}
	}
}

func TestTimestampFirstTopNWithinSharedBudget(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			const rows, count = 8192, 16
			const perQuery, shared = 512 << 10, 1 << 20
			e := projectedBudgetEngine(t, rows, "part")
			e.cfg.ReadAdmission = readbudget.New(shared)
			start := make(chan struct{})
			errs := make([]error, workers)
			var wg sync.WaitGroup
			for i := range workers {
				wg.Go(func() {
					<-start
					budget := readbudget.New(perQuery)
					ctx := readbudget.With(t.Context(), budget)
					got, err := topNRows(ctx, e, fetch.Request{
						Start: 0, End: rows - 1, Limit: count, Reverse: true, Projection: []string{"body"},
					})
					if err == nil && (len(got) != count || got[0].ts != rows-count || budget.Remaining() != perQuery) {
						err = errors.Errorf("unexpected rows or reservation after fetch: rows=%d remaining=%d", len(got), budget.Remaining())
					}
					errs[i] = err
				})
			}
			close(start)
			wg.Wait()
			for _, err := range errs {
				require.NoError(t, err)
			}
			assert.EqualValues(t, shared, e.cfg.ReadAdmission.Remaining())

			const small = 4 << 10
			e.cfg.ReadAdmission = readbudget.New(small)
			budget := readbudget.New(perQuery)
			_, err := e.Fetch(readbudget.With(t.Context(), budget), fetch.Request{
				Start: 0, End: rows - 1, Limit: count, Projection: []string{"body"},
			})
			require.ErrorIs(t, err, readbudget.ErrExceeded)
			require.ErrorContains(t, err, "shared record read memory")
			assert.EqualValues(t, small, e.cfg.ReadAdmission.Remaining())
			assert.EqualValues(t, perQuery, budget.Remaining())
		})
	}
}

type topNTestRow struct {
	ts   int64
	body string
}

func topNRows(ctx context.Context, e *Engine, r fetch.Request) ([]topNTestRow, error) {
	it, err := e.Fetch(ctx, r)
	if err != nil {
		return nil, err
	}
	batches, err := fetch.Drain(ctx, it)
	if err != nil {
		return nil, err
	}
	var out []topNTestRow
	for _, batch := range batches {
		body, _ := batch.Column("body")
		for i, ts := range batch.Timestamps {
			out = append(out, topNTestRow{ts: ts, body: string(body.Bytes[i])})
		}
	}
	return out, nil
}
