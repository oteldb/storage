package recordengine

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestGranuleRowsInWindow(t *testing.T) {
	t.Parallel()
	marks := []block.Granule{
		{FirstRow: 0, MinKey: 10, MaxKey: 19},
		{FirstRow: 8, MinKey: 20, MaxKey: 29},
		{FirstRow: 16, MinKey: 30, MaxKey: 39},
	}
	for _, tc := range []struct {
		name   string
		lo, hi int
		want   bool
	}{
		{"earlier subgranule", 4, 8, false},
		{"intersecting subgranule", 12, 15, true},
		{"straddles timestamp granules", 7, 18, true},
		{"past known marks", 23, 26, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, granuleRowsInWindow(marks, 8, tc.lo, tc.hi, 25, 25))
		})
	}
}

func TestTraceIDGranuleIndexOnMixedLayout(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	id := Column{Name: "trace_id", Kind: KindBytes, Codec: chunk.CodecBytesRaw, Bloom: BloomEquality, GranuleEquality: true}
	ev := Column{Name: "events", Kind: KindBytes, Codec: chunk.CodecDict}
	schema := NewSchema(id, ev)
	e := New(Config{Schema: schema, Backend: be, Prefix: "test/traces", Signal: "trace", VerticalMerge: true})
	e.mergeGranule = 64
	s := signal.Series{}
	target := [16]byte{0xab}
	payload := bytes.Repeat([]byte{1}, 48<<10)
	for part := range 2 {
		b := &Batch{Stream: s.Hash(), Identity: func() signal.Series { return s }, Bytes: make([][][]byte, 2)}
		for row := range 128 {
			pos := part*128 + row
			rowID := make([]byte, 16)
			binary.BigEndian.PutUint64(rowID[8:], uint64(pos+1))
			if pos == 11 || pos == 241 {
				rowID = target[:]
			}
			b.Ts = append(b.Ts, int64(pos+1))
			b.Bytes[0] = append(b.Bytes[0], rowID)
			b.Bytes[1] = append(b.Bytes[1], append(slices.Clip(payload), byte(pos%2)))
		}
		_, err := e.AppendBatch(b, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}
	src := e.parts
	out, err := e.compactParts(ctx, src, math.MinInt64, 1<<30, &mergeGrant{})
	require.NoError(t, err)
	require.Len(t, out, 1)
	p := out[0]
	t.Cleanup(func() {
		for _, part := range append(src, out...) {
			part.closeReaders()
		}
	})
	e.parts = out
	require.Len(t, p.granuleTimes(ctx), 4, "byte-bounded columns preserve fixed timestamp marks")
	require.Nil(t, p.windowGranules(ctx, p.ranges, 12, 12), "legacy shared block ordinals remain disabled")
	columns := p.reader.Manifest().Columns
	require.True(t, isVariableByteColumn(columns), "fixture needs independently framed byte columns")
	_, err = be.Read(ctx, bloomDirectoryKey(p.prefix, id.Name))
	require.NoError(t, err)

	req := fetch.Request{Signal: signal.Trace, Start: math.MinInt64, End: math.MaxInt64, AllConditions: true,
		Conditions: []fetch.Condition{{
			Column: id.Name, Equal: &fetch.EqualMatcher{Name: id.Name, Value: string(target[:])},
			Match: func(v signal.Value) bool { return bytes.Equal(v.Str(), target[:]) },
		}}}
	budget := readbudget.New(128 << 20)
	qctx := readbudget.With(ctx, budget)
	plan := fetchPlan{start: req.Start, end: req.End, conds: req.Conditions, memory: &fetchMemory{budget: budget}}
	rejects, held := plan.granuleBloomRejects(qctx, p, 0)
	require.Equal(t, []rowRange{{start: 64, end: 192}}, rejects)
	plan.memory.release(held)
	check := func(lo, hi int64, want []int64) {
		t.Helper()
		req.Start, req.End = lo, hi
		it, err := e.Fetch(qctx, req)
		require.NoError(t, err)
		got, err := fetch.Drain(qctx, it)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, want, got[0].Timestamps)
		got[0].Release()
		require.EqualValues(t, 128<<20, budget.Remaining())
	}
	check(math.MinInt64, math.MaxInt64, []int64{12, 242})
	check(242, 242, []int64{242})

	// Legacy parts without the directory remain searchable after a reopen.
	require.NoError(t, be.Delete(ctx, bloomDirectoryKey(p.prefix, id.Name)))
	reopened, err := openPart(ctx, be, schema, p.prefix, obs.NewNop().Corruption)
	require.NoError(t, err)
	t.Cleanup(reopened.closeReaders)
	reopened.minTime, reopened.maxTime = p.minTime, p.maxTime
	e.parts = []*part{reopened}
	check(12, 12, []int64{12})
}

func isVariableByteColumn(columns []block.ColumnDesc) bool {
	for i := range columns {
		c := &columns[i]
		if c.Kind == block.KindBytes && c.MaxBlockRows > 0 {
			return true
		}
	}
	return false
}
