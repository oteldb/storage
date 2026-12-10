package recordengine

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestRangedFilterFitsBelowWholeColumnBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := New(Config{
		Backend: be, Prefix: "test/streamed-filter", Signal: signal.Trace.String(),
		VerticalMerge: true, MergeCompression: compress.AlgorithmZSTD,
		Schema: NewSchema(
			Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecBytesRaw},
			Column{Name: "attrs", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomAttrs},
			Column{Name: "severity", Kind: KindInt64, Codec: chunk.CodecT64},
		),
	})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	const rows = 3072
	id := signal.Series{}
	pad := strings.Repeat("a", 4096)
	for part := range 2 {
		b := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id },
			Bytes: make([][][]byte, 2), Ints: make([][]int64, 1)}
		for i := range rows {
			row := part*rows + i
			body := fmt.Appendf(nil, "row=%d %s", row, pad[:len(pad)-i%23])
			if row == 3000 || row == 4000 {
				body = append(body, " needle"...)
			}
			b.Ts = append(b.Ts, streamedDay+int64(row))
			b.Bytes[0] = append(b.Bytes[0], body)
			b.Bytes[1] = append(b.Bytes[1], attrsCell(t, signal.KeyValue{
				Key: []byte("record.key"), Value: signal.IntValue(int64(row % 3)),
			}))
			b.Ints[0] = append(b.Ints[0], int64(row%7))
		}
		_, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}

	// Write a horizontal part with byte chunks that do not share timestamp block boundaries.
	out, err := e.compactStreamed(ctx, e.parts, minInt64, 0, &mergeGrant{bytes: 256 << 20}, nil)
	require.NoError(t, err)
	require.Len(t, out, 1)
	for _, p := range e.parts {
		t.Cleanup(p.closeReaders)
	}
	e.parts = out
	part := out[0]
	body, ok := part.reader.ColumnDescByName("body")
	require.True(t, ok)
	require.Positive(t, body.MaxBlockRows)

	text := fetch.TextPredicate{Op: fetch.TextContains, Value: "needle"}
	match, err := text.Compile()
	require.NoError(t, err)
	r := fetch.Request{
		Start: streamedDay + 1500, End: streamedDay + 5000, AllConditions: true,
		Conditions: []fetch.Condition{
			{Column: "body", Match: match},
			{Column: "record.key", Match: func(v signal.Value) bool { return v.Int() == 0 }},
		},
	}
	p := fetchPlan{e: e, conds: r.Conditions, sel: selectColumns(e.cfg.Schema, r),
		condSel: conditionSel(e.cfg.Schema, r.Conditions)}
	whole, err := p.filterDecodeBytes(part)
	require.NoError(t, err)
	ranged, ok := p.rangedFilterBounds(ctx, part)
	require.True(t, ok)
	limit := ranged.timestamps + ranged.filter + ranged.payload + 256<<10
	require.Less(t, limit, whole, "the fixture must reject a whole filter-column reservation")

	qctx, trace := profile.WithCollector(ctx)
	budget := readbudget.New(limit)
	qctx = readbudget.With(qctx, budget)
	it, err := e.Fetch(qctx, r)
	require.NoError(t, err)
	batches, err := fetch.Drain(qctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	batch := batches[0]
	defer batch.Release()
	require.Equal(t, []int64{streamedDay + 3000}, batch.Timestamps)
	severity, ok := batch.Column("severity")
	require.True(t, ok)
	require.Equal(t, []int64{3000 % 7}, severity.Int64)
	require.Less(t, budget.Peak(), whole)
	root := trace.Root()
	require.NotNil(t, root)
	for _, node := range root.Children {
		if node.Name == "recordengine.fetch" {
			require.EqualValues(t, 1, node.Counters["parts_filtered_ranged"])
			return
		}
	}
	t.Fatal("record fetch profile is missing")
}

func TestRangedFilterDefersTimestamps(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	be := backendtest.NewSizedByteCounter(files)
	e := New(Config{
		Backend: be, Prefix: "test/lazy-filter-ts", Signal: signal.Log.String(),
		MergeCompression: compress.AlgorithmZSTD,
		Schema:           NewSchema(Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText}),
	})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	id := signal.Series{}
	const rows = mergeGranuleRows + 2
	b := Batch{
		Stream:   id.Hash(),
		Identity: func() signal.Series { return id },
		Bytes:    make([][][]byte, 1),
	}
	for i := range rows {
		b.Ts = append(b.Ts, streamedDay+int64(i))
		body := fmt.Appendf(nil, "row %d", i)
		if i >= mergeGranuleRows-2 {
			body = append(body, " needle"...)
		}
		b.Bytes[0] = append(b.Bytes[0], body)
	}
	_, err = e.AppendBatch(&b, AppendLimits{})
	require.NoError(t, err)
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 1)
	flushPart := e.parts[0]
	t.Cleanup(flushPart.closeReaders)
	out, err := e.compactStreamed(ctx, e.parts, minInt64, 0, &mergeGrant{bytes: 256 << 20}, nil)
	require.NoError(t, err)
	require.Len(t, out, 1)
	e.parts = out
	part := out[0]
	_, ranged := rangedColumnBytes(ctx, part.reader, colTs)
	require.True(t, ranged, "the fixture needs a ranged timestamp column")
	_, ranged = rangedColumnBytes(ctx, part.reader, "body")
	require.True(t, ranged, "the fixture needs a ranged body column")
	var tsKey string
	for i, col := range part.reader.Manifest().Columns {
		if col.Name == colTs {
			tsKey = fmt.Sprintf("%s/c/%d", part.prefix, i)
		}
	}
	require.NotEmpty(t, tsKey)

	for _, tc := range []struct {
		name      string
		start     int64
		term      string
		timeMatch bool
		want      []int64
		readTS    bool
	}{
		{name: "covered miss", start: streamedDay, term: "absent"},
		{name: "covered hits across timestamp blocks", start: streamedDay, term: "needle",
			want: b.Ts[mergeGranuleRows-2:], readTS: true},
		{name: "partial window excludes earlier hits", start: b.Ts[mergeGranuleRows], term: "needle",
			want: b.Ts[mergeGranuleRows:], readTS: true},
		{name: "explicit timestamp condition", start: streamedDay, term: "needle", timeMatch: true,
			want: b.Ts[mergeGranuleRows:], readTS: true},
	} {
		be.Reset()
		req := fetch.Request{Start: tc.start, End: b.Ts[rows-1], AllConditions: true}
		req.Conditions = []fetch.Condition{{Column: "body", Match: func(v signal.Value) bool {
			return strings.Contains(string(v.Str()), tc.term)
		}}}
		if tc.timeMatch {
			req.Conditions = append(req.Conditions, fetch.Condition{Column: colTs, Match: func(v signal.Value) bool {
				return v.Int() >= b.Ts[mergeGranuleRows]
			}})
		}
		readCtx := readbudget.With(ctx, readbudget.New(4<<20))
		it, err := e.Fetch(readCtx, req)
		require.NoError(t, err)
		batches, err := fetch.Drain(readCtx, it)
		require.NoError(t, err)
		var got []int64
		for _, batch := range batches {
			got = append(got, batch.Timestamps...)
			batch.Release()
		}
		require.Equal(t, tc.want, got, tc.name)
		require.Positive(t, be.Reads(), "must exercise the body scan")
		require.Equal(t, tc.readTS, strings.Contains(be.Report(), tsKey+" "), tc.name+be.Report())
	}
}
