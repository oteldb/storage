package recordengine

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestVerticalMergeMatchesHorizontal(t *testing.T) {
	t.Parallel()

	for _, zstd := range []bool{false, true} {
		t.Run(fmt.Sprintf("zstd=%t", zstd), func(t *testing.T) {
			t.Parallel()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			e := streamedEngineWithBackend(t, streamedShape{
				seed: 10, parts: 3, streams: 3, rows: 500, granule: 32, zstd: zstd,
			}, be)

			src := e.parts
			retain := streamedDay + 260_000
			ctx := t.Context()
			grant := &mergeGrant{bytes: 256 << 20}
			vertical, err := e.compactVertical(ctx, src, retain, 0, grant)
			require.NoError(t, err)
			require.Len(t, vertical, 1)
			t.Cleanup(vertical[0].closeReaders)
			horizontal, err := e.compactStreamed(ctx, src, retain, 0, grant, nil)
			require.NoError(t, err)
			require.Len(t, horizontal, 1)
			t.Cleanup(horizontal[0].closeReaders)
			require.Equal(t, rowsByStream(t, horizontal, minInt64), rowsByStream(t, vertical, minInt64))
			require.Equal(t, horizontal[0].ranges, vertical[0].ranges)
			require.Equal(t, horizontal[0].recordKeys, vertical[0].recordKeys)

			for k, f := range horizontal[0].blooms {
				require.NotNil(t, vertical[0].blooms[k], k)
				require.Equal(t, f.Encode(nil), vertical[0].blooms[k].Encode(nil), k)
			}
			keys, err := be.List(ctx, vertical[0].prefix+"/")
			require.NoError(t, err)
			for _, key := range keys {
				require.False(t, strings.HasSuffix(key, "/merge-order.tmp"))
			}
		})
	}
}

func TestVerticalMergeBodyBloomMatchesHorizontal(t *testing.T) {
	t.Parallel()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	schema := NewSchema(Column{
		Name: "body", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText, LengthColumn: "body_len",
	})
	e := New(Config{Schema: schema, Backend: be, Prefix: "t/vertical-bloom"})
	ctx := t.Context()
	id := signal.Series{}
	for part := range 3 {
		const rows = 36_000
		b := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id }, Bytes: make([][][]byte, 1)}
		for i := range rows {
			n := part*rows + i
			b.Ts = append(b.Ts, streamedDay+int64(n))
			b.Bytes[0] = append(b.Bytes[0], fmt.Appendf(nil, "token%012d common", n))
		}
		_, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}
	out, err := e.compactVertical(ctx, e.parts, minInt64, 0, &mergeGrant{bytes: 256 << 20})
	require.NoError(t, err)
	require.Len(t, out, 1)
	t.Cleanup(out[0].closeReaders)
	require.NotNil(t, out[0].blooms["body"])
	require.Equal(t, 108_000, out[0].reader.RowCount())
	require.True(t, out[0].blooms["body"].Test([]byte("common")))
	for i := range 108_000 {
		require.True(t, out[0].blooms["body"].Test(fmt.Appendf(nil, "token%012d", i)), i)
	}
	length, err := out[0].reader.Column(ctx, "body_len")
	require.NoError(t, err)
	rows, err := length.Int64(nil)
	require.NoError(t, err)
	require.EqualValues(t, len("token000000000000 common"), rows[len(rows)-1])

	horizontal, err := e.compactStreamed(ctx, e.parts, minInt64, 0, &mergeGrant{bytes: 256 << 20}, nil)
	require.NoError(t, err)
	require.Len(t, horizontal, 1)
	t.Cleanup(horizontal[0].closeReaders)
	require.NotNil(t, horizontal[0].blooms["body"])
	require.Equal(t, out[0].reader.RowCount(), horizontal[0].reader.RowCount())
	require.True(t, horizontal[0].blooms["body"].Test([]byte("common")))
	for i := range 108_000 {
		require.True(t, horizontal[0].blooms["body"].Test(fmt.Appendf(nil, "token%012d", i)), i)
	}
}

func TestVerticalMergeAdmitsByProjectedPeak(t *testing.T) {
	t.Parallel()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := streamedEngineWithBackend(t, streamedShape{
		seed: 17, parts: 3, streams: 2, rows: 100, granule: 32, zstd: true,
	}, be)
	const budget = 256 << 20
	e.cfg.VerticalMerge = true
	e.cfg.MergeMemoryBytes = budget
	e.cfg.MergeConcurrency = func() int { return 2 }

	pool := memlimit.NewPool(budget)
	e.cfg.MergeAdmission = poolAdmission(pool)
	need := e.verticalGrantBytes(t.Context(), e.parts, 0)
	require.Positive(t, need)
	require.Less(t, need, int64(budget/2))
	release, ok := pool.TryAcquire(budget - need)
	require.True(t, ok)
	defer release()

	changed, err := e.MergeStep(t.Context(), MergeOptions{Background: true, Force: true})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.parts, 1)
	free, ok := pool.TryAcquire(need)
	require.True(t, ok)
	free()
}

type verticalFaultFile struct {
	*file.File

	failManifest bool
}

func (b *verticalFaultFile) WriteDeferred(ctx context.Context, key string, data []byte) error {
	if b.failManifest && strings.HasSuffix(key, "/manifest") {
		return errInjected
	}
	return b.File.WriteDeferred(ctx, key, data)
}

func TestVerticalMergeCleansPrivateOutput(t *testing.T) {
	t.Parallel()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	fault := &verticalFaultFile{File: be}
	e := streamedEngineWithBackend(t, streamedShape{
		seed: 18, parts: 3, streams: 2, rows: 100, granule: 32, zstd: true,
	}, fault)
	e.cfg.VerticalMerge = true
	e.cfg.MergeMemoryBytes = 256 << 20
	before := e.PartPrefixes()
	require.Positive(t, e.verticalGrantBytes(t.Context(), e.parts, 0))

	fault.failManifest = true
	_, err = e.MergeStep(t.Context(), MergeOptions{Force: true})
	require.ErrorIs(t, err, errInjected)
	require.Equal(t, before, e.PartPrefixes())
	require.Empty(t, unindexedParts(t, e))

	fault.failManifest = false
	changed, err := e.MergeStep(t.Context(), MergeOptions{Force: true})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.parts, 1)
}

func BenchmarkRecordCompactionModes(b *testing.B) {
	for _, mode := range []string{"horizontal", "hybrid"} {
		b.Run(mode, func(b *testing.B) {
			be, err := file.New(b.TempDir())
			require.NoError(b, err)
			e := benchMergeEngine(b, be, 8, 64<<10)
			e.cfg.VerticalMerge = mode == "hybrid"
			e.cfg.MergeMemoryBytes = 512 << 20
			if e.cfg.VerticalMerge {
				require.True(b, e.canMergeVertically(e.parts, 0, &mergeGrant{bytes: 512 << 20}))
			}
			benchCompact(b, e, be)
		})
	}
}

// mixedWidthParts creates overlapping parts with the heavy payload in different
// columns. Both columns must stay readable through compaction and sparse queries.
func mixedWidthParts(tb testing.TB) *Engine {
	tb.Helper()
	be, err := file.New(tb.TempDir())
	require.NoError(tb, err)
	e := New(Config{
		Schema: NewSchema(
			Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText, LengthColumn: "body_len"},
			Column{Name: "attrs", Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomAttrs},
		),
		Backend: be, Prefix: "t/mixed-width", MergeMemoryBytes: 512 << 20,
	})
	tick := streamedDay
	series := signal.Series{}
	payload := strings.Repeat("payload with repeated fragments ", 128)
	for part := range 2 {
		b := Batch{Stream: series.Hash(), Identity: func() signal.Series { return series }, Bytes: make([][][]byte, 2)}
		for i := range 8192 {
			body := fmt.Appendf(nil, "record-%05d", i)
			attrs := fmt.Appendf(nil, "value-%05d", i)
			if part == 0 {
				body = append(body, payload...)
			} else {
				attrs = append(attrs, payload...)
			}
			b.Ts = append(b.Ts, tick+int64(i*2+part))
			b.Bytes[0] = append(b.Bytes[0], body)
			b.Bytes[1] = append(b.Bytes[1], signal.NewAttributes(signal.KeyValue{
				Key: []byte("value"), Value: signal.StringValue(attrs),
			}).AppendHashInput(nil))
		}
		_, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(tb, err)
		require.NoError(tb, e.Flush(tb.Context()))
	}
	return e
}

func TestHorizontalMergeByteGranuleSize(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		signal signal.Signal
		bytes  int64
	}{
		{signal: signal.Log, bytes: 8 << 20},
		{signal: signal.Trace, bytes: 2 << 20},
	} {
		t.Run(tc.signal.String(), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			e := New(Config{
				Schema:  NewSchema(Column{Name: "payload", Kind: KindBytes, Codec: chunk.CodecBytesRaw}),
				Backend: be, Prefix: "t/chunk-size", Signal: tc.signal.String(), VerticalMerge: true,
			})
			t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
			id := signal.Series{}
			for part := range 2 {
				b := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id }, Bytes: make([][][]byte, 1)}
				for i := range 5 {
					n := part*5 + i
					value := make([]byte, 1<<20)
					value[0] = byte(n)
					b.Ts = append(b.Ts, streamedDay+int64(n))
					b.Bytes[0] = append(b.Bytes[0], value)
				}
				_, err := e.AppendBatch(&b, AppendLimits{})
				require.NoError(t, err)
				require.NoError(t, e.Flush(ctx))
			}
			out, err := e.compactStreamed(ctx, e.parts, minInt64, 0, &mergeGrant{bytes: 256 << 20}, nil)
			require.NoError(t, err)
			require.Len(t, out, 1)
			t.Cleanup(out[0].closeReaders)
			desc, ok := out[0].reader.ColumnDescByName("payload")
			require.True(t, ok)
			require.Equal(t, 10, out[0].reader.RowCount())
			require.GreaterOrEqual(t, desc.Sizing.MaxGranuleRaw, tc.bytes)
			require.Less(t, desc.Sizing.MaxGranuleRaw, tc.bytes+4096)
		})
	}
}

func TestVerticalMergeBoundsMixedWidthColumns(t *testing.T) {
	t.Parallel()

	e := mixedWidthParts(t)
	e.cfg.VerticalMerge = true
	ctx := t.Context()
	req := fetch.Request{
		Start: streamedDay + 8176, End: streamedDay + 8208, AllConditions: true,
		Conditions: []fetch.Condition{{
			Column: "body",
			Match:  func(v signal.Value) bool { return bytes.Contains(v.AppendText(nil), []byte("payload")) },
		}},
		Projection: []string{"body", "attrs", "body_len"},
	}
	query := func() []*fetch.Batch {
		t.Helper()
		it, err := e.Fetch(readbudget.With(ctx, readbudget.New(512<<20)), req)
		require.NoError(t, err)
		batches, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		return batches
	}
	before := query()
	require.Len(t, before, 1)
	require.Len(t, before[0].Timestamps, 17)

	changed, err := e.MergeStep(ctx, MergeOptions{Force: true})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.parts, 1)
	for _, name := range []string{"body", "attrs"} {
		desc, ok := e.parts[0].reader.ColumnDescByName(name)
		require.True(t, ok)
		require.Positive(t, desc.MaxBlockRows)
		require.Greater(t, desc.Sizing.NumGranules, int64(2))
		// The limit counts value bytes. The encoded granule also contains
		// lengths and dictionary IDs.
		require.Less(t, desc.Sizing.MaxGranuleRaw, int64(verticalByteGranuleBytes+64<<10))
	}
	require.Equal(t, before, query())

	out, err := e.compactStreamed(ctx, e.parts, minInt64, 0, &mergeGrant{bytes: 512 << 20}, nil)
	require.NoError(t, err)
	require.Len(t, out, 1)
	t.Cleanup(out[0].closeReaders)
	want, err := e.parts[0].readCols(ctx, fullSel(e.cfg.Schema), nil)
	require.NoError(t, err)
	got, err := out[0].readCols(ctx, fullSel(e.cfg.Schema), nil)
	require.NoError(t, err)
	require.Equal(t, want.ts, got.ts)
	for k, col := range want.bytes {
		for i := range want.ts {
			if !bytes.Equal(col.at(i), got.bytes[k].at(i)) {
				t.Fatalf("column %d row %d changed during horizontal recompaction", k, i)
			}
		}
	}
}

func BenchmarkRecordMixedWidthMerge(b *testing.B) {
	for _, mode := range []string{"horizontal", "vertical"} {
		b.Run(mode, func(b *testing.B) {
			e := mixedWidthParts(b)
			ctx := b.Context()
			src := e.parts
			b.ReportAllocs()
			for b.Loop() {
				grant := &mergeGrant{bytes: 512 << 20}
				var out []*part
				var err error
				if mode == "vertical" {
					out, err = e.compactVertical(ctx, src, minInt64, 0, grant)
				} else {
					out, err = e.compactStreamed(ctx, src, minInt64, 0, grant, nil)
				}
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				require.Len(b, out, 1)
				for _, p := range out {
					p.closeReaders()
					require.NoError(b, deletePart(ctx, e.cfg.Backend, p.prefix))
				}
				b.StartTimer()
			}
		})
	}
}
