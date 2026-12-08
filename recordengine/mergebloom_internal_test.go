package recordengine

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func bloomMergeFixture(tb testing.TB, rows int) *Engine {
	tb.Helper()
	be, err := file.New(tb.TempDir())
	require.NoError(tb, err)
	e := New(Config{Schema: benchLogSchema, Backend: be, Prefix: "bench/bloom",
		Signal: signal.Log.String(), MergeMemoryBytes: -1, MergeCompression: compress.AlgorithmZSTD,
		MergeCompressionLevel: compress.LevelBest,
	})
	tb.Cleanup(func() { require.NoError(tb, e.Close(context.Background())) })
	rng := rand.New(rand.NewPCG(1, 2))
	id := signal.Series{}
	pad := strings.Repeat("organization event repository authorization action reference ", 8)
	for part := range 2 {
		batch := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id },
			Ints: make([][]int64, 2), Bytes: make([][][]byte, 4)}
		for i := range rows + part {
			ts := streamedDay + int64(part*rows+i)
			batch.Ts = append(batch.Ts, ts)
			batch.Ints[0] = append(batch.Ints[0], ts)
			batch.Ints[1] = append(batch.Ints[1], 1)
			batch.Bytes[0] = append(batch.Bytes[0], nil)
			batch.Bytes[1] = append(batch.Bytes[1], fmt.Appendf(nil,
				"part%d eventid %016x repository repo%d actor user%d commit %016x %s",
				part, rng.Uint64(), rng.IntN(4096), rng.IntN(8192), rng.Uint64(), pad))
			batch.Bytes[2] = append(batch.Bytes[2], nil)
			eventID := int64(rng.IntN(1 << 26))
			if i == 0 {
				eventID = int64(part + 1)
			}
			batch.Bytes[3] = append(batch.Bytes[3], attrsCell(tb, signal.KeyValue{
				Key: []byte("event.id"), Value: signal.IntValue(eventID),
			}))
		}
		_, err := e.AppendBatch(&batch, AppendLimits{})
		require.NoError(tb, err)
		require.NoError(tb, e.Flush(context.Background()))
	}
	return e
}

func TestMergeReusesBloomsAfterRestart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := bloomMergeFixture(t, 128)
	e.cfg.MergeCompression = compress.AlgorithmNone // Exercise ordinary compaction.
	cfg := e.cfg
	src := slices.Clone(e.parts)
	want := src[0].blooms["body"].SizeBytes() + src[1].blooms["body"].SizeBytes()

	changed, err := e.MergeStep(ctx, MergeOptions{Background: true})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.parts, 1)
	require.Equal(t, want, e.parts[0].blooms["body"].SizeBytes())

	reloaded := New(cfg)
	t.Cleanup(func() { require.NoError(t, reloaded.Close(context.Background())) })
	require.NoError(t, reloaded.LoadParts(ctx))
	require.Len(t, reloaded.parts, 1)
	p := reloaded.parts[0]
	require.Equal(t, want, p.blooms["body"].SizeBytes())
	require.Equal(t, int64(257), p.rows())
	require.False(t, p.blooms["body"].Test([]byte("definitelyabsent")))
	require.Equal(t, [][]byte{[]byte("event.id")}, p.recordKeys)
	require.True(t, p.blooms["attrs"].Test(attrToken([]byte("event.id"), []byte("1"))))
	require.True(t, p.blooms["attrs"].Test(attrToken([]byte("event.id"), []byte("2"))))
	for _, token := range []string{"part0", "part1"} {
		it, err := reloaded.Fetch(ctx, fetch.Request{Start: streamedDay, End: streamedDay + 300,
			BloomHints: []fetch.BloomHint{{Column: "body", Tokens: [][]byte{[]byte(token)}}}})
		require.NoError(t, err)
		batches, err := fetch.Drain(ctx, it)
		require.NoError(t, err)
		require.Len(t, batches, 1)
		require.Len(t, batches[0].Timestamps, 257)
		batches[0].Release()
	}
	require.Nil(t, e.mergeBlooms(src, streamedDay+1, 0), "retention rewrite")
	require.Nil(t, e.mergeBlooms(src, minInt64, 1), "expected disk split")
	delete(src[0].blooms, "body")
	body, ok := e.cfg.Schema.ref("body")
	require.True(t, ok)
	require.Nil(t, e.mergeBlooms(src, minInt64, 0)[body.idx], "missing input Bloom falls back to rebuilding that column")

	src[0].maxTime += streamedDay
	require.Nil(t, e.mergeBlooms(src, minInt64, 0), "day split")
}

func TestMergeRebuildsLegacyAttributeBlooms(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	e := bloomMergeFixture(t, 128)
	be := e.cfg.Backend
	k, ok := e.cfg.Schema.attrsByteCol()
	require.True(t, ok)
	col := e.cfg.Schema.byteColumn(k)
	p := e.parts[0]
	words := bloom.New(4, 0.01)
	words.Add(attrToken([]byte("event.id"), []byte("word-only")))
	legacy := bloom.Union([]*bloom.Filter{p.blooms[col.Name], words})
	require.NotNil(t, legacy)
	require.NoError(t, be.Write(ctx, bloomKey(p.prefix, col.Name), legacy.Encode(nil)))
	require.NoError(t, be.Delete(ctx, partBloomKey(p.prefix, col)))

	reopened := New(e.cfg)
	t.Cleanup(func() { require.NoError(t, reopened.Close(context.Background())) })
	require.NoError(t, reopened.LoadParts(ctx))
	require.Len(t, reopened.parts, 2)
	require.Contains(t, reopened.parts[0].legacyAttrBlooms, col.Name)
	require.True(t, reopened.parts[0].blooms[col.Name].Test(attrToken([]byte("event.id"), []byte("1"))))
	reused := reopened.mergeBlooms(reopened.parts, minInt64, 0)
	require.NotNil(t, reused)
	require.Nil(t, reused[k])

	changed, err := reopened.MergeStep(ctx, MergeOptions{Background: true})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, reopened.parts, 1)
	merged := reopened.parts[0]
	require.Empty(t, merged.legacyAttrBlooms)
	_, err = be.Read(ctx, bloomKey(merged.prefix, col.Name))
	require.ErrorIs(t, err, backend.ErrNotExist)
	for _, token := range []string{"1", "2"} {
		require.True(t, merged.blooms[col.Name].Test(attrToken([]byte("event.id"), []byte(token))))
	}
}

func BenchmarkMergeBloomReuse(b *testing.B) {
	ctx := b.Context()
	e := bloomMergeFixture(b, 32<<10)
	src := e.parts
	b.SetBytes(src[0].decodedBytes() + src[1].decodedBytes())
	b.ReportAllocs()

	var bodyProbe func([]byte) bool
	var bloomBytes int64
	for b.Loop() {
		out, err := e.compactParts(ctx, src, minInt64, 1<<30, nil)
		require.NoError(b, err)
		require.Len(b, out, 1)

		b.StopTimer()
		p := out[0]
		bodyProbe = p.blooms["body"].Test
		bloomBytes = p.blooms["body"].SizeBytes() + p.blooms["attrs"].SizeBytes()
		p.closeReaders()
		require.NoError(b, deletePart(ctx, e.cfg.Backend, p.prefix))
		b.StartTimer()
	}

	const queries = 100_000
	needles := make([][]byte, 0, queries)
	for i := range queries {
		needles = append(needles, fmt.Appendf(nil, "absent%d", i))
	}
	falsePositive := 0
	t := time.Now()
	for _, q := range needles {
		if bodyProbe(q) {
			falsePositive++
		}
	}
	b.ReportMetric(float64(time.Since(t).Nanoseconds())/queries, "ns/body-probe")
	b.ReportMetric(float64(bloomBytes), "body+attrs-B")
	b.ReportMetric(float64(falsePositive)*100/queries, "body-FPR-%")
}
