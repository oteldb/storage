package recordengine

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestBloomPages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)

	for _, tc := range []struct {
		name      string
		allowance int64
	}{
		{name: "complete", allowance: 2 << 20},
		{name: "over budget", allowance: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			key, dirKey := tc.name+"/pages", tc.name+"/directory"
			w := bloomPagesWriter{backend: be, open: func() (backend.ObjectWriter, error) {
				return backend.CreateObjectDeferred(ctx, be, key)
			}}
			defer w.abort()
			f := bloom.New(32<<10, 0.01)
			f.Add([]byte("matches"))
			const leaves = 18
			for range leaves {
				w.append(4, f.Encode(nil))
			}
			w.append(3, nil) // omitted filter is a possible match.
			require.NoError(t, w.finish(ctx, dirKey, tc.allowance))
			if tc.allowance == 1 {
				_, err := be.Read(ctx, dirKey)
				require.ErrorIs(t, err, backend.ErrNotExist)
				_, err = be.Read(ctx, key)
				require.ErrorIs(t, err, backend.ErrNotExist)
				return
			}

			dir, err := be.Read(ctx, dirKey)
			require.NoError(t, err)
			require.True(t, validBloomDirectory(dir, leaves*4+3))
			require.Greater(t, len(dir), len(bloomDirectoryTag)+bloomDirectoryEntry+4)
			require.False(t, validBloomDirectory(dir, leaves*4))
			entries := dir[len(bloomDirectoryTag) : len(dir)-4]
			absent := []fetch.Condition{{Tokens: [][]byte{[]byte("absent")}}}
			dst := make([]rowRange, 0, leaves)
			for len(entries) != 0 {
				lo, hi, size, offset := decodeBloomPageEntry(entries)
				entries = entries[bloomDirectoryEntry:]
				page, err := backend.ReadAt(ctx, be, key, offset, size)
				require.NoError(t, err)
				dst = appendBloomRejectsInRange(dst, page, lo, hi, BloomFullText, absent)
				page[granuleBloomHeader] ^= 1
				require.Empty(t, appendBloomRejectsInRange(make([]rowRange, 0, 1), page, lo, hi, BloomFullText, absent),
					"a damaged page leaves its range searchable")
			}
			covered := 0
			for _, r := range dst {
				covered += r.end - r.start
			}
			require.Equal(t, leaves*4, covered)
		})
	}
}

func TestMergedPagedBodyBloomLeavesMatchesSearchable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	const column = "body"
	e := New(Config{
		Signal: "log", Prefix: "logs",
		Schema:  NewSchema(Column{Name: column, Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText}),
		Backend: be, MergeMemoryBytes: -1, MinFreeBytes: -1, MinFreeInodes: -1,
		MergeCompression: compress.AlgorithmZSTD,
		LogMerge: LogMergeConfig{Small: LogMergeTier{
			BodyChunkBytes: 256, BodyBloom: BodyBloomPaged, BloomBudgetPercent: 100,
		}},
	})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	id := signal.Series{}
	var ts int64
	for range 3 {
		b := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id }, Bytes: make([][][]byte, 1)}
		for range 200 {
			ts++
			body := fmt.Appendf(nil, " ordinary log %d ", ts)
			if ts == 250 {
				body = []byte(" this has a needle ")
			}
			b.Ts = append(b.Ts, ts)
			b.Bytes[0] = append(b.Bytes[0], body)
		}
		_, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}
	require.NoError(t, e.Merge(ctx, 0))
	require.Len(t, e.parts, 1)
	const needle = " needle "
	predicate := fetch.TextPredicate{Op: fetch.TextContains, Value: needle}
	match, err := predicate.Compile()
	require.NoError(t, err)
	req := fetch.Request{Start: 1, End: ts, Projection: []string{column}, AllConditions: true, Conditions: []fetch.Condition{
		{Column: column, PhysicalColumn: true, Text: &predicate, Match: match, Tokens: [][]byte{[]byte("needle")}},
	}}
	query := func() []int64 {
		it, err := e.Fetch(readbudget.With(ctx, readbudget.New(64<<20)), req)
		require.NoError(t, err)
		defer func() { require.NoError(t, it.Close()) }()
		var rows []int64
		for {
			b, err := it.Next(ctx)
			if errors.Is(err, io.EOF) {
				return rows
			}
			require.NoError(t, err)
			rows = append(rows, b.Timestamps...)
			b.Release()
		}
	}
	p := e.parts[0]
	dir, err := be.Read(ctx, bloomDirectoryKey(p.prefix, column))
	require.NoError(t, err)
	require.True(t, validBloomDirectory(dir, 600))
	rows := query()
	require.Len(t, rows, 1)
	require.EqualValues(t, 250, rows[0])
	require.NoError(t, be.Delete(ctx, bloomPagesKey(p.prefix, column)))
	rows = query()
	require.Len(t, rows, 1, "a missing optional filter must fall back to scanning")
	require.EqualValues(t, 250, rows[0])
}

func FuzzBloomDirectory(f *testing.F) {
	dir := []byte(bloomDirectoryTag)
	dir = binary.LittleEndian.AppendUint32(dir, 0)
	dir = binary.LittleEndian.AppendUint32(dir, 123)
	dir = binary.LittleEndian.AppendUint32(dir, 16)
	dir = binary.LittleEndian.AppendUint64(dir, 0)
	dir = binary.LittleEndian.AppendUint32(dir, crc32.Checksum(dir, granuleBloomChecksum))
	f.Add(dir)
	f.Add([]byte("GBP1"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if !validBloomDirectory(data, 123) {
			return
		}
		for entries := data[len(bloomDirectoryTag) : len(data)-4]; len(entries) > 0; entries = entries[bloomDirectoryEntry:] {
			lo, hi, size, offset := decodeBloomPageEntry(entries)
			require.GreaterOrEqual(t, lo, 0)
			require.Greater(t, hi, lo)
			require.LessOrEqual(t, hi, 123)
			require.Positive(t, size)
			require.GreaterOrEqual(t, offset, int64(0))
		}
	})
}

func TestMergeReusesExactGranuleBloom(t *testing.T) {
	t.Parallel()

	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	ctx := t.Context()
	const column = "body"
	e := New(Config{
		Signal: "log", Prefix: "logs",
		Schema:  NewSchema(Column{Name: column, Kind: KindBytes, Codec: chunk.CodecDict, Bloom: BloomFullText}),
		Backend: be, MergeMemoryBytes: -1, MinFreeBytes: -1, MinFreeInodes: -1,
		MergeCompression: compress.AlgorithmZSTD,
		LogMerge: LogMergeConfig{Small: LogMergeTier{
			BodyChunkBytes: 64, BodyBloom: BodyBloomPaged, BloomBudgetPercent: 100,
		}},
	})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })

	var id signal.Series
	for src := range 2 {
		b := Batch{Stream: id.Hash(), Identity: func() signal.Series { return id }, Bytes: make([][][]byte, 1)}
		for i := range 512 {
			b.Ts = append(b.Ts, int64(1+src*512+i))
			v := fmt.Appendf(nil, " value%06d other%06d ", i, i+1)
			b.Bytes[0] = append(b.Bytes[0], append(v, make([]byte, 64-len(v))...))
		}
		_, err := e.AppendBatch(&b, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
	}
	require.Len(t, e.parts, 2)

	src := append([]*part(nil), e.parts...)
	marker := bloom.New(8, 0.01)
	marker.Add([]byte("value000000"))
	marker.Add([]byte("other000001"))
	marker.Add([]byte("inherited"))
	encoded := marker.Encode(nil)
	for i, p := range src {
		key := bloomPagesKey(p.prefix, column)
		w := bloomPagesWriter{backend: be, open: func() (backend.ObjectWriter, error) {
			return backend.CreateObjectDeferred(ctx, be, key)
		}}
		for row := range 512 {
			if i == 0 && row == 0 {
				w.append(1, encoded)
			} else {
				w.append(1, nil)
			}
		}
		require.NoError(t, w.finish(ctx, bloomDirectoryKey(p.prefix, column), 1<<20))
	}
	// An invalid index on the second input must fall back to rebuilding.
	require.NoError(t, be.Write(ctx, bloomDirectoryKey(src[1].prefix, column), []byte("bad")))
	require.NoError(t, e.Merge(ctx, 0))
	require.Len(t, e.parts, 1)

	var page mergeBloomPage
	require.Equal(t, encoded, page.find(ctx, e.parts[0], column, 0, 1))
	rebuilt := page.find(ctx, e.parts[0], column, 512, 513)
	f, _, err := bloom.Decode(rebuilt)
	require.NoError(t, err)
	require.True(t, f.Test([]byte("value000000")))
	require.True(t, f.Test([]byte("other000001")))

	// Spanning two source parts must never copy a filter for a single input.
	h := mergeGranuleBlooms{ctx: ctx, column: column}
	h.append(e.parts[0], 0, 1)
	h.append(src[1], 1, 1)
	require.Nil(t, h.take(2))
}
