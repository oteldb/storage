package recordengine

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
)

func TestWrittenRecordKeyFooterRejectsInvalidKeys(t *testing.T) {
	t.Parallel()
	b := backend.Memory()
	err := writeRecordKeyFooter(t.Context(), b, "part", [][]byte{[]byte(""), []byte("valid")})
	require.ErrorIs(t, err, ErrCorruptKeys)
	_, err = b.Read(t.Context(), recordKeysKey("part"))
	require.ErrorIs(t, err, backend.ErrNotExist)
}

type writtenPartReadProbe struct {
	*file.File

	readbacks atomic.Int64
}

func (b *writtenPartReadProbe) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "/manifest") || strings.HasSuffix(key, "/c/0") ||
		strings.HasSuffix(key, "/keys.bin") || strings.Contains(key, "/bloom-") {
		b.readbacks.Add(1)
	}
	return b.File.Read(ctx, key)
}

func TestRecordWriterHandoffMatchesDisk(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	disk, err := file.New(t.TempDir())
	require.NoError(t, err)
	probe := &writtenPartReadProbe{File: disk}
	e := benchMergeEngine(t, probe, 2, 256)
	defer e.closePartReadersLocked()
	require.Zero(t, probe.readbacks.Load(), "flush must use its completed metadata")
	require.Len(t, e.parts, 2)
	check := func(p *part) {
		fresh, err := openPart(ctx, disk, p.schema, p.prefix, nil)
		require.NoError(t, err)
		defer fresh.closeReaders()
		require.Equal(t, fresh.reader.Manifest(), p.reader.Manifest())
		require.Equal(t, fresh.reader.ManifestDigest(), p.reader.ManifestDigest())
		require.Equal(t, fresh.ranges, p.ranges)
		require.Equal(t, fresh.recordKeys, p.recordKeys)
		require.Equal(t, fresh.rawBytes, p.rawBytes)
		require.Equal(t, fresh.diskBytes, p.diskBytes)
		require.Len(t, p.blooms, len(fresh.blooms))
		for field, filter := range fresh.blooms {
			require.Equal(t, filter.Encode(nil), p.blooms[field].Encode(nil))
		}
	}
	for _, p := range e.parts {
		check(p)
	}
	merged, err := e.compactParts(ctx, e.parts, minInt64, 0, nil)
	require.NoError(t, err)
	require.Len(t, merged, 1)
	t.Cleanup(merged[0].closeReaders)
	require.Zero(t, probe.readbacks.Load(), "a merge that fits the handoff budget must use its completed metadata")
	check(merged[0])
}

func TestRecordWriterHandoffFallsBack(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		eof   bool
		limit int64
	}{
		{name: "before eof", limit: 8 << 20},
		{name: "budget exhausted", eof: true, limit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			disk, err := file.New(t.TempDir())
			require.NoError(t, err)
			e := New(Config{Schema: NewSchema(), Backend: disk, Prefix: "fallback"})
			w, err := newRecordPartStreamWriter(ctx, e, nil, nil)
			require.NoError(t, err)
			defer w.abort()
			require.NoError(t, w.appendRows(chunk.U128{Lo: 1}, []int64{1, 2}))
			outputs := recordMergeOutputs{eof: tc.eof, handoffLimit: tc.limit}
			require.NoError(t, outputs.finish(ctx, w))
			require.Len(t, outputs.sealed, 1)
			require.Nil(t, outputs.sealed[0].part)
			require.Zero(t, outputs.handoffBytes)
			opened, err := e.openSealed(ctx, outputs.sealed, &mergeGrant{})
			require.NoError(t, err)
			require.Len(t, opened, 1)
			defer opened[0].closeReaders()
			require.Len(t, opened[0].ranges, 1)
			require.Equal(t, rowRange{start: 0, end: 2}, opened[0].ranges[0].rowRange)
		})
	}
}
