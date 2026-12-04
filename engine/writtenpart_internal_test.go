package engine

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/signal"
)

type writtenPartProbe struct {
	*file.File

	manifestReads, wholeIndexReads, indexOpens int
}

func (b *writtenPartProbe) Read(ctx context.Context, key string) ([]byte, error) {
	switch key {
	case "written/manifest":
		b.manifestReads++
	case "written/sidx":
		b.wholeIndexReads++
	}
	return b.File.Read(ctx, key)
}

func (b *writtenPartProbe) OpenReader(ctx context.Context, key string) (backend.ObjectReader, bool, error) {
	if key == "written/sidx" {
		b.indexOpens++
	}
	return b.File.OpenReader(ctx, key)
}

func TestWrittenSamplePartMatchesDiskOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		rows  int
		paged bool
	}{
		{name: "small", rows: 2},
		{name: "paged", rows: indexPageEntries*2 + 1, paged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			files, err := file.New(t.TempDir())
			require.NoError(t, err)
			b := &writtenPartProbe{File: files}
			e := separateCatalogEngine(b)
			t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
			w, err := newPartStreamWriterMode(ctx, e, "written", compressProfile{}, 0, false, false, nil, true)
			require.NoError(t, err)
			defer w.abort()
			w.buildScratch = &block.StreamBuildScratch{}
			for i := range tc.rows {
				require.NoError(t, w.appendSeries(chunk.U128{Hi: 1, Lo: uint64(i)}, []int64{1}, []float64{2}, nil, 3))
			}
			require.NoError(t, w.writeSamplePart(ctx))
			require.NoError(t, w.writeSeriesSidecars(ctx))
			require.NoError(t, w.writeSeriesReference(ctx))
			require.NoError(t, files.SyncPrefix(ctx, w.prefix))
			got, err := w.openSamplePart(ctx)
			require.NoError(t, err)
			t.Cleanup(got.closeReaders)
			require.Zero(t, b.manifestReads)
			if tc.paged {
				require.Zero(t, b.wholeIndexReads)
				require.Equal(t, 1, b.indexOpens)
				require.Nil(t, got.index.paged.view.Load())
			} else {
				require.Equal(t, 1, b.wholeIndexReads)
			}
			reopened, err := openPart(ctx, files, w.prefix, nil)
			require.NoError(t, err)
			t.Cleanup(reopened.closeReaders)
			require.Equal(t, reopened.reader.Manifest(), got.reader.Manifest())
			require.Equal(t, reopened.reader.ManifestDigest(), got.reader.ManifestDigest())
			require.Equal(t, reopened.index.paged.fences, got.index.paged.fences)
			require.Equal(t, reopened.index.paged.maxRows, got.index.paged.maxRows)
			require.Equal(t, reopened.index.paged.offset, got.index.paged.offset)
			require.Equal(t, reopened.index.paged.crc, got.index.paged.crc)
			for _, i := range []int{0, tc.rows / 2, tc.rows - 1} {
				id := signal.SeriesID{Hi: 1, Lo: uint64(i)}
				rng, ok, err := got.index.paged.lookupPage(ctx, id, sparseIndexPageEntries)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, rowRange{start: i, end: i + 1}, rng)
			}
			if tc.paged {
				data, err := files.Read(ctx, sidxKey(w.prefix))
				require.NoError(t, err)
				body := data[:len(data)-4]
				body[len(body)-1] ^= 1
				binary.BigEndian.PutUint32(data[len(body):], crc32.Checksum(body, sidxCRC))
				require.NoError(t, files.Write(ctx, sidxKey(w.prefix), data))
				_, err = w.openWrittenSampleIndex(ctx, b, got.reader)
				require.ErrorIs(t, err, block.ErrCorrupt)
			}
		})
	}
}
