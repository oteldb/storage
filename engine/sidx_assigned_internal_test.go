package engine

import (
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
)

func TestAssignedMetricIndexUsesDirectPagedLookup(t *testing.T) {
	t.Parallel()

	for _, mode := range []struct {
		name string
		rows uint32
	}{{"singletons", 1}, {"runs", 3}} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			const n = 2*indexPageEntries + 1
			const prefix = "metrics/assigned-part"
			runs := make([]assignedMetricRun, n)
			ts, values := make([]int64, int(mode.rows)*n), make([]float64, int(mode.rows)*n)
			for i := range runs {
				runs[i] = assignedMetricRun{id: signal.MetricSeriesID(i + 1), rows: mode.rows}
				for j := range int(mode.rows) {
					ts[i*int(mode.rows)+j], values[i*int(mode.rows)+j] = int64(j+1), float64(i)
				}
			}
			runs[n-1].id = signal.MetricCollisionBit
			w := block.NewPartWriter(block.WithAssignedMetricIDs())
			require.NoError(t, w.AddColumn(block.Column{Name: colTs, Kind: block.KindInt64, Int64: ts}))
			require.NoError(t, w.AddColumn(block.Column{Name: colValue, Kind: block.KindFloat64, Float64: values}))
			require.NoError(t, block.WritePart(ctx, be, prefix, w))
			crc, err := writeAssignedSidx(ctx, be, prefix, runs)
			require.NoError(t, err)
			digest, err := block.BindManifest(ctx, be, prefix)
			require.NoError(t, err)
			require.NoError(t, be.Write(ctx, seriesReferenceKey(prefix), encodeSeriesReference(bindOrdinalMetadata(digest, crc))))

			_, err = openPart(ctx, be, prefix, obs.NewNop().Corruption)
			require.ErrorContains(t, err, "assigned-ID engine")
			r, err := block.OpenPart(ctx, be, prefix)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, r.Close()) })
			require.True(t, r.Manifest().RequiresAssignedMetricIDs())
			idx, err := openPrimarySeriesIndex(ctx, be, prefix, r)
			require.NoError(t, err)
			require.True(t, idx.paged.assigned)
			require.NotEmpty(t, idx.paged.fences)
			require.Nil(t, idx.paged.view.Load())
			width := sidxAssignedEntryBytes
			if mode.rows == 1 {
				width = sidxAssignedIDBytes
			}
			require.Equal(t, width, idx.paged.entryWidth())

			for _, i := range []int{0, sparseIndexPageEntries - 1, indexPageEntries, n - 1} {
				id := signal.SeriesID{Lo: uint64(runs[i].id)}
				got, found, err := idx.lookup(ctx, id)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, rowRange{start: i * int(mode.rows), end: (i + 1) * int(mode.rows)}, got)
			}
			_, found, err := idx.lookup(ctx, signal.SeriesID{Hi: 1, Lo: 1})
			require.NoError(t, err)
			require.False(t, found)
			require.NoError(t, be.Delete(ctx, sidxKey(prefix)))
			_, err = openPrimarySeriesIndex(ctx, be, prefix, r)
			require.ErrorIs(t, err, backend.ErrNotExist)
		})
	}
}

func FuzzAssignedMetricIndex(f *testing.F) {
	be := backend.Memory()
	const prefix = "metrics/part"
	_, err := writeAssignedSidx(f.Context(), be, prefix, []assignedMetricRun{{id: 42, rows: 1}, {id: signal.MetricCollisionBit, rows: 3}})
	require.NoError(f, err)
	raw, err := be.Read(f.Context(), sidxKey(prefix))
	require.NoError(f, err)
	f.Add(raw[:len(raw)-4])
	f.Fuzz(func(_ *testing.T, data []byte) {
		raw := binary.BigEndian.AppendUint32(append([]byte(nil), data...), crc32.Checksum(data, sidxCRC))
		entries, n, rows, err := parseSeriesIndex(raw, true)
		if err == nil && raw[4] == sidxAssignedVersion {
			_, _ = assignedRunBounds(entries, n, rows)
		}
	})
}
