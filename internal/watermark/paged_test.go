package watermark

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/signal"
)

func writeOrdinalTest(tb testing.TB, ctx context.Context, b backend.Backend, values []int64, paged bool) []byte {
	tb.Helper()
	w, err := OpenOrdinalWriter(ctx, b, "smax", paged)
	require.NoError(tb, err)
	defer w.Abort()
	for _, v := range values {
		require.NoError(tb, w.Append(ctx, v))
	}
	require.NoError(tb, w.Commit(ctx, [32]byte{1}, len(values)))
	raw, err := b.Read(ctx, "smax")
	require.NoError(tb, err)
	return raw
}

func TestPackedOrdinalRoundTrip(t *testing.T) {
	t.Parallel()
	values := make([]int64, ordinalPageRows*4+3)
	for i := range values {
		switch i / ordinalPageRows {
		case 0:
			values[i] = -10
		case 1:
			values[i] = int64(i) - 4_000_000
		case 2:
			values[i] = math.MinInt64
			if i%2 != 0 {
				values[i] = math.MaxInt64
			}
		case 3:
			values[i] = int64(i%5)*ordinalScale - 19
		default:
			values[i] = 7
		}
	}
	binding := [32]byte{1}
	for _, tc := range []struct {
		name  string
		paged bool
	}{{"legacy", false}, {"paged", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			raw := writeOrdinalTest(t, t.Context(), be, values, tc.paged)
			if tc.paged {
				require.Less(t, len(raw), len(values)*8)
				require.Equal(t, append([]byte("prefix"), raw...),
					AppendPagedOrdinal([]byte("prefix"), values, binding))
				start, err := ordinalDirectoryStart(int64(len(raw)), len(values))
				require.NoError(t, err)
				dir := raw[4+int(start):]
				require.False(t, readOrdinalPage(dir[ordinalPageEntry:]).scaled)
				page := readOrdinalPage(dir[3*ordinalPageEntry:])
				require.True(t, page.scaled)
				require.Equal(t, 1, page.width)
			}
			r, err := OpenBoundReader(t.Context(), be, "smax", len(values), binding)
			require.NoError(t, err)
			require.True(t, r.Ordinal())
			cursor := r.Cursor(t.Context())
			for _, i := range []int{0, 513, 1025, 1537, len(values) - 1, 511, 512, 1024, 0} {
				got, ok, err := r.LookupSeries(t.Context(), signal.SeriesID{}, i)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, values[i], got)
				entry, err := cursor.AtSeries(i, signal.SeriesID{Lo: 4})
				require.NoError(t, err)
				require.Equal(t, Entry{ID: signal.SeriesID{Lo: 4}, Max: values[i]}, entry)
			}
			var decoded []int64
			require.NoError(t, VisitOrdinal(raw, binding, len(values), func(v int64) bool {
				decoded = append(decoded, v)
				return true
			}))
			require.Equal(t, values, decoded)
			_, err = OpenBoundReader(t.Context(), be, "smax", len(values), [32]byte{2})
			require.ErrorIs(t, err, ErrCorrupt)
			if tc.paged {
				// Corrupt the page width while retaining a valid object checksum.
				raw[len(raw)-45] = 9
				binary.BigEndian.PutUint32(raw[len(raw)-4:], crc32.Checksum(raw[:len(raw)-4], crcTable))
				require.NoError(t, be.Write(t.Context(), "smax", raw))
				_, err = OpenBoundReader(t.Context(), be, "smax", len(values), binding)
				require.ErrorIs(t, err, ErrCorrupt)
			}
		})
	}
}

func TestPackedOrdinalDirectoryCanStayOnDisk(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	w, err := OpenOrdinalWriter(ctx, be, "smax", true)
	require.NoError(t, err)
	defer w.Abort()
	const rows = (maxOrdinalDirectoryCache/ordinalPageEntry)*ordinalPageRows + 2
	for i := range rows {
		v := int64(i / ordinalPageRows)
		if i == rows-1 {
			v++
		}
		require.NoError(t, w.Append(ctx, v))
	}
	binding := [32]byte{1}
	require.NoError(t, w.Commit(ctx, binding, rows))
	r, err := OpenBoundReader(ctx, be, "smax", rows, binding)
	require.NoError(t, err)
	require.Nil(t, r.directory)
	cursor := r.Cursor(ctx)
	for _, i := range []int{rows - 1, 0, ordinalPageRows + 3} {
		entry, err := cursor.AtSeries(i, signal.SeriesID{})
		require.NoError(t, err)
		want := int64(i / ordinalPageRows)
		if i == rows-1 {
			want++
		}
		require.Equal(t, want, entry.Max)
	}
}

func FuzzVisitOrdinal(f *testing.F) {
	raw := writeOrdinalTest(f, context.Background(), backend.Memory(), []int64{5, 5, 45, math.MinInt64}, true)
	f.Add(raw, 4)
	f.Add(writeOrdinalTest(f, context.Background(), backend.Memory(), []int64{-30, ordinalScale - 30, 2*ordinalScale - 30}, true), 3)
	f.Fuzz(func(t *testing.T, data []byte, count int) {
		if count < 0 || count > 4096 || len(data) > 64<<10 {
			return
		}
		seen := 0
		err := VisitOrdinal(data, [32]byte{1}, count, func(int64) bool { seen++; return true })
		if err == nil {
			require.Equal(t, count, seen)
		}
	})
}

func TestReadLegacyPagedOrdinal(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	values := []int64{-1, 10, 20}
	raw := writeOrdinalTest(t, ctx, be, values, true)
	// These nanosecond-only pages also fit under the legacy format tag.
	binary.BigEndian.PutUint32(raw, PagedOrdinalMagic)
	binary.BigEndian.PutUint32(raw[len(raw)-4:], crc32.Checksum(raw[:len(raw)-4], crcTable))
	require.NoError(t, be.Write(ctx, "smax", raw))
	binding := [32]byte{1}
	reader, err := OpenBoundReader(ctx, be, "smax", len(values), binding)
	require.NoError(t, err)
	cursor := reader.Cursor(ctx)
	for i, want := range values {
		entry, err := cursor.AtSeries(i, signal.SeriesID{})
		require.NoError(t, err)
		require.Equal(t, want, entry.Max)
	}
}

func FuzzAppendPagedOrdinal(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{25, 30, 0, 0, 0, 0, 0, 0, 11})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 16<<10 {
			return
		}
		values := make([]int64, len(data)/8)
		for i := range values {
			values[i] = int64(binary.BigEndian.Uint64(data[i*8:]))
		}
		binding := [32]byte{1}
		raw := AppendPagedOrdinal(nil, values, binding)
		require.LessOrEqual(t, int64(len(raw)), pagedOrdinalEncodedBound(len(values)))
		i := 0
		err := VisitOrdinal(raw, binding, len(values), func(v int64) bool {
			require.Less(t, i, len(values))
			require.Equal(t, values[i], v)
			i++
			return true
		})
		require.NoError(t, err)
		require.Equal(t, len(values), i)
	})
}
