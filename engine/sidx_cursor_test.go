package engine

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
)

func TestSIDXPositionCursor(t *testing.T) {
	t.Parallel()
	const n = indexPageEntries*4 + 3
	for _, cache := range []int64{0, 4096, 2 << 20} {
		t.Run(strconv.FormatInt(cache, 10), func(t *testing.T) {
			t.Parallel()
			be := backend.Memory()
			col := make([]chunk.U128, n)
			for i := range col {
				col[i] = chunk.U128{Lo: uint64((i + 1) * 2)}
			}
			require.NoError(t, be.Write(t.Context(), sidxKey("p"), encodeSeriesIndex(col)))
			count := backendtest.NewByteCounter(be)
			index, ok := openPagedIndex(t.Context(), backend.Cached(count, cache), "p", n, obs.NewNop().Corruption)
			require.True(t, ok)
			count.Reset()
			var c sidxPositionCursor
			idx := partIndex{paged: index}
			for i := range n {
				pos, found, err := c.position(t.Context(), idx, signal.SeriesID{Lo: uint64((i + 1) * 2)})
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, i, pos)
				_, found, err = c.position(t.Context(), idx, signal.SeriesID{Lo: uint64((i+1)*2 + 1)})
				require.NoError(t, err)
				require.False(t, found)
			}
			require.LessOrEqual(t, count.Reads(), int64(5), "at most one read per page despite tiny/absent cache")
			require.LessOrEqual(t, len(c.data), (indexPageEntries+1)*sidxEntryW)
			pos, found, err := c.position(t.Context(), idx, signal.SeriesID{Lo: 2})
			require.NoError(t, err)
			require.True(t, found)
			require.Zero(t, pos)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, _, err = c.position(ctx, idx, signal.SeriesID{Lo: uint64(n * 2)})
			require.ErrorIs(t, err, context.Canceled)
			// A different owner cannot reuse the prior owner's page.
			copyIndex, ok := openPagedIndex(t.Context(), index.be, "p", n, obs.NewNop().Corruption)
			require.True(t, ok)
			_, found, err = c.position(t.Context(), partIndex{paged: copyIndex}, signal.SeriesID{Lo: 2})
			require.NoError(t, err)
			require.True(t, found)
		})
	}
}

func TestSIDXPositionCursorDenseFallback(t *testing.T) {
	t.Parallel()
	idx := partIndex{ids: []signal.SeriesID{{Lo: 2}, {Lo: 4}}}
	var c sidxPositionCursor
	for _, id := range []uint64{1, 2, 3, 4, 5} {
		got, found, err := c.position(t.Context(), idx, signal.SeriesID{Lo: id})
		want, exists, werr := idx.position(t.Context(), signal.SeriesID{Lo: id})
		require.Equal(t, werr, err)
		require.Equal(t, exists, found)
		require.Equal(t, want, got)
	}
	require.Nil(t, c.data)
}

func TestMatchingRangesReusesIndexPage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const n = indexPageEntries*4 + 3
	column := make([]chunk.U128, 2*n)
	for i := range n {
		id := chunk.U128{Lo: uint64((i + 1) * 2)}
		column[2*i], column[2*i+1] = id, id
	}
	files, err := file.New(t.TempDir())
	require.NoError(t, err)
	counter := backendtest.NewSizedByteCounter(files)
	require.NoError(t, counter.Write(ctx, sidxKey("p"), encodeSeriesIndex(column)))
	index, ok := openPagedIndex(ctx, counter, "p", len(column), obs.NewNop().Corruption)
	require.True(t, ok)
	require.NotEmpty(t, index.fences)

	var plan enginePlan
	var ranges []rowRange
	var positions []uint32
	for _, pageStart := range []int{0, indexPageEntries} {
		for i := pageStart; i < pageStart+32; i++ {
			plan.ids = append(plan.ids, signal.SeriesID{Lo: uint64((i + 1) * 2)})
			ranges = append(ranges, rowRange{start: 2 * i, end: 2*i + 2})
			positions = append(positions, uint32(len(plan.ids)-1))
			plan.ids = append(plan.ids, signal.SeriesID{Lo: uint64((i+1)*2 + 1)})
		}
	}
	counter.Reset()
	got, matched, err := plan.matchingRanges(ctx, &part{index: partIndex{paged: index}}, true)
	require.NoError(t, err)
	require.Equal(t, ranges, got)
	require.Equal(t, positions, matched)
	require.Equal(t, int64(2), counter.Reads(), "adjacent probes should read each page once")
}
