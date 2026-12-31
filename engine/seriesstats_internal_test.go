package engine

import (
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestComputeAndRoundTripSeriesStats(t *testing.T) {
	t.Parallel()

	cols := &flushColumns{
		series: []chunk.U128{{Lo: 1}, {Lo: 1}, {Lo: 1}, {Lo: 2}},
		ts:     []int64{1, 2, 3, 9},
		value:  []float64{10, 20, 6, 5},
	}

	ids, stats := computeSeriesStats(cols)
	require.Len(t, ids, 2)

	enc := encodeSeriesStats(ids, stats)
	got, err := decodeSeriesStats(enc)
	require.NoError(t, err)

	assert.Equal(t, SeriesAgg{Count: 3, Rows: 3, Sum: 36, Min: 6, Max: 20}, got[signal.SeriesID{Lo: 1}])
	assert.Equal(t, SeriesAgg{Count: 1, Rows: 1, Sum: 5, Min: 5, Max: 5}, got[signal.SeriesID{Lo: 2}])

	selected, err := decodeSelectedSeriesStats(enc, []signal.SeriesID{{Lo: 2}})
	require.NoError(t, err)
	require.Equal(t, map[signal.SeriesID]SeriesAgg{{Lo: 2}: got[signal.SeriesID{Lo: 2}]}, selected)
}

func TestDecodeSeriesStatsRejectsCorruption(t *testing.T) {
	t.Parallel()

	_, err := decodeSeriesStats([]byte("not a sidecar"))
	require.ErrorIs(t, err, errStatsCorrupt)

	enc := encodeSeriesStats([]chunk.U128{{Lo: 7}}, []SeriesAgg{{Count: 1, Sum: 1, Min: 1, Max: 1}})
	enc[len(enc)-1] ^= 0xff // corrupt the CRC
	_, err = decodeSeriesStats(enc)
	require.ErrorIs(t, err, errStatsCorrupt)
}

func TestSeriesAggMerge(t *testing.T) {
	t.Parallel()

	a := SeriesAgg{Count: 2, Rows: 2, Sum: 30, Min: 10, Max: 20}
	a.merge(SeriesAgg{Count: 1, Rows: 1, Sum: 5, Min: 5, Max: 5})
	assert.Equal(t, SeriesAgg{Count: 3, Rows: 3, Sum: 35, Min: 5, Max: 20}, a)

	a.merge(SeriesAgg{}) // empty is a no-op
	assert.InDelta(t, 3, a.Count, 0)
	assert.Equal(t, int64(3), a.Rows)
}

func TestAggregateIgnoresLegacyStatsWithDuplicateRows(t *testing.T) {
	t.Parallel()
	be := backend.Memory()
	e := New(Config{Backend: be, Prefix: "legacy-stats", AggregateStats: true})
	s := benchSeries(1)
	for i, ts := range []int64{1, 1, 2} {
		ok, err := e.Append(s, ts, float64(10+i))
		require.NoError(t, err)
		require.True(t, ok)
	}
	tctx := t.Context()
	require.NoError(t, e.Flush(tctx))
	require.Len(t, e.parts, 1)
	key := statsKey(e.parts[0].prefix)
	_, err := be.Read(tctx, key)
	require.ErrorIs(t, err, backend.ErrNotExist, "streamed parts with duplicates omit the sidecar")
	legacy := encodeSeriesStats([]chunk.U128{idToU128(s.Hash())}, []SeriesAgg{{
		Rows: 3, Count: 3, Sum: 33, Min: 10, Max: 12,
	}})
	binary.BigEndian.PutUint32(legacy, statsMagicLegacy)
	body := legacy[:len(legacy)-4]
	binary.BigEndian.PutUint32(legacy[len(body):], crc32.Checksum(body, statsCRC))
	require.NoError(t, be.Write(tctx, key, legacy))

	got, err := e.AggregateRange(tctx, fetch.Request{Start: 0, End: 10})
	require.NoError(t, err)
	require.Equal(t, SeriesAgg{Rows: 2, Count: 2, Sum: 23, Min: 11, Max: 12}, got[s.Hash()])
}
