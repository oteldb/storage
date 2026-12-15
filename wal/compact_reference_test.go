package wal

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestCompactReferenceBlock(t *testing.T) {
	t.Parallel()

	var compact, canonical bytes.Buffer
	refs := []uint64{1, 1 << 40, math.MaxUint64}
	timestamps := []int64{1000, 1000, 1010}
	values := []float64{1, 2, 3}
	sample := func(i int) (int64, float64) { return timestamps[i], values[i] }
	written, err := NewWriter(&compact).WriteCompactReferences(refs, sample)
	require.NoError(t, err)
	require.True(t, written)
	written, err = NewWriter(&canonical).WritePackedReferences([]signal.SeriesID{{Lo: 1}, {Lo: 2}, {Lo: 3}}, sample)
	require.NoError(t, err)
	require.True(t, written)
	require.Equal(t, 8*len(refs), canonical.Len()-compact.Len())
	require.NoError(t, Replay(compact.Bytes(), Handlers{OnCompactReferences: func(r []uint64, ts []int64, v []float64) error {
		require.Equal(t, refs, r)
		require.Equal(t, timestamps, ts)
		require.Equal(t, values, v)
		return nil
	}}))
	require.ErrorIs(t, Replay(compact.Bytes(), Handlers{}), ErrCorrupt)
	_, err = NewWriter(&compact).WriteCompactReferences([]uint64{0, 1}, sample)
	require.Error(t, err)
}

func FuzzCompactReferenceBlock(f *testing.F) {
	f.Add([]byte{0, 2})
	f.Add([]byte{byte(packedRaw), 2, 1})
	f.Fuzz(func(_ *testing.T, data []byte) {
		_ = dispatchCompactReferences(data, Handlers{OnCompactReferences: func([]uint64, []int64, []float64) error {
			return nil
		}})
	})
}
