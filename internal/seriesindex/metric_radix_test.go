package seriesindex

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestMetricRadixDictionaryLookup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var data bytes.Buffer
	w := NewTableWriter(&data)
	w.limit = 128
	w.flags = metricDictionaryFlag
	const alias = signal.MetricCollisionBit + 1
	require.NoError(t, w.Append(binary.BigEndian.AppendUint64(appendMetricDictionaryKey(nil, 'a', 5), uint64(alias)), nil))
	for i := signal.MetricSeriesID(1); i <= 30; i++ {
		require.NoError(t, w.Append(appendMetricDictionaryKey(nil, 'i', i*5), []byte{byte(i)}))
	}
	require.NoError(t, w.Append(appendMetricDictionaryKey(nil, 'i', alias), []byte("alias")))
	require.NoError(t, w.Append([]byte("next section"), nil))
	require.NoError(t, w.Finish())
	be := backend.Memory()
	require.NoError(t, be.Write(ctx, "run", data.Bytes()))

	d, err := OpenMetricDictionary(ctx, be, "run")
	require.NoError(t, err)
	ordinary := d.Reader(ctx)
	ready, err := d.PrepareRadix(readbudget.With(ctx, readbudget.New(1)))
	require.NoError(t, err)
	require.False(t, ready)
	ready, err = d.PrepareRadix(ctx)
	require.NoError(t, err)
	require.True(t, ready)
	indexed := d.Reader(ctx)
	for _, id := range []signal.MetricSeriesID{0, 5, 6, 25, 150, 265, alias, alias + 1, 10, 5} {
		want, found, err := ordinary.Descriptor(id)
		require.NoError(t, err)
		got, present, err := indexed.Descriptor(id)
		require.NoError(t, err)
		require.Equal(t, found, present)
		require.Equal(t, want, got)
	}
	for _, tc := range []struct {
		raw      string
		resolved signal.MetricSeriesID
	}{{"alias", alias}, {"different identity", 0}, {"\x01", 5}} {
		id, occupied, err := indexed.Probe(5, []byte(tc.raw))
		require.NoError(t, err)
		require.True(t, occupied)
		require.Equal(t, tc.resolved, id)
	}
}

func TestMetricRadixRejectsCorruptFence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var data bytes.Buffer
	w := NewTableWriter(&data)
	w.flags = metricDictionaryFlag
	require.NoError(t, w.Append(appendMetricDictionaryKey(nil, 'i', 1), []byte("descriptor")))
	require.NoError(t, w.Finish())
	be := backend.Memory()
	require.NoError(t, be.Write(ctx, "run", data.Bytes()))
	d, err := OpenMetricDictionary(ctx, be, "run")
	require.NoError(t, err)
	offset := binary.BigEndian.Uint64(data.Bytes()[d.table.dir:])
	data.Bytes()[offset] ^= 1
	require.NoError(t, be.Write(ctx, "bad", data.Bytes()))
	bad, err := OpenMetricDictionary(ctx, be, "bad")
	require.NoError(t, err)
	ready, err := bad.PrepareRadix(ctx)
	require.ErrorIs(t, err, ErrCorrupt)
	require.False(t, ready)
}
