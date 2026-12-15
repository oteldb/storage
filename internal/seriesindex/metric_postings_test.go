package seriesindex

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestAssignedMetricPostingsReturnTheCollisionID(t *testing.T) {
	t.Parallel()

	const primary signal.MetricSeriesID = 71
	descriptor := func(host string) []byte {
		s := signal.Series{
			Attributes: signal.NewAttributes(
				signal.KeyValue{Key: []byte("instance"), Value: signal.StringValue([]byte(host))},
				signal.KeyValue{Key: []byte("status"), Value: signal.IntValue(200)},
			),
		}
		return s.AppendHashInput(nil)
	}
	first, second := descriptor("one"), descriptor("two")
	rows := []MetricIdentity{{ID: primary, Descriptor: first}, {ID: signal.MetricCollisionBit, Descriptor: second}}
	var data bytes.Buffer
	require.NoError(t, writeMetricRun(&data, rows, func([]byte) signal.MetricSeriesID { return primary }, true))
	be := backend.Memory()
	require.NoError(t, be.Write(t.Context(), "run", data.Bytes()))
	dict, err := OpenMetricDictionary(t.Context(), be, "run")
	require.NoError(t, err)

	matches, err := dict.Resolve(t.Context(), []fetch.Matcher{
		{Name: []byte("instance"), Match: func(v signal.Value) bool { return string(v.Str()) == "two" }},
		{Name: []byte("status"), Match: func(v signal.Value) bool { return v.Int() == 200 }},
	})
	require.NoError(t, err)
	require.True(t, matches.Next())
	require.Equal(t, rows[1], matches.At())
	require.False(t, matches.Next())
	require.NoError(t, matches.Err())
	require.NoError(t, matches.Close())

	all, err := dict.Resolve(t.Context(), nil)
	require.NoError(t, err)
	for _, row := range rows {
		require.True(t, all.Next())
		require.Equal(t, row, all.At())
	}
	require.False(t, all.Next())
	require.NoError(t, all.Err())
	require.NoError(t, all.Close())

	reader := dict.Reader(t.Context())
	id, found, err := reader.lookup(primary, second)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, rows[1].ID, id)
	var visited []signal.MetricSeriesID
	require.NoError(t, reader.Visit(func(entry MetricIdentity) error {
		visited = append(visited, entry.ID)
		return nil
	}))
	require.Equal(t, []signal.MetricSeriesID{primary, signal.MetricCollisionBit}, visited)
}

func TestAssignedMetricPostingsRejectOpaqueDescriptors(t *testing.T) {
	t.Parallel()

	raw := []byte{0xff}
	var data bytes.Buffer
	require.ErrorContains(t, WriteIndexedMetricDictionary(&data, []MetricIdentity{
		{ID: signal.MetricFingerprint(raw), Descriptor: raw},
	}), "invalid metric descriptor")
}

func FuzzIndexedMetricDictionary(f *testing.F) {
	f.Add([]byte("one"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, value []byte) {
		if len(value) > 4<<10 {
			return
		}
		s := signal.Series{
			Attributes: signal.NewAttributes(signal.KeyValue{
				Key: []byte("instance"), Value: signal.StringValue(value),
			}),
		}
		descriptor := s.AppendHashInput(nil)
		want := MetricIdentity{ID: signal.MetricFingerprint(descriptor), Descriptor: descriptor}
		var data bytes.Buffer
		require.NoError(t, WriteIndexedMetricDictionary(&data, []MetricIdentity{want}))
		be := backend.Memory()
		require.NoError(t, be.Write(t.Context(), "run", data.Bytes()))
		dict, err := OpenMetricDictionary(t.Context(), be, "run")
		require.NoError(t, err)
		matches, err := dict.Resolve(t.Context(), []fetch.Matcher{{
			Name: []byte("instance"),
			Match: func(v signal.Value) bool {
				return bytes.Equal(v.Str(), value)
			},
		}})
		require.NoError(t, err)
		defer func() { require.NoError(t, matches.Close()) }()
		require.True(t, matches.Next())
		require.Equal(t, want, matches.At())
		require.False(t, matches.Next())
		require.NoError(t, matches.Err())
	})
}
