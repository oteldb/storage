package wal

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestAssignedMetricRecords(t *testing.T) {
	t.Parallel()

	var data bytes.Buffer
	writer := NewWriter(&data)
	series := signal.Series{Scope: signal.Scope{Name: []byte("metric-scope")}}
	id := signal.MetricFingerprint(series.AppendHashInput(nil))
	require.NoError(t, writer.WriteMetricRegistration(id, series))
	require.NoError(t, writer.WriteMetricSamples(id, []int64{100, 101}, []float64{1, 2}, nil))
	require.NoError(t, writer.WriteMetricSamples(id, []int64{102}, []float64{3}, []float64{2}))
	require.ErrorIs(t, Replay(data.Bytes(), Handlers{}), ErrCorrupt)

	var calls int
	h := Handlers{
		OnMetricRegistration: func(got signal.MetricSeriesID, descriptor signal.Series) error {
			require.Equal(t, id, got)
			require.True(t, series.Equal(descriptor))
			calls++
			return nil
		},
		OnMetricSamples: func(got signal.MetricSeriesID, ts []int64, values, weights []float64) error {
			require.Equal(t, id, got)
			require.Positive(t, calls)
			if calls == 1 {
				require.Equal(t, []int64{100, 101}, ts)
				require.Equal(t, []float64{1, 2}, values)
				require.Nil(t, weights)
			} else {
				require.Equal(t, []int64{102}, ts)
				require.Equal(t, []float64{3}, values)
				require.Equal(t, []float64{2}, weights)
			}
			calls++
			return nil
		},
	}
	require.NoError(t, Replay(data.Bytes(), h))
	require.Equal(t, 3, calls)
	h.OnMetricSamples = func(signal.MetricSeriesID, []int64, []float64, []float64) error { return nil }
	require.ErrorIs(t, Replay(data.Bytes()[:data.Len()-1], h), ErrCorrupt)
	require.Error(t, writer.WriteMetricRegistration(0, series))
	require.Error(t, writer.WriteMetricSamples(id, []int64{100}, nil, nil))
	require.Error(t, writer.WriteMetricSamples(id, []int64{100}, []float64{1}, []float64{}))
}

func FuzzAssignedMetricRecord(f *testing.F) {
	var data bytes.Buffer
	writer := NewWriter(&data)
	id := signal.MetricSeriesID(1)
	require.NoError(f, writer.WriteMetricSamples(id, []int64{-1, 100}, []float64{1, 2}, nil))
	tag, payload, _, err := readFrame(data.Bytes())
	require.NoError(f, err)
	f.Add(tag, payload)
	f.Add(recordMetricRegistration, []byte{0})
	f.Fuzz(func(_ *testing.T, tag byte, data []byte) {
		if tag != recordMetricRegistration && tag != recordMetricSamples && tag != recordMetricSamplesSF {
			return
		}
		_ = Replay(appendFrame(nil, tag, data), Handlers{
			OnMetricRegistration: func(signal.MetricSeriesID, signal.Series) error { return nil },
			OnMetricSamples:      func(signal.MetricSeriesID, []int64, []float64, []float64) error { return nil },
		})
	})
}
