package wal

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
)

func TestAssignedMetricWALAccounting(t *testing.T) {
	t.Parallel()
	for _, weighted := range []bool{false, true} {
		var output bytes.Buffer
		writer := NewWriter(&output)
		var write obs.AssignedWALWrite
		series := signal.Series{Attributes: signal.NewAttributes(signal.KeyValue{
			Key: []byte("name"), Value: signal.StringValue(bytes.Repeat([]byte("x"), 256)),
		})}
		raw := series.AppendHashInput(nil)
		id := signal.MetricFingerprint(raw)
		require.NoError(t, writer.WriteMetricRegistration(id, series))
		writer.AccountMetricRegistration(&write)
		timestamps := []int64{-5, 0, 1000000000, 1797670000000000000}
		var weights []float64
		if weighted {
			weights = []float64{1, 2, 1, 3}
		}
		require.NoError(t, writer.WriteMetricSamples(id, timestamps, []float64{1, 2, 3, 4}, weights))
		writer.AccountMetricSamples(&write, len(timestamps), weighted)
		var encodedTimestamps []byte
		for _, ts := range timestamps {
			encodedTimestamps = binary.AppendVarint(encodedTimestamps, ts)
		}
		require.EqualValues(t, len(raw), write.Identity)
		require.EqualValues(t, 8, write.Binding)
		require.EqualValues(t, 7, write.RegistrationFraming, "two frame length bytes, tag, and CRC")
		require.EqualValues(t, 8, write.SeriesRef)
		require.EqualValues(t, len(encodedTimestamps), write.Timestamp)
		require.EqualValues(t, 4*8, write.Value)
		require.EqualValues(t, len(weights)*8, write.Weight)
		require.EqualValues(t, 7, write.SampleFraming, "frame overhead and one series-run count byte")
		require.EqualValues(t, output.Len(), write.Identity+write.Binding+write.RegistrationFraming+
			write.SeriesRef+write.Timestamp+write.Value+write.Weight+write.SampleFraming)
	}
}
