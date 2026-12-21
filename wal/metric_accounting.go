package wal

import (
	"math/bits"

	"github.com/oteldb/storage/internal/obs"
)

// AccountMetricRegistration adds the last successfully encoded metric registration to a batch.
func (wr *Writer) AccountMetricRegistration(batch *obs.AssignedWALWrite) {
	batch.Identity += int64(len(wr.payload) - metricSeriesIDLen)
	batch.Binding += metricSeriesIDLen
	batch.RegistrationFraming += int64(len(wr.frame) - len(wr.payload))
	batch.Registrations++
}

// AccountMetricSamples adds the last successfully encoded metric sample frame to a batch.
func (wr *Writer) AccountMetricSamples(batch *obs.AssignedWALWrite, rows int, weighted bool) {
	count := (bits.Len(uint(rows)) + 6) / 7
	values := int64(rows) * 8
	var weights int64
	if weighted {
		weights = values
	}
	batch.SeriesRef += metricSeriesIDLen
	batch.Timestamp += int64(len(wr.payload)-metricSeriesIDLen-count) - values - weights
	batch.Value += values
	batch.Weight += weights
	batch.SampleFraming += int64(len(wr.frame) - len(wr.payload) + count)
	batch.Samples += int64(rows)
	batch.SeriesRuns++
}
