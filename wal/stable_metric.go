package wal

import (
	"encoding/binary"
	"io"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

const metricSeriesIDLen = 8

// WriteMetricRegistration records an assigned ID and canonical descriptor.
// The owner must fence older readers before writing this record type.
func (wr *Writer) WriteMetricRegistration(id signal.MetricSeriesID, series signal.Series) error {
	wr.payload = series.AppendHashInput(binary.BigEndian.AppendUint64(wr.payload[:0], uint64(id)))
	if !matchesMetricFingerprint(id, wr.payload[metricSeriesIDLen:]) {
		return errors.New("wal: invalid metric registration ID")
	}
	return wr.writeMetricFrame(recordMetricRegistration)
}

// WriteMetricSamples writes samples addressed by an assigned metric ID.
// The writer must log new registrations before emitting samples that reference them.
func (wr *Writer) WriteMetricSamples(id signal.MetricSeriesID, ts []int64, values, weights []float64) error {
	if id == 0 || len(ts) == 0 || len(ts) != len(values) || weights != nil && len(weights) != len(ts) {
		return errors.New("wal: invalid assigned metric samples")
	}
	prefix := binary.BigEndian.AppendUint64(wr.payload[:0], uint64(id))
	if weights == nil {
		wr.payload = appendSamples(prefix, ts, values)
		return wr.writeMetricFrame(recordMetricSamples)
	}
	wr.payload = appendSamplesSF(prefix, ts, values, weights)
	return wr.writeMetricFrame(recordMetricSamplesSF)
}

func (wr *Writer) writeMetricFrame(tag byte) error {
	wr.frame = appendFrame(wr.frame[:0], tag, wr.payload)
	n, err := wr.w.Write(wr.frame)
	if err != nil {
		return errors.Wrap(err, "write assigned metric record")
	}
	if n != len(wr.frame) {
		return errors.Wrap(io.ErrShortWrite, "write assigned metric record")
	}
	return nil
}

func matchesMetricFingerprint(id signal.MetricSeriesID, raw []byte) bool {
	return id >= signal.MetricCollisionBit || id == signal.MetricFingerprint(raw)
}

func dispatchMetricRegistration(data []byte, h Handlers) error {
	if h.OnMetricRegistration == nil {
		return errors.Wrap(ErrCorrupt, "unsupported metric registration")
	}
	id, descriptor, err := splitMetricRecord(data)
	if err != nil {
		return decodeError{err}
	}
	series, n, err := signal.DecodeSeries(descriptor)
	if err != nil || n != len(descriptor) || !matchesMetricFingerprint(id, descriptor) {
		return decodeError{errors.Wrap(ErrCorrupt, "invalid assigned metric descriptor")}
	}
	return h.OnMetricRegistration(id, series)
}

func dispatchMetricSamples(data []byte, weighted bool, h Handlers) error {
	if h.OnMetricSamples == nil {
		return errors.Wrap(ErrCorrupt, "unsupported assigned metric samples")
	}
	id, payload, err := splitMetricRecord(data)
	if err != nil {
		return decodeError{err}
	}
	if weighted {
		ts, values, weights, err := parseSampleRowsSF(payload)
		if err != nil {
			return decodeError{err}
		}
		return h.OnMetricSamples(id, ts, values, weights)
	}
	ts, values, err := parseSampleRows(payload)
	if err != nil {
		return decodeError{err}
	}
	return h.OnMetricSamples(id, ts, values, nil)
}

func splitMetricRecord(data []byte) (signal.MetricSeriesID, []byte, error) {
	if len(data) <= metricSeriesIDLen {
		return 0, nil, errors.Wrap(ErrCorrupt, "short assigned metric record")
	}
	id := signal.MetricSeriesID(binary.BigEndian.Uint64(data))
	if id == 0 {
		return 0, nil, errors.Wrap(ErrCorrupt, "zero metric ID")
	}
	return id, data[metricSeriesIDLen:], nil
}
