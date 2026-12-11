package wal

import (
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

// WriteCounterStart writes an optional primary-write hint before its sample frame.
// The primary logs accepted zeros as ordinary samples, so replicas do not apply the hint.
func (wr *Writer) WriteCounterStart(id signal.SeriesID, start, timestamp int64) error {
	wr.payload = binary.AppendVarint(id.AppendBinary(wr.payload[:0]), start)
	wr.payload = binary.AppendVarint(wr.payload, timestamp)
	wr.frame = appendFrame(wr.frame[:0], recordCounterStart, wr.payload)
	if _, err := wr.w.Write(wr.frame); err != nil {
		return errors.Wrap(err, "write counter start hint")
	}
	return nil
}

func parseCounterStart(payload []byte) (id signal.SeriesID, start, timestamp int64, err error) {
	if len(payload) < seriesIDLen {
		return id, 0, 0, errors.Wrap(ErrCorrupt, "counter start hint missing series ID")
	}
	id = signal.SeriesID{Hi: binary.BigEndian.Uint64(payload[:8]), Lo: binary.BigEndian.Uint64(payload[8:seriesIDLen])}
	rest := payload[seriesIDLen:]
	start, n := binary.Varint(rest)
	if n <= 0 {
		return id, 0, 0, errors.Wrap(ErrCorrupt, "invalid counter start timestamp")
	}
	rest = rest[n:]
	timestamp, n = binary.Varint(rest)
	if n <= 0 || n != len(rest) || start <= 0 || start >= timestamp {
		return id, 0, 0, errors.Wrap(ErrCorrupt, "invalid counter sample timestamp")
	}
	return id, start, timestamp, nil
}
