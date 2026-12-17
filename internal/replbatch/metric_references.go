package replbatch

import (
	"encoding/binary"

	"github.com/go-faster/errors"
)

// ErrReferencesUnavailable reports a compact payload rejected before any application.
var ErrReferencesUnavailable = errors.New("replica: compact metric references unavailable")

// MetricReferences identifies the dictionary for a compact replication payload.
type MetricReferences struct {
	Root   string
	Digest [32]byte
	First  uint64
	Count  uint32
	Frames []byte
}

// AppendBinary appends the compact replication envelope.
func (r MetricReferences) AppendBinary(dst []byte) []byte {
	dst = append(dst, 1)
	dst = binary.AppendUvarint(dst, uint64(len(r.Root)))
	dst = append(dst, r.Root...)
	dst = append(dst, r.Digest[:]...)
	dst = binary.BigEndian.AppendUint64(dst, r.First)
	dst = binary.BigEndian.AppendUint32(dst, r.Count)
	return append(dst, r.Frames...)
}

// DecodeMetricReferences checks the envelope and borrows its frames from data.
func DecodeMetricReferences(data []byte) (MetricReferences, error) {
	var r MetricReferences
	if len(data) == 0 || data[0] != 1 {
		return r, errors.New("replica: unsupported metric reference envelope")
	}
	size, n := binary.Uvarint(data[1:])
	if n <= 0 || size == 0 || size > uint64(len(data)-1-n) {
		return r, errors.New("replica: invalid reference dictionary key")
	}
	data = data[1+n:]
	dictionary := data[size:]
	if len(dictionary) <= 44 {
		return r, errors.New("replica: missing dictionary binding or reference frames")
	}
	r.Root = string(data[:size])
	r.Digest = [32]byte(dictionary[:32])
	r.First = binary.BigEndian.Uint64(dictionary[32:])
	r.Count = binary.BigEndian.Uint32(dictionary[40:])
	r.Frames = dictionary[44:]
	if r.First == 0 || r.Count == 0 {
		return MetricReferences{}, errors.New("replica: invalid reference dictionary range")
	}
	return r, nil
}
