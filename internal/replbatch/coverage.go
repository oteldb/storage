package replbatch

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/partid"
)

const (
	// CoverageObject is a flush proof stored beside one of the published parts.
	CoverageObject = "replica-coverage"
	// MaxCoverageParts bounds the part group named by one proof.
	MaxCoverageParts = 64
	// MaxCoverageBatches bounds the payload witnesses per flush.
	MaxCoverageBatches = 2048
	// MaxCoverageBytes bounds one proof read.
	MaxCoverageBytes = 96 << 10
)

// Span covers a sequence interval from a single primary incarnation.
type Span struct {
	Stream            partid.ID
	Term, First, Last uint64
}

// Valid reports whether the interval identifies accepted batches.
func (s Span) Valid() bool {
	return s.Term != 0 && s.First != 0 && s.Last >= s.First && s.Stream != (partid.ID{})
}

// SameStream reports whether the tag belongs to this interval's stream.
func (s Span) SameStream(tag Tag) bool { return s.Term == tag.Term && s.Stream == tag.Stream }

// Part binds coverage to the manifest of a specific flush output.
type Part struct {
	Prefix string
	Digest [32]byte
}

// Coverage proves an interval is represented by all of the named flush outputs.
type Coverage struct {
	Span    Span
	Parts   []Part
	Batches [][sha256.Size]byte
}

var coverageCRC = crc32.MakeTable(crc32.Castagnoli)

// Proves checks exact stream, sequence and accepted payload equality.
func (c Coverage) Proves(tag Tag, digest [sha256.Size]byte) bool {
	if !c.Span.SameStream(tag) || tag.Sequence < c.Span.First || tag.Sequence > c.Span.Last {
		return false
	}
	i := tag.Sequence - c.Span.First
	return i < uint64(len(c.Batches)) && c.Batches[i] == digest
}

// Marshal encodes a checksummed coverage proof.
func (c Coverage) Marshal() ([]byte, error) {
	if !c.Span.Valid() || len(c.Parts) == 0 || len(c.Parts) > MaxCoverageParts ||
		len(c.Batches) == 0 || len(c.Batches) > MaxCoverageBatches ||
		c.Span.Last-c.Span.First != uint64(len(c.Batches)-1) {
		return nil, errors.New("invalid replica coverage")
	}
	data := append([]byte{2}, c.Span.Stream[:]...)
	data = binary.AppendUvarint(data, c.Span.Term)
	data = binary.AppendUvarint(data, c.Span.First)
	data = binary.AppendUvarint(data, c.Span.Last)
	data = binary.AppendUvarint(data, uint64(len(c.Parts)))
	for _, part := range c.Parts {
		data = binary.AppendUvarint(data, uint64(len(part.Prefix)))
		if part.Prefix == "" || len(part.Prefix) > MaxCoverageBytes-len(data)-len(part.Digest)-4-len(c.Batches)*sha256.Size {
			return nil, errors.New("invalid replica coverage part prefix")
		}
		data = append(data, part.Prefix...)
		data = append(data, part.Digest[:]...)
	}
	for _, batch := range c.Batches {
		data = append(data, batch[:]...)
	}
	return binary.BigEndian.AppendUint32(data, crc32.Checksum(data, coverageCRC)), nil
}

// DecodeCoverage validates and decodes a bounded flush proof.
func DecodeCoverage(data []byte) (Coverage, error) {
	invalid := errors.New("invalid replica coverage")
	if len(data) < 1+partid.Len+4 || len(data) > MaxCoverageBytes || data[0] != 2 {
		return Coverage{}, invalid
	}
	raw := data[:len(data)-4]
	if crc32.Checksum(raw, coverageCRC) != binary.BigEndian.Uint32(data[len(raw):]) {
		return Coverage{}, invalid
	}
	var c Coverage
	copy(c.Span.Stream[:], raw[1:1+partid.Len])
	raw = raw[1+partid.Len:]
	next := func() uint64 {
		n, read := binary.Uvarint(raw)
		if read <= 0 {
			raw = nil
			return 0
		}
		raw = raw[read:]
		return n
	}
	c.Span.Term, c.Span.First, c.Span.Last = next(), next(), next()
	n := next()
	if !c.Span.Valid() || n == 0 || n > MaxCoverageParts || c.Span.Last-c.Span.First >= MaxCoverageBatches {
		return Coverage{}, invalid
	}
	c.Parts = make([]Part, 0, n)
	for range n {
		size := next()
		if size == 0 || size > math.MaxInt || size > uint64(len(raw)) || len(raw)-int(size) < 32 {
			return Coverage{}, invalid
		}
		part := Part{Prefix: string(raw[:size])}
		copy(part.Digest[:], raw[size:size+32])
		raw = raw[size+32:]
		c.Parts = append(c.Parts, part)
	}
	n = c.Span.Last - c.Span.First + 1
	if uint64(len(raw)) != n*sha256.Size {
		return Coverage{}, invalid
	}
	c.Batches = make([][sha256.Size]byte, n)
	for i := range c.Batches {
		copy(c.Batches[i][:], raw[i*sha256.Size:])
	}
	return c, nil
}
