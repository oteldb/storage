package replbatch

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/partid"
)

const (
	// CoverageObject is a flush proof stored beside one of the published parts.
	CoverageObject = "replica-coverage"
	// MaxCoverageParts bounds the part group named by one proof.
	MaxCoverageParts = 64
	// MaxCoverageBytes bounds one proof read.
	MaxCoverageBytes = 64 << 10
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

// Include extends the span to a tag from its stream, or starts a new span.
func (s Span) Include(tag Tag) Span {
	if !s.Valid() || !s.SameStream(tag) {
		return Span{Stream: tag.Stream, Term: tag.Term, First: tag.Sequence, Last: tag.Sequence}
	}
	s.First = min(s.First, tag.Sequence)
	s.Last = max(s.Last, tag.Sequence)
	return s
}

// Part binds coverage to the manifest of a specific flush output.
type Part struct {
	Prefix string
	Digest [32]byte
}

// Coverage proves an interval is represented by all of the named flush outputs.
type Coverage struct {
	Span  Span
	Parts []Part
}

var coverageCRC = crc32.MakeTable(crc32.Castagnoli)

// Marshal encodes a checksummed coverage proof.
func (c Coverage) Marshal() ([]byte, error) {
	if !c.Span.Valid() || len(c.Parts) == 0 || len(c.Parts) > MaxCoverageParts {
		return nil, errors.New("invalid replica coverage")
	}
	data := append([]byte{1}, c.Span.Stream[:]...)
	data = binary.AppendUvarint(data, c.Span.Term)
	data = binary.AppendUvarint(data, c.Span.First)
	data = binary.AppendUvarint(data, c.Span.Last)
	data = binary.AppendUvarint(data, uint64(len(c.Parts)))
	for _, part := range c.Parts {
		data = binary.AppendUvarint(data, uint64(len(part.Prefix)))
		if part.Prefix == "" || len(part.Prefix) > MaxCoverageBytes-len(data)-len(part.Digest)-4 {
			return nil, errors.New("invalid replica coverage part prefix")
		}
		data = append(data, part.Prefix...)
		data = append(data, part.Digest[:]...)
	}
	return binary.BigEndian.AppendUint32(data, crc32.Checksum(data, coverageCRC)), nil
}

// DecodeCoverage validates and decodes a bounded flush proof.
func DecodeCoverage(data []byte) (Coverage, error) {
	invalid := errors.New("invalid replica coverage")
	if len(data) < 1+partid.Len+4 || len(data) > MaxCoverageBytes || data[0] != 1 {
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
	if !c.Span.Valid() || n == 0 || n > MaxCoverageParts {
		return Coverage{}, invalid
	}
	c.Parts = make([]Part, 0, n)
	for range n {
		size := next()
		if size == 0 || size > uint64(len(raw)) || len(raw)-int(size) < 32 {
			return Coverage{}, invalid
		}
		part := Part{Prefix: string(raw[:size])}
		copy(part.Digest[:], raw[size:size+32])
		raw = raw[size+32:]
		c.Parts = append(c.Parts, part)
	}
	if len(raw) != 0 {
		return Coverage{}, invalid
	}
	return c, nil
}
