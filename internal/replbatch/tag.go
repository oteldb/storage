// Package replbatch carries the identity of a live replicated write batch.
package replbatch

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/partid"
)

const wireSize = 1 + partid.Len + 2*8

// Tag identifies one accepted batch within a shard and primary incarnation.
type Tag struct {
	Stream   partid.ID
	Term     uint64
	Sequence uint64
}

// Sequencer assigns tags in primary commit order. The caller serializes access.
type Sequencer struct {
	last Tag
}

// Next returns the next tag for the current term. Zero denotes an untagged write.
func (s *Sequencer) Next(term uint64) Tag {
	if term == 0 {
		return Tag{}
	}
	if s.last.Term != term || s.last.Sequence == math.MaxUint64 {
		s.last = Tag{Term: term, Stream: partid.New()}
	}
	s.last.Sequence++
	return s.last
}

// Encode returns the versioned HTTP header value.
func (t Tag) Encode() string {
	var raw [wireSize]byte
	raw[0] = 1
	copy(raw[1:], t.Stream[:])
	binary.BigEndian.PutUint64(raw[1+partid.Len:], t.Term)
	binary.BigEndian.PutUint64(raw[1+partid.Len+8:], t.Sequence)
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

// Parse reads an optional version-one tag.
func Parse(value string) (Tag, error) {
	if value == "" {
		return Tag{}, nil
	}
	if len(value) != base64.RawURLEncoding.EncodedLen(wireSize) {
		return Tag{}, errors.New("invalid replica batch tag length")
	}
	var raw [wireSize]byte
	n, err := base64.RawURLEncoding.Decode(raw[:], []byte(value))
	if err != nil || n != len(raw) || raw[0] != 1 {
		return Tag{}, errors.New("invalid replica batch tag encoding")
	}
	tag := Tag{
		Term:     binary.BigEndian.Uint64(raw[1+partid.Len:]),
		Sequence: binary.BigEndian.Uint64(raw[1+partid.Len+8:]),
	}
	copy(tag.Stream[:], raw[1:1+partid.Len])
	if tag.Term == 0 || tag.Sequence == 0 || tag.Stream == (partid.ID{}) {
		return Tag{}, errors.New("invalid replica batch tag")
	}
	return tag, nil
}

type contextKey struct{}

type checkedTag struct {
	tag      Tag
	verified bool
}

// WithTag attaches a nonempty tag without modifying the replicated body.
func WithTag(ctx context.Context, tag Tag) context.Context {
	if tag == (Tag{}) {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, checkedTag{tag: tag})
}

// FromContext returns the tag, if present.
func FromContext(ctx context.Context) (Tag, bool) {
	entry, ok := ctx.Value(contextKey{}).(checkedTag)
	return entry.tag, ok
}

// WithVerifiedTag attaches a tag whose connection to the write body was checked.
func WithVerifiedTag(ctx context.Context, tag Tag) context.Context {
	return context.WithValue(ctx, contextKey{}, checkedTag{tag: tag, verified: true})
}

// VerifiedFromContext returns a tag only if its body binding was verified.
func VerifiedFromContext(ctx context.Context) Tag {
	entry, _ := ctx.Value(contextKey{}).(checkedTag)
	if !entry.verified {
		return Tag{}
	}
	return entry.tag
}
