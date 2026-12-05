package recordengine

import (
	"bytes"
	"slices"
	"unsafe"

	"github.com/zeebo/xxh3"

	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/signal"
)

// columnSink takes a merged part's byte-column values as they stream into its writer and derives what
// the part's sidecars need from them: the column's bloom and, for the attributes column, the distinct
// record keys. Neither needs the part's rows held.
type columnSink struct {
	bloom *bloomAccum
	keys  recordKeySet
	attrs signal.Attributes
	// keyBytes is what the keys hold: their bytes and a string header each.
	keyBytes int64
	// seen maps a value's hash to its token count, so a repeated value is neither tokenized nor
	// decoded again; see [bloomBuilder.markRows] for why a 64-bit hash is enough.
	seen map[uint64]int32
}

// Resident costs of the sink's maps per entry, rounded up from the runtime's layout: a slot plus its
// control byte at the table's maximum load, and for a key its string header.
const (
	seenEntryBytes = 32
	keyEntryBytes  = 48
)

func (s *columnSink) residentBytes() int64 {
	if s == nil {
		return 0
	}

	n := int64(len(s.seen))*seenEntryBytes + s.keyBytes + int64(cap(s.attrs))*int64(unsafe.Sizeof(signal.KeyValue{}))
	if s.bloom != nil {
		n += int64(cap(s.bloom.pairs.slots)) * int64(unsafe.Sizeof(hashPair{}))
	}

	return n
}

// finishBytes bounds what the sink's sidecars cost the part's finish: the bloom built and encoded,
// then read back and decoded as the part opens, and the record keys sorted, encoded and read back.
func (s *columnSink) finishBytes() int64 {
	if s == nil {
		return 0
	}

	n := 3 * s.keyBytes
	if s.bloom != nil {
		n += 3 * s.bloom.filterBytes()
	}

	return n
}

// newColumnSink returns the sink byte column k of schema needs, or nil when it feeds no sidecar.
func newColumnSink(schema *Schema, k int) *columnSink {
	var s columnSink

	if mode := schema.byteColumn(k).Bloom; mode != BloomNone {
		s.bloom = &bloomAccum{mode: mode}
	}

	if attrs, ok := schema.attrsByteCol(); ok && attrs == k {
		s.keys = make(recordKeySet)
	}

	if s.bloom == nil && s.keys == nil {
		return nil
	}

	s.seen = make(map[uint64]int32)

	return &s
}

func (s *columnSink) add(v []byte) {
	n := s.observe(v)
	s.account(len(v), n, 1)
}

func (s *columnSink) account(valueBytes int, tokens uint32, rows int) {
	if b := s.bloom; b != nil {
		b.bytes += int64(valueBytes) * int64(rows)
		b.occurrences += int(tokens) * rows
	}
}

func (s *columnSink) observe(v []byte) uint32 {
	b := s.bloom
	var n int32
	if b != nil && b.mode == BloomEquality {
		if len(v) > 0 {
			b.token(v)
			n = 1
		}
		b = nil
	}
	if b == nil && s.keys == nil {
		return uint32(n)
	}
	h := xxh3.Hash(v)
	if n, ok := s.seen[h]; ok {
		return uint32(n)
	}
	if b != nil {
		n = b.addValue(v)
	}
	if s.keys != nil {
		s.keyBytes += s.keys.add(v, &s.attrs)
	}
	if len(s.seen) < maxDedupRows {
		s.seen[h] = n
	}
	return uint32(n)
}

// bloomAccum builds a column's bloom from values streamed to it, producing the filter
// [bloomBuilder.build] builds over the same rows: the same token set, sized from the same total
// bytes, occurrences and distinct estimate ([filterItems]). The filter cannot be sized until the
// last row, so the distinct tokens are kept as their probe hashes meanwhile — O(distinct tokens),
// not O(rows).
type bloomAccum struct {
	mode        BloomMode
	tok         tokenizer
	bytes       int64
	occurrences int
	distinct    bloom.Sketch
	pairs       hashPairs
}

// addValue adds a value not seen before and returns its token count.
func (a *bloomAccum) addValue(v []byte) int32 {
	var n int32
	a.tok.tokens(a.mode, v, func(token []byte) {
		n++
		a.token(token)
	})

	return n
}

func (a *bloomAccum) token(t []byte) {
	h1, h2 := bloom.Hashes(t)
	a.tokenHashed(t, h1, h2)
}

func (a *bloomAccum) tokenHashed(t []byte, h1, h2 uint64) {
	if a.pairs.add(h1, h2) {
		a.distinct.Add(t)
	}
}

// filterBytes bounds the filter [bloomAccum.encode] builds from the rows so far, encoded. [filterItems]
// sizes it by the occurrence count only while that filter stays small, and otherwise by the distinct
// estimate, which is taken over exactly the distinct pairs held: an eighth over their count is far
// past the sketch's error.
func (a *bloomAccum) filterBytes() int64 {
	const header = 32

	items := a.pairs.n + a.pairs.n/8 + 64
	bits := bloom.Bits(items, falsePositiveRate(a.mode))

	return max(int64(bits/8), smallFilterBytes) + header
}

func (a *bloomAccum) encode() []byte {
	return a.filter().Encode(nil)
}

func (a *bloomAccum) filter() *bloom.Filter {
	items := filterItems(a.mode, a.bytes,
		func() int { return a.occurrences },
		a.distinct.Estimate)
	f := bloom.New(items, falsePositiveRate(a.mode))
	a.pairs.each(f.AddHashes)
	return f
}

// hashPairs is a set of [bloom.Hashes] pairs, open-addressed so a token costs its 16 bytes and the
// table's slack rather than a map entry's overhead. The all-zero pair marks an empty slot, so the
// set tracks it apart.
type hashPairs struct {
	slots []hashPair
	n     int
	zero  bool
}

type hashPair struct{ h1, h2 uint64 }

const minHashPairSlots = 1 << 10

// add inserts the pair, reporting whether it was new.
func (s *hashPairs) add(h1, h2 uint64) bool {
	if h1 == 0 && h2 == 0 {
		if s.zero {
			return false
		}

		s.zero = true

		return true
	}

	if 4*(s.n+1) > 3*len(s.slots) {
		s.grow()
	}

	if !s.insert(hashPair{h1, h2}) {
		return false
	}

	s.n++

	return true
}

func (s *hashPairs) insert(p hashPair) bool {
	mask := uint64(len(s.slots) - 1)

	for i := p.h2 & mask; ; i = (i + 1) & mask {
		switch q := &s.slots[i]; *q {
		case hashPair{}:
			*q = p

			return true
		case p:
			return false
		}
	}
}

func (s *hashPairs) grow() {
	old := s.slots
	s.slots = make([]hashPair, max(2*len(old), minHashPairSlots))

	for _, p := range old {
		if p != (hashPair{}) {
			s.insert(p)
		}
	}
}

func (s *hashPairs) each(fn func(h1, h2 uint64)) {
	if s.zero {
		fn(0, 0)
	}

	for _, p := range s.slots {
		if p != (hashPair{}) {
			fn(p.h1, p.h2)
		}
	}
}

// recordKeySet is the distinct record-attribute keys of the attribute blobs added to it.
type recordKeySet map[string]struct{}

// add adds blob's keys, returning what the new ones cost resident.
func (s recordKeySet) add(blob []byte, scratch *signal.Attributes) int64 {
	var added int64

	forEachAttrKey(blob, scratch, func(key []byte) {
		if _, ok := s[string(key)]; !ok {
			s[string(key)] = struct{}{}
			added += int64(len(key)) + keyEntryBytes
		}
	})

	return added
}

// sorted returns the keys as owned copies, in order.
func (s recordKeySet) sorted() [][]byte {
	if len(s) == 0 {
		return nil
	}

	out := make([][]byte, 0, len(s))
	for key := range s {
		out = append(out, []byte(key))
	}

	slices.SortFunc(out, bytes.Compare)

	return out
}
