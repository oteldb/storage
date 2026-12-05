// Package bloom is a token bloom filter for full-text pruning: a compact, approximate set of the
// terms present in a column block (e.g. every token across a log part's bodies). A query token
// that tests **absent** is definitely not in the block, so the reader skips the whole block; a
// token that tests present may be a false positive, so the engine re-checks the exact predicate
// per row. The filter never reports a false negative — a token that was [Filter.Add]ed always
// [Filter.Test]s present — which is what makes block-skipping safe.
package bloom

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/go-faster/errors"
	"github.com/zeebo/xxh3"
)

// Filter is a bit-array bloom filter with k hash probes derived from one 128-bit hash by
// double-hashing (Kirsch–Mitzenmacher), or a read-only [Union].
type Filter struct {
	bits  []uint64
	m     uint64 // number of bits (= len(bits)*64), always a positive multiple of 64
	k     int    // number of probes per item
	union []*Filter
}

// encodeVersion is the on-disk format tag of an encoded filter.
const encodeVersion byte = 1

// maxProbes bounds k on both build and decode: k = log2(1/p) for a filter sized by [New], so the
// cap only bites for absurdly small p, while decode gains a bound on per-condition probe CPU.
const maxProbes = 64

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// New returns a filter sized for n expected items at false-positive rate p (0 < p < 1), using the
// standard m = -n·ln p / (ln2)² and k = (m/n)·ln2, with m rounded up to a multiple of 64 and both
// m and k clamped to at least their minimums.
func New(n int, p float64) *Filter {
	m := Bits(n, p)
	n = max(n, 1)

	k := min(max(int(math.Round(float64(m)/float64(n)*math.Ln2)), 1), maxProbes)

	return &Filter{bits: make([]uint64, m/64), m: m, k: k}
}

// Bits returns the bit count [New] would allocate for n items at rate p, so a caller can price a
// filter (its bytes are Bits/8 plus a small header) before deciding how carefully to count n.
func Bits(n int, p float64) uint64 {
	if n < 1 {
		n = 1
	}

	if p <= 0 || p >= 1 {
		p = 0.01
	}

	m := max(uint64(math.Ceil(-float64(n)*math.Log(p)/(math.Ln2*math.Ln2))), 64)

	return (m + 63) &^ 63 // round up to a whole 64-bit word
}

// SizeBytes is what the filter's bits hold in RAM.
func (f *Filter) SizeBytes() int64 {
	n := int64(len(f.bits)) * 8
	for _, member := range f.union {
		n += member.SizeBytes()
	}
	return n
}

// EncodedBytes is the length [Filter.Encode] appends, which it allocates at once.
func (f *Filter) EncodedBytes() int {
	if len(f.union) != 0 {
		return f.unionEncodedBytes()
	}
	return 1 + 2*binary.MaxVarintLen64 + 8*len(f.bits) + 4
}

// Add records item in the filter.
func (f *Filter) Add(item []byte) {
	h1, h2 := hashes(item)
	f.AddHashes(h1, h2)
}

// AddHashes records the item whose [Hashes] are h1, h2 — the same bits [Filter.Add] would set, for
// a caller that already hashed the item (e.g. a builder that hashes once and sizes the filter
// afterwards, rather than hashing the column twice).
func (f *Filter) AddHashes(h1, h2 uint64) {
	if len(f.union) != 0 {
		panic("bloom: add to read-only union")
	}
	for i := range f.k {
		pos := (h1 + uint64(i)*h2) % f.m
		f.bits[pos/64] |= 1 << (pos % 64)
	}
}

// Hashes returns the pair of hashes identifying item, for use with [Filter.AddHashes]. It is the
// hash [Filter.Add] and [Filter.Test] derive their probes from, so a caller that caches these
// reproduces exactly the same filter.
func Hashes(item []byte) (h1, h2 uint64) { return hashes(item) }

// Test reports whether item may be present: true if every probe bit is set (possibly a false
// positive), false if any is clear (definitely absent — no false negatives).
func (f *Filter) Test(item []byte) bool {
	h1, h2 := hashes(item)
	if len(f.union) == 0 {
		return f.testHashes(h1, h2)
	}
	for _, member := range f.union {
		if member.testHashes(h1, h2) {
			return true
		}
	}
	return false
}

func hashes(item []byte) (uint64, uint64) {
	h := xxh3.Hash128(item)

	return h.Hi, h.Lo
}

// Encode appends the filter's self-describing wire form to dst:
// [version][uvarint k][uvarint m][bits little-endian]…[u32 CRC32C of the preceding bytes].
// A union writes a saturated v1 filter followed by its checksummed members.
func (f *Filter) Encode(dst []byte) []byte {
	if len(f.union) != 0 {
		return f.encodeUnion(slices.Grow(dst, f.unionEncodedBytes()))
	}
	start := len(dst)
	dst = slices.Grow(dst, f.EncodedBytes())
	dst = append(dst, encodeVersion)
	dst = binary.AppendUvarint(dst, uint64(f.k))
	dst = binary.AppendUvarint(dst, f.m)

	for _, w := range f.bits {
		dst = binary.LittleEndian.AppendUint64(dst, w)
	}

	crc := crc32.Checksum(dst[start:], castagnoli)

	return binary.LittleEndian.AppendUint32(dst, crc)
}

func (f *Filter) testHashes(h1, h2 uint64) bool {
	for i := range f.k {
		pos := (h1 + uint64(i)*h2) % f.m
		if f.bits[pos/64]&(1<<(pos%64)) == 0 {
			return false
		}
	}

	return true
}

// Decode parses a filter encoded by [Filter.Encode], returning it and the number of bytes
// consumed. It is fully bounds-checked and verifies the trailing CRC.
func Decode(src []byte) (*Filter, int, error) {
	f, n, err := decodeSingle(src)
	if err != nil || !f.hasUnionTail(src[n:]) {
		return f, n, err
	}
	union, tail, err := decodeUnion(src[n:])
	if err != nil {
		return nil, 0, err
	}
	return union, n + tail, nil
}

func decodeSingle(src []byte) (*Filter, int, error) {
	if len(src) < 1 || src[0] != encodeVersion {
		return nil, 0, errors.New("bloom: bad version")
	}

	off := 1

	k64, n := binary.Uvarint(src[off:])
	if n <= 0 || k64 == 0 || k64 > maxProbes {
		return nil, 0, errors.New("bloom: bad k")
	}

	off += n

	m, n := binary.Uvarint(src[off:])
	if n <= 0 || m == 0 || m%64 != 0 {
		return nil, 0, errors.New("bloom: bad m")
	}

	off += n

	if remain := len(src) - off; remain < 4 || m/64 > uint64((remain-4)/8) {
		return nil, 0, errors.New("bloom: truncated")
	}

	words := int(m / 64)
	bits := make([]uint64, words)
	for i := range bits {
		bits[i] = binary.LittleEndian.Uint64(src[off+i*8:])
	}

	end := off + words*8
	if crc32.Checksum(src[:end], castagnoli) != binary.LittleEndian.Uint32(src[end:end+4]) {
		return nil, 0, errors.New("bloom: CRC mismatch")
	}

	return &Filter{bits: bits, m: m, k: int(k64)}, end + 4, nil
}
