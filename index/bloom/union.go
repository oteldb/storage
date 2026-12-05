package bloom

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"

	"github.com/go-faster/errors"
)

// Bound the number of filters tested per token and periodically rebuild the index when merging.
const maxUnionMembers = 4

var (
	unionMagic = [...]byte{'B', 'L', 'U', 1}
	matchAll   = Filter{bits: []uint64{^uint64(0)}, m: 64, k: 1}
)

// Union returns a read-only union of complete filters. The inputs must be immutable.
// It returns nil if an input is missing or the union would exceed the probe limit.
func Union(filters []*Filter) *Filter {
	if len(filters) < 2 || len(filters) > maxUnionMembers {
		return nil
	}
	var members []*Filter
	for _, f := range filters {
		if f == nil {
			return nil
		}
		if len(f.union) == 0 {
			members = append(members, f)
		} else {
			members = append(members, f.union...)
		}
		if len(members) > maxUnionMembers {
			return nil
		}
	}
	return &Filter{union: members}
}

func (f *Filter) unionEncodedBytes() int {
	n := matchAll.EncodedBytes() + len(unionMagic) + 1 + 4
	for _, member := range f.union {
		n += member.EncodedBytes()
	}
	return n
}

func (f *Filter) encodeUnion(dst []byte) []byte {
	// Old readers stop at the v1 filter and conservatively keep the part.
	dst = matchAll.Encode(dst)
	start := len(dst)
	dst = append(dst, unionMagic[:]...)
	dst = append(dst, byte(len(f.union)))
	for _, member := range f.union {
		dst = member.Encode(dst)
	}
	return binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:], castagnoli))
}

func decodeUnion(src []byte) (*Filter, int, error) {
	header := len(unionMagic) + 1
	if len(src) < header {
		return nil, 0, errors.New("bloom: truncated union header")
	}
	count := int(src[len(unionMagic)])
	if count < 2 || count > maxUnionMembers {
		return nil, 0, errors.New("bloom: invalid union count")
	}
	out := &Filter{union: make([]*Filter, 0, count)}
	off := header
	for range count {
		f, n, err := decodeSingle(src[off:])
		if err != nil {
			return nil, 0, err
		}
		out.union = append(out.union, f)
		off += n
	}
	if len(src)-off < 4 || crc32.Checksum(src[:off], castagnoli) != binary.LittleEndian.Uint32(src[off:]) {
		return nil, 0, errors.New("bloom: invalid union checksum")
	}
	return out, off + 4, nil
}

func (f *Filter) hasUnionTail(tail []byte) bool {
	return f.m == matchAll.m && f.k == matchAll.k && f.bits[0] == matchAll.bits[0] &&
		bytes.HasPrefix(tail, unionMagic[:])
}
