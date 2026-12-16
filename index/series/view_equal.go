package series

import (
	"bytes"
	"encoding/binary"
)

// EqualCanonical reports whether raw is exactly the canonical encoding of identity i.
func (v View) EqualCanonical(i int, raw []byte) bool {
	if encoded := v.EncodedDescriptor(i); encoded != nil {
		return bytes.Equal(encoded, raw)
	}

	r := v.rowAt(i)
	c := v.contexts[r.context]
	tail, ok := bytes.CutPrefix(raw, []byte(v.resources[c.resource].key))
	if !ok {
		return false
	}
	tail, ok = bytes.CutPrefix(tail, []byte(v.scopes[c.scope].key))
	if !ok {
		return false
	}
	if r.keys&templateFlag != 0 {
		return v.equalTemplateCanonical(r, tail)
	}

	keys := v.keys[r.keys]
	tail, ok = cutCanonicalLength(tail, len(keys))
	if !ok {
		return false
	}
	for j, key := range keys {
		name := v.symbols[key]
		tail, ok = cutCanonicalLength(tail, len(name))
		if !ok {
			return false
		}
		tail, ok = bytes.CutPrefix(tail, name)
		if !ok {
			return false
		}
		tail, ok = bytes.CutPrefix(tail, v.symbols[v.values[int(r.offset)+j]])
		if !ok {
			return false
		}
	}
	return len(tail) == 0
}

func (v View) equalTemplateCanonical(r shortRow, raw []byte) bool {
	t := v.templates[r.keys&^templateFlag]
	for i := range t.dynamic {
		segment := t.segments[i]
		var ok bool
		raw, ok = bytes.CutPrefix(raw, t.canonical[segment.offset:segment.offset+segment.length])
		if !ok {
			return false
		}
		raw, ok = bytes.CutPrefix(raw, v.symbols[v.values[int(r.offset)+int(i)]])
		if !ok {
			return false
		}
	}
	last := t.segments[t.dynamic]
	return bytes.Equal(raw, t.canonical[last.offset:last.offset+last.length])
}

func cutCanonicalLength(raw []byte, n int) ([]byte, bool) {
	if n < 128 {
		if len(raw) != 0 && raw[0] == byte(n) {
			return raw[1:], true
		}
		return raw, false
	}
	var prefix [binary.MaxVarintLen64]byte
	return bytes.CutPrefix(raw, binary.AppendUvarint(prefix[:0], uint64(n)))
}
