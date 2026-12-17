package series

import (
	"github.com/oteldb/storage/index/symbols"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

// View is an immutable snapshot, safe to read while its index receives additions.
type View struct {
	rows      []row
	shortRows []shortRow
	encoded   [][]byte
	contexts  []identityContext
	resources []indexedResource
	scopes    []indexedScope
	keys      [][]symbols.ID
	values    []symbols.ID
	symbols   [][]byte
	templates []*attributeTemplate
}

// View captures the append-only arenas without materializing identities.
func (ix *Index) View() View {
	return View{
		rows: ix.rows, shortRows: ix.shortRows, encoded: ix.encoded, contexts: ix.contexts, resources: ix.resources, scopes: ix.scopes,
		keys: ix.keys, values: ix.values, symbols: ix.sym.Snapshot(), templates: ix.templateRows,
	}
}

// Len returns the number of identities captured by v.
func (v View) Len() int { return len(v.rows) + len(v.shortRows) }

// BackingBytes bounds the slice allocations a snapshot can pin after the index grows.
func (v View) BackingBytes() int64 {
	return memsize.Slice(v.rows) + memsize.Slice(v.shortRows) + memsize.Slice(v.encoded) + memsize.Slice(v.contexts) +
		memsize.Slice(v.resources) + memsize.Slice(v.scopes) + memsize.Slice(v.keys) +
		memsize.Slice(v.values) + memsize.Slice(v.symbols) + memsize.Slice(v.templates)
}

// ID returns identity i's canonical ID.
func (v View) ID(i int) signal.SeriesID {
	if v.rows == nil {
		return signal.SeriesID{Lo: v.shortRows[i].idLow}
	}
	r := v.rows[i]
	return signal.SeriesID{Hi: r.idHigh, Lo: r.idLow}
}

// EncodingBytes bounds the series-record bytes, including repeated resource/scope references.
func (v View) EncodingBytes(i int) int64 {
	if raw := v.EncodedDescriptor(i); raw != nil {
		return int64(len(raw))
	}
	r := v.rowAt(i)
	c := v.contexts[r.context]
	attrs := len(v.resources[c.resource].value.Attributes) + len(v.scopes[c.scope].value.Attributes)
	attrs += v.AttributeCount(i)
	// A symbol ID is uint32 (at most five varint bytes); every attribute stores two IDs.
	return buildbudget.Add(80, buildbudget.Mul(int64(attrs), 10))
}

// EncodingWorkspace bounds the symbol encoder's copies and lookup tables for this snapshot.
func (v View) EncodingWorkspace() int64 {
	var n int64
	for _, data := range v.symbols {
		n = buildbudget.Add(n, buildbudget.Add(128, buildbudget.Mul(int64(len(data)), 4)))
	}
	for _, t := range v.templates {
		n = buildbudget.Add(n, t.encodingWorkspace())
	}
	// Resource/scope values are interned in memory but get type-tagged encodings on disk.
	for i := range v.contexts {
		n = buildbudget.Add(n, buildbudget.Mul(v.contexts[i].attributeWorkspace, 4))
	}
	return n
}

// MaterializationBytes bounds a decoded point-attribute slice, including nested values.
func (v View) MaterializationBytes(i int) int64 {
	if raw := v.EncodedDescriptor(i); raw != nil {
		return buildbudget.Mul(int64(len(raw)), 128)
	}
	n := buildbudget.Mul(int64(v.AttributeCount(i)), 160)
	v.EncodedAttributes(i, func(_, data []byte) {
		if len(data) > 0 && (signal.ValueKind(data[0]) == signal.KindSlice || signal.ValueKind(data[0]) == signal.KindMap) {
			n = buildbudget.Add(n, buildbudget.Mul(int64(len(data)), 128))
		}
	})
	return n
}

// At materializes identity i, reusing dst for its point attributes.
func (v View) At(i int, dst signal.Attributes) signal.Series {
	if raw := v.EncodedDescriptor(i); raw != nil {
		decoded := signal.Series{Attributes: dst}
		decodeEncodedDescriptor(&decoded, raw)
		return decoded
	}
	r := v.rowAt(i)
	resource, scope := v.Context(i)
	if r.keys == 0 {
		return signal.Series{Resource: resource, Scope: scope}
	}
	if r.keys&templateFlag != 0 {
		t := v.templates[r.keys&^templateFlag]
		dst = t.attributes(v, r, dst[:0])
		return signal.Series{Resource: resource, Scope: scope, Attributes: dst}
	}
	keys := v.keys[r.keys]
	if dst == nil {
		dst = make(signal.Attributes, 0, len(keys))
	}
	dst = dst[:0]
	for j, key := range keys {
		value, _, err := signal.DecodeValue(v.symbols[v.values[int(r.offset)+j]])
		if err != nil {
			panic(err)
		}
		dst = append(dst, signal.KeyValue{Key: v.symbols[key], Value: value})
	}
	return signal.Series{Resource: resource, Scope: scope, Attributes: dst}
}

func (v View) rowAt(i int) shortRow {
	if v.rows == nil {
		return v.shortRows[i]
	}
	return v.rows[i].shortRow
}
