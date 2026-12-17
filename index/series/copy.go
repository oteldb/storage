package series

import (
	"encoding/binary"
	"math"

	"github.com/oteldb/storage/index/symbols"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

// AddView registers identity i using its established ID and encoded point values.
// The index owns its copy; the source view can be discarded afterward.
func (ix *Index) AddView(v View, i int) signal.SeriesID {
	r, id := v.rowAt(i), v.ID(i)
	if raw := v.EncodedDescriptor(i); raw != nil {
		return ix.AddEntry(Entry{ID: id, Series: v.At(i, nil)})
	}
	if _, ok := ix.byID.get(id, ix.rows); ok {
		return id
	}
	if uint64(ix.Len()) > math.MaxUint32 {
		panic("series: local reference exhausted")
	}
	resource, scope := v.Context(i)
	context := ix.internContext(resource, scope)
	var keys uint32
	var offset uint64
	if ix.templates == nil && r.keys&templateFlag == 0 {
		if r.keys != 0 {
			ix.kbuf = ix.kbuf[:0]
			for _, key := range v.keys[r.keys] {
				ix.kbuf = binary.LittleEndian.AppendUint32(ix.kbuf, uint32(ix.sym.Intern(v.symbols[key])))
			}
			keys = ix.internKeyBuffer(len(v.keys[r.keys]))
		}
		offset = uint64(len(ix.values))
		for j := range v.keys[r.keys] {
			ix.values = append(ix.values, ix.sym.Intern(v.symbols[v.values[int(r.offset)+j]]))
		}
	} else {
		keys, offset = ix.copyAttributes(v, i)
	}
	ix.appendRow(id, shortRow{idLow: id.Lo, offset: offset, context: context, keys: keys})
	return id
}

func (ix *Index) internContext(resource signal.Resource, scope signal.Scope) uint32 {
	c := contextKey{resource: ix.internResource(resource), scope: ix.internScope(scope)}
	ref, ok := ix.context[c]
	if !ok {
		ref = uint32(len(ix.contexts))
		ix.context[c] = ref
		ix.contexts = append(ix.contexts, identityContext{
			resource: c.resource, scope: c.scope,
			attributeWorkspace: buildbudget.Add(buildbudget.Attributes(resource.Attributes), buildbudget.Attributes(scope.Attributes)),
		})
		ix.bytes += memsize.MapEntry[contextKey, uint32]()
	}
	return ref
}

func (ix *Index) internKeyBuffer(n int) uint32 {
	if ref, ok := ix.keysets[string(ix.kbuf)]; ok {
		return ref
	}
	keys := make([]symbols.ID, n)
	for i := range keys {
		keys[i] = symbols.ID(binary.LittleEndian.Uint32(ix.kbuf[i*4:]))
	}
	if uint64(len(ix.keys)) >= uint64(templateFlag) {
		panic("series: attribute schema reference exhausted")
	}
	ref := uint32(len(ix.keys))
	ix.keys = append(ix.keys, keys)
	ix.keysets[string(ix.kbuf)] = ref
	ix.bytes += memsize.MapEntry[string, uint32]() + int64(len(ix.kbuf)) + memsize.Slice(keys)
	return ref
}
