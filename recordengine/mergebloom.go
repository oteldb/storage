package recordengine

import (
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/internal/timebucket"
)

func (e *Engine) mergeBlooms(src []*part, start, capBytes int64) []*bloom.Filter {
	if len(src) < minTierParts || (capBytes > 0 && partsBytes(src) >= capBytes) {
		return nil
	}
	lo, hi := spanOf(src)
	if start > lo || !timebucket.Fits(lo, hi, timebucket.Top()) {
		return nil
	}

	var reused []*bloom.Filter
	inputs := make([]*bloom.Filter, len(src))
	for k := range e.cfg.Schema.numBytes() {
		col := e.cfg.Schema.byteColumn(k)
		if col.Bloom != BloomFullText && col.Bloom != BloomAttrs {
			continue
		}
		for i, p := range src {
			inputs[i] = p.blooms[col.Name]
			if _, legacy := p.legacyAttrBlooms[col.Name]; legacy {
				// Rebuild to shed the old word tokens rather than copying them into a new part.
				inputs[i] = nil
			}
		}
		if f := bloom.Union(inputs); f != nil {
			if reused == nil {
				reused = make([]*bloom.Filter, e.cfg.Schema.numBytes())
			}
			reused[k] = f
		}
	}
	return reused
}

func (w *recordPartStreamWriter) reuseBlooms(filters []*bloom.Filter) {
	w.mergedBlooms = filters
	for k, f := range filters {
		if f != nil {
			s := w.sinks[k]
			s.bloom = nil
			if s.keys == nil {
				w.sinks[k] = nil
			}
		}
	}
}
