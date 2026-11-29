package recordengine

import (
	"slices"

	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const (
	traceColumnName = "trace_id"
	tracePostingCap = 1 << 17
)

type traceKey [16]byte

type tracePosting struct {
	stream signal.SeriesID
	next   uint32
}

// headTraceIndex can reject streams before a trace lookup scans their rows.
// Saturated and rolled-back generations fall back to scanning.
type headTraceIndex struct {
	first      map[traceKey]uint32
	postings   []tracePosting
	incomplete bool
}

func newEngineHead(cfg Config) *head {
	h := newHead(cfg.Schema)
	if cfg.Signal != "trace" {
		return h
	}
	ref, ok := cfg.Schema.ref(traceColumnName)
	if ok && ref.kind == KindBytes && cfg.Schema.byteColumn(ref.idx).Codec == chunk.CodecBytesRaw {
		h.traceCol = ref.idx + 1
	}
	return h
}

func (x *headTraceIndex) add(key traceKey, stream signal.SeriesID) {
	if x.incomplete {
		return
	}
	tail := x.first[key]
	if tail != 0 && x.postings[tail-1].stream == stream {
		return
	}
	if len(x.postings) >= tracePostingCap {
		*x = headTraceIndex{incomplete: true}
		return
	}
	if x.first == nil {
		x.first = make(map[traceKey]uint32)
	}
	x.postings = append(x.postings, tracePosting{stream: stream, next: tail})
	x.first[key] = uint32(len(x.postings))
}

func (x *headTraceIndex) bytes() int64 {
	// The map estimate includes room for table growth.
	return memsize.Slice(x.postings) + int64(len(x.first))*80
}

func (p *fetchPlan) headTraceKey() (traceKey, bool) {
	if p.e.head.traceCol == 0 || len(p.conds) != 1 {
		return traceKey{}, false
	}
	c := &p.conds[0]
	if c.Column != traceColumnName || c.Equal == nil || c.Equal.Name != traceColumnName || len(c.Equal.Value) != len(traceKey{}) {
		return traceKey{}, false
	}
	var key traceKey
	copy(key[:], c.Equal.Value)
	return key, true
}

func (p *fetchPlan) seedTraceHead(records map[signal.SeriesID]*recordCols, index *headTraceIndex, key traceKey) error {
	if len(records) == 0 {
		return nil
	}
	if index.incomplete || index.first == nil {
		for _, id := range p.sortedIDs {
			if err := p.seedBudgeted(id, records[id]); err != nil {
				return err
			}
		}
		return nil
	}
	cursor := index.first[key]
	if cursor == 0 {
		return nil
	}

	var held int64
	defer func() { p.memory.release(held) }()
	seen := make(map[signal.SeriesID]struct{})
	for cursor != 0 {
		entry := index.postings[cursor-1]
		cursor = entry.next
		if _, ok := seen[entry.stream]; ok {
			continue
		}
		if _, found := slices.BinarySearchFunc(p.sortedIDs, entry.stream, signal.SeriesID.Compare); !found {
			continue
		}
		const perStream = 64
		if err := p.memory.reserve(perStream); err != nil {
			return err
		}
		held += perStream
		seen[entry.stream] = struct{}{}
		if err := p.seedBudgeted(entry.stream, records[entry.stream]); err != nil {
			return err
		}
	}
	return nil
}
