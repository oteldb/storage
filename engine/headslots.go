package engine

import (
	"math"

	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const (
	headSlotBits = 8
	headSlotSize = 1 << headSlotBits
)

type headWatermarkPage struct {
	values     [headSlotSize]int64
	seen       [headSlotSize / 64]uint64
	walLogged  [headSlotSize / 64]uint64
	walSegment int
	used       int
}

type headSlots struct {
	pages []*headWatermarkPage
	free  []uint32
	next  uint64
	seen  int
}

func (s *headSlots) alloc() uint32 {
	if n := len(s.free); n > 0 {
		ref := s.free[n-1]
		s.free = s.free[:n-1]
		return ref
	}
	if s.next > math.MaxUint32 {
		panic("engine: head slots exhausted")
	}
	ref := uint32(s.next)
	s.next++
	return ref
}

func (s *headSlots) get(ref uint32) (int64, bool) {
	p := int(ref >> headSlotBits)
	if p >= len(s.pages) || s.pages[p] == nil {
		return 0, false
	}
	page := s.pages[p]
	i := ref & (headSlotSize - 1)
	return page.values[i], page.seen[i>>6]&(uint64(1)<<(i&63)) != 0
}

func (s *headSlots) set(ref uint32, ts int64) {
	p := int(ref >> headSlotBits)
	for len(s.pages) <= p {
		s.pages = append(s.pages, nil)
	}
	if s.pages[p] == nil {
		s.pages[p] = &headWatermarkPage{}
	}
	page := s.pages[p]
	i := ref & (headSlotSize - 1)
	mask := uint64(1) << (i & 63)
	if page.seen[i>>6]&mask == 0 {
		page.seen[i>>6] |= mask
		page.used++
		s.seen++
	}
	page.values[i] = ts
}

func (s *headSlots) release(ref uint32) {
	p := int(ref >> headSlotBits)
	if p < len(s.pages) && s.pages[p] != nil {
		page := s.pages[p]
		i := ref & (headSlotSize - 1)
		mask := uint64(1) << (i & 63)
		page.walLogged[i>>6] &^= mask
		if page.seen[i>>6]&mask != 0 {
			page.values[i] = 0
			page.seen[i>>6] &^= mask
			page.used--
			s.seen--
			if page.used == 0 {
				s.pages[p] = nil
			}
		}
	}
	s.free = append(s.free, ref)
}

func (s *headSlots) hasWALDescriptor(ref uint32, segment int) bool {
	p := int(ref >> headSlotBits)
	if p >= len(s.pages) || s.pages[p] == nil || s.pages[p].walSegment != segment {
		return false
	}
	i := ref & (headSlotSize - 1)
	return s.pages[p].walLogged[i>>6]&(uint64(1)<<(i&63)) != 0
}

func (s *headSlots) markWALDescriptor(ref uint32, segment int) {
	page := s.pages[ref>>headSlotBits]
	if page.walSegment != segment {
		page.walSegment = segment
		clear(page.walLogged[:])
	}
	i := ref & (headSlotSize - 1)
	page.walLogged[i>>6] |= uint64(1) << (i & 63)
}

func (s *headSlots) sizeBytes() int64 {
	n := memsize.Slice(s.pages) + memsize.Slice(s.free)
	for _, p := range s.pages {
		if p != nil {
			n += memsize.Of[headWatermarkPage]()
		}
	}
	return n
}

type headBufferPage [headSlotSize]*sampleBuf

type headBuffers struct {
	columns *headColumns
	pages   []*headBufferPage
	used    int
}

func (s *headBuffers) get(ref uint32) *sampleBuf {
	p := int(ref >> headSlotBits)
	if p >= len(s.pages) || s.pages[p] == nil {
		return nil
	}
	return s.pages[p][ref&(headSlotSize-1)]
}

func (s *headBuffers) set(ref uint32, buf *sampleBuf) {
	p := int(ref >> headSlotBits)
	for len(s.pages) <= p {
		s.pages = append(s.pages, nil)
	}
	if s.pages[p] == nil {
		if buf == nil {
			return
		}
		s.pages[p] = &headBufferPage{}
		s.used++
	}
	s.pages[p][ref&(headSlotSize-1)] = buf
}

func (s *headBuffers) sizeBytes() int64 {
	return memsize.Slice(s.pages) + int64(s.used)*memsize.Of[headBufferPage]() + s.columns.overheadBytes()
}

type headSeriesState struct {
	descriptorLineage uint64
	historical        bool
	buffer            *sampleBuf
	columnar          bool
	newest            int64
	ref               uint32
	seen              bool
	known             bool
}

func (s headSeriesState) hasBuffer() bool { return s.buffer != nil || s.columnar }

func (h *head) seriesState(id signal.SeriesID) headSeriesState {
	ref, ok := h.series.Ref(id)
	if !ok {
		if entry, exists := h.frozenState(id); exists {
			return entry
		}
		if h.disk != nil {
			entry, ok := h.disk.pending[id]
			if !ok {
				entry, _ = h.historicalState(id)
			}
			return headSeriesState{
				newest: entry.newest, seen: entry.exists, historical: entry.exists,
				descriptorLineage: entry.descriptorLineage,
			}
		}
		return headSeriesState{}
	}
	return h.knownSeriesState(ref)
}

func (h *head) knownSeriesState(ref uint32) headSeriesState {
	slot := h.stateRefs[ref]
	newest, seen := h.slots.get(slot)
	state := headSeriesState{
		buffer: h.buffers.get(slot), columnar: h.buffers.columns.location(slot) != 0,
		newest: newest, ref: ref, seen: seen, known: true,
	}
	if h.sampleRefs != nil && !state.hasBuffer() && h.descriptorProofs.has(ref) {
		state.descriptorLineage = h.descriptorProofs.lineage
	}
	return state
}

func (h *head) setBuffer(id signal.SeriesID, ref uint32, buf *sampleBuf) {
	if h.replicaRetired.count != 0 {
		h.replicaRetired.revive(ref)
	}
	slot := h.stateRefs[ref]
	if old := h.buffers.columns.at(slot); old.page != nil {
		h.buffers.columns.remove(slot)
	} else if h.sampleRefs != nil {
		h.sampleRefs = append(h.sampleRefs, ref)
	}
	if h.samples != nil {
		h.samples[id] = buf
	}
	h.buffers.set(slot, buf)
}

func (h *head) bufForRef(id signal.SeriesID, ref uint32) *sampleBuf {
	slot := h.stateRefs[ref]
	buf := h.buffers.get(slot)
	if buf == nil {
		buf = h.memory.buffer()
		if old := h.buffers.columns.at(slot); old.page != nil {
			view := old.view()
			h.memory.initColumns(buf, len(view.ts)+1)
			buf.ts = append(buf.ts, view.ts...)
			buf.values = append(buf.values, view.values...)
		}
		h.setBuffer(id, ref, buf)
	}
	return buf
}

func (h *head) watermark(id signal.SeriesID) (int64, bool) {
	ref, ok := h.series.Ref(id)
	if !ok {
		if h.frozen != nil {
			return h.frozen.watermark(id)
		}
		return 0, false
	}
	return h.slots.get(h.stateRefs[ref])
}

func (h *head) noteTSRef(ref uint32, ts int64) {
	h.noteBufferedTS(ts)
	slot := h.stateRefs[ref]
	if newest, seen := h.slots.get(slot); !seen || ts > newest {
		h.slots.set(slot, ts)
	}
	h.newest = max(h.newest, ts)
}

func (h *head) resetBuffers() {
	columnar := h.buffers.columns != nil
	h.buffers = headBuffers{}
	if columnar {
		h.buffers.columns = new(headColumns)
	}
	h.sampleRefs = h.sampleRefs[:0]
	if h.series == nil {
		return
	}
	for id, buf := range h.samples {
		if ref, ok := h.series.Ref(id); ok {
			if h.sampleRefs != nil {
				h.sampleRefs = append(h.sampleRefs, ref)
			}
			h.buffers.set(h.stateRefs[ref], buf)
		}
	}
}
