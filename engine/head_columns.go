package engine

import (
	"math/bits"
	"slices"

	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const maxColumnarHeadRun = 4

type headColumnPage [headSlotSize]uint32

// headColumns keeps small unweighted runs in size-classed timestamp and value slabs.
// Ordinal pages store a one-based run index and its two-bit length.
type headColumns struct {
	locations []*headColumnPage
	used      int
	rows      int64
	classes   [3]headColumnClass
}

type headColumnClass struct {
	pages  []*sampleNumericPage
	free   []uint32
	next   uint32
	active uint32
}

type headColumnRun struct {
	page  *sampleNumericPage
	start uint16
	count uint8
}

func (r headColumnRun) view() sampleBuf {
	if r.page == nil {
		return sampleBuf{}
	}
	lo, hi := int(r.start), int(r.start)+int(r.count)
	return sampleBuf{ts: r.page.ts[lo:hi:hi], values: r.page.values[lo:hi:hi]}
}

func (c *headColumns) location(slot uint32) uint32 {
	if c == nil {
		return 0
	}
	page := slot >> headSlotBits
	if int(page) >= len(c.locations) || c.locations[page] == nil {
		return 0
	}
	return c.locations[page][slot&(headSlotSize-1)]
}

func (c *headColumns) at(slot uint32) headColumnRun {
	if loc := c.location(slot); loc != 0 {
		return c.run(loc)
	}
	return headColumnRun{}
}

func (c *headColumns) run(loc uint32) headColumnRun {
	count := int(loc&3) + 1
	class := bits.Len(uint(count - 1))
	index := (loc >> 2) - 1
	off := index << class
	return headColumnRun{
		page: c.classes[class].pages[off/sampleNumericPageSize], start: uint16(off % sampleNumericPageSize), count: uint8(count),
	}
}

func (c *headColumns) ensureLocation(slot uint32) *uint32 {
	page := int(slot >> headSlotBits)
	if page >= len(c.locations) {
		n := page + 1 - len(c.locations)
		c.locations = slices.Grow(c.locations, n)[:page+1]
	}
	if c.locations[page] == nil {
		c.locations[page] = new(headColumnPage)
		c.used++
	}
	return &c.locations[page][slot&(headSlotSize-1)]
}

func (c *headColumns) put(slot uint32, ts []int64, values []float64) {
	location := c.ensureLocation(slot)
	old := *location
	prior := headColumnRunRows(old)
	count := prior + len(ts)
	class := bits.Len(uint(count - 1))
	if old != 0 && bits.Len(uint(prior-1)) == class {
		*location = old&^3 | uint32(count-1)
	} else {
		index := c.classes[class].take(class)
		*location = (index+1)<<2 | uint32(count-1)
		if old != 0 {
			src, dst := c.run(old).view(), c.run(*location).view()
			copy(dst.ts, src.ts)
			copy(dst.values, src.values)
			c.release(old)
		}
	}
	dst := c.run(*location).view()
	copy(dst.ts[prior:], ts)
	copy(dst.values[prior:], values)
	c.rows += int64(len(ts))
}

func headColumnRunRows(location uint32) int {
	if location == 0 {
		return 0
	}
	return int(location&3) + 1
}

func (c *headColumnClass) take(class int) uint32 {
	c.active++
	if n := len(c.free); n != 0 {
		index := c.free[n-1]
		c.free = c.free[:n-1]
		return index
	}
	index := c.next
	c.next++
	off := index << class
	if int(off/sampleNumericPageSize) == len(c.pages) {
		c.pages = append(c.pages, takeSampleNumericPage())
	}
	return index
}

func (c *headColumns) release(loc uint32) {
	class := &c.classes[bits.Len(uint(loc&3))]
	class.active--
	if class.active == 0 {
		class.recycle()
		return
	}
	class.free = append(class.free, (loc>>2)-1)
}

func (c *headColumnClass) recycle() {
	for _, p := range c.pages {
		if !recycleSampleNumericPage(p) {
			break
		}
	}
	*c = headColumnClass{}
}

func (c *headColumns) recycle() {
	if c != nil {
		for i := range c.classes {
			c.classes[i].recycle()
		}
	}
}

func (c *headColumns) remove(slot uint32) {
	p, i := slot>>headSlotBits, slot&(headSlotSize-1)
	loc := c.locations[p][i]
	c.locations[p][i] = 0
	c.rows -= int64(loc&3) + 1
	c.release(loc)
}

func (c *headColumns) overheadBytes() int64 {
	if c == nil {
		return 0
	}
	n := memsize.Of[headColumns]() + memsize.Slice(c.locations) + int64(c.used)*memsize.Of[headColumnPage]()
	for i := range c.classes {
		class := &c.classes[i]
		n += memsize.Slice(class.pages) + memsize.Slice(class.free) + int64(len(class.pages))*memsize.Of[sampleNumericPage]()
	}
	// The head already charges the logical bytes of the timestamps and values.
	return n - c.rows*SampleBytes
}

type headSampleRun struct {
	buffer *sampleBuf
	column headColumnRun
}

func (r headSampleRun) view() sampleBuf {
	if r.buffer != nil {
		return *r.buffer
	}
	return r.column.view()
}

func (r headSampleRun) rows() int {
	if r.buffer != nil {
		return len(r.buffer.ts)
	}
	return int(r.column.count)
}

func (b *headBuffers) run(slot uint32) headSampleRun {
	if buf := b.get(slot); buf != nil {
		return headSampleRun{buffer: buf}
	}
	return headSampleRun{column: b.columns.at(slot)}
}

func (h *head) addColumnarSamples(ref uint32, fresh bool, ts []int64, values []float64) {
	slot := h.stateRefs[ref]
	if fresh {
		h.sampleRefs = append(h.sampleRefs, ref)
	}
	h.buffers.columns.put(slot, ts, values)
}

func (h *head) appendStagedRun(id signal.SeriesID, ref uint32, a *walSeriesAcc) {
	if h.buffers.columns != nil && a.buffer == nil && !a.sampled {
		slot := h.stateRefs[ref]
		prior := headColumnRunRows(h.buffers.columns.location(slot))
		// At most 30 bits in the location are available for the one-based run index.
		if slot < 1<<30-1 && prior+len(a.ts) <= maxColumnarHeadRun {
			h.addColumnarSamples(ref, prior == 0, a.ts, a.values)
			return
		}
	}
	buf := a.buffer
	if buf == nil {
		buf = h.bufForRef(id, ref)
	}
	h.memory.initColumns(buf, len(buf.ts)+len(a.ts))
	for i, ts := range a.ts {
		buf.appendSample(ts, a.values[i], a.sf[i])
	}
}

func (b *headPartBuilder) runView(entry headRunEntry) sampleBuf {
	if entry.buf != nil {
		return *entry.buf
	}
	frozen := b.input.frozen
	stateRefs := frozen.stateRefs
	if r := b.input.registry; r != nil {
		stateRefs = r.stateRefs
	}
	return frozen.buffers.columns.at(stateRefs[entry.ref]).view()
}
