package engine

import (
	"math/bits"
	"slices"

	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

const (
	maxColumnarHeadRun   = 4
	headColumnIndexShift = 7
	maxHeadColumnIndex   = 1<<(32-headColumnIndexShift) - 1
)

type headColumnPage [headSlotSize]headColumnLocation

// headColumns keeps small unweighted runs in size-classed timestamp and value slabs.
// The location stores the allocation class independently of the live range.
type headColumns struct {
	locations []*headColumnPage
	used      int
	rows      int64
	classes   [3]headColumnClass
}

// Bits 0–2 store count, 3–4 start, 5–6 class, and the rest a one-based allocation index.
type headColumnLocation uint32

func (l headColumnLocation) count() int    { return int(l & 7) }
func (l headColumnLocation) start() int    { return int(l >> 3 & 3) }
func (l headColumnLocation) class() int    { return int(l >> 5 & 3) }
func (l headColumnLocation) index() uint32 { return uint32(l>>headColumnIndexShift) - 1 }

func (l headColumnLocation) withRange(start, count int) headColumnLocation {
	return l&^31 | headColumnLocation(start<<3|count)
}

type headColumnClass struct {
	pages  []*sampleNumericPage
	free   []uint32
	next   uint32
	active uint32
}

type headColumnRun struct {
	page  *sampleNumericPage
	slot  uint32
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

func (c *headColumns) location(slot uint32) headColumnLocation {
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
		run := c.run(loc)
		run.slot = slot
		return run
	}
	return headColumnRun{}
}

func (c *headColumns) run(loc headColumnLocation) headColumnRun {
	class := loc.class()
	off := loc.index() << class
	return headColumnRun{
		page:  c.classes[class].pages[off/sampleNumericPageSize],
		start: uint16(int(off%sampleNumericPageSize) + loc.start()),
		count: uint8(loc.count()),
	}
}

func (c *headColumns) ensureLocation(slot uint32) *headColumnLocation {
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

func (c *headColumns) put(slot uint32, ts []int64, values []float64) bool {
	old := c.location(slot)
	prior := old.count()
	count := prior + len(ts)
	if old != 0 && count <= 1<<old.class() {
		start := old.start()
		if start+count > 1<<old.class() {
			start = 0
		}
		loc := old.withRange(start, count)
		dst := c.run(loc).view()
		if start != old.start() {
			src := c.run(old).view()
			copy(dst.ts, src.ts)
			copy(dst.values, src.values)
		}
		copy(dst.ts[prior:], ts)
		copy(dst.values[prior:], values)
		*c.ensureLocation(slot) = loc
	} else if !c.allocateRun(slot, old, count, ts, values) {
		return false
	}
	c.rows += int64(len(ts))
	return true
}

func (c *headColumns) allocateRun(slot uint32, old headColumnLocation, count int, ts []int64, values []float64) bool {
	class := bits.Len(uint(count - 1))
	owner := &c.classes[class]
	if owner.next >= maxHeadColumnIndex && len(owner.free) == 0 {
		return false
	}
	index := owner.take(class)
	loc := headColumnLocation((index+1)<<headColumnIndexShift | uint32(class<<5|count))
	dst := c.run(loc).view()
	if old != 0 {
		src := c.run(old).view()
		copy(dst.ts, src.ts)
		copy(dst.values, src.values)
		c.release(old)
	}
	copy(dst.ts[old.count():], ts)
	copy(dst.values[old.count():], values)
	*c.ensureLocation(slot) = loc
	return true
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

func (c *headColumns) release(loc headColumnLocation) {
	class := &c.classes[loc.class()]
	class.active--
	if class.active == 0 {
		class.recycle()
		return
	}
	class.free = append(class.free, loc.index())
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
		*c = headColumns{}
	}
}

func (c *headColumns) remove(slot uint32) {
	p, i := slot>>headSlotBits, slot&(headSlotSize-1)
	loc := c.locations[p][i]
	c.locations[p][i] = 0
	c.rows -= int64(loc.count())
	c.release(loc)
}

// trim narrows the live range. A hole between survivors only moves the rows after the hole.
// The empty location remains attached until replica cleanup removes its ordinal.
func (c *headColumns) trim(slot uint32, keep uint8) int {
	location := &c.locations[slot>>headSlotBits][slot&(headSlotSize-1)]
	old := *location
	n := bits.OnesCount8(keep)
	removed := old.count() - n
	if removed == 0 {
		return 0
	}
	start := 0
	if n != 0 {
		first := bits.TrailingZeros8(keep)
		start = old.start() + first
		if keep>>first != uint8(1<<n)-1 {
			buf := c.run(old).view()
			dst := first
			for keep != 0 {
				i := bits.TrailingZeros8(keep)
				if dst != i {
					buf.ts[dst], buf.values[dst] = buf.ts[i], buf.values[i]
				}
				dst++
				keep &= keep - 1
			}
		}
	}
	*location = old.withRange(start, n)
	c.rows -= int64(removed)
	return removed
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

func (h *head) addColumnarSamples(ref uint32, ts []int64, values []float64) bool {
	slot := h.stateRefs[ref]
	fresh := h.buffers.columns.location(slot) == 0
	if !h.buffers.columns.put(slot, ts, values) {
		return false
	}
	if fresh {
		h.sampleRefs = append(h.sampleRefs, ref)
		h.replicaRetired.revive(ref)
	}
	return true
}

func (h *head) appendStagedRun(id signal.SeriesID, ref uint32, a *walSeriesAcc) {
	if h.buffers.columns != nil && a.buffer == nil && !a.sampled {
		slot := h.stateRefs[ref]
		prior := h.buffers.columns.location(slot).count()
		if prior+len(a.ts) <= maxColumnarHeadRun && h.addColumnarSamples(ref, a.ts, a.values) {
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
