package engine

import (
	"slices"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/signal"
)

// replicaRetiredIdentities marks head ordinals with coverage in a readable part.
type replicaRetiredIdentities struct {
	bits  []uint64
	count int
}

func (r *replicaRetiredIdentities) has(ref uint32) bool {
	word := int(ref / 64)
	return word < len(r.bits) && r.bits[word]&(1<<(ref%64)) != 0
}

func (r *replicaRetiredIdentities) add(ref uint32) {
	word := int(ref / 64)
	if n := word + 1 - len(r.bits); n > 0 {
		r.bits = slices.Grow(r.bits, n)[:word+1]
	}
	r.bits[word] |= 1 << (ref % 64)
	r.count++
}

func (r *replicaRetiredIdentities) revive(ref uint32) {
	if !r.has(ref) {
		return
	}
	r.bits[ref/64] &^= 1 << (ref % 64)
	r.count--
	if r.count == 0 {
		*r = replicaRetiredIdentities{}
	}
}

func (h *head) hasUnprovedEmptyIdentities() bool {
	return h.series.Len() != h.sampleSeriesCount()+h.replicaRetired.count
}

// Only automatically sized private replicas with a large enough head use the
// warm policy. On smaller heads, covered identities compete with sample buffers.
const warmReplicaIdentityBytes = 1 << 30

func (e *Engine) keepWarmReplicaIdentities() bool {
	return e.cfg.PrivateSeriesBackend && e.cfg.ResidentHeadTarget != nil &&
		e.cfg.Term != nil && e.term() == 0 && e.residentHeadTarget() >= warmReplicaIdentityBytes
}

func (e *Engine) replicaIdentityCleanupDueLocked() bool {
	h := e.head
	dead := h.replicaRetired.count
	if dead == 0 {
		return false
	}
	if e.keepWarmReplicaIdentities() {
		return h.ownedIdentityBytes() > warmReplicaIdentityBytes ||
			e.headPressureLocked(h.residentIdentityBytes()+h.inFlightBytes())
	}
	total := h.series.Len()
	if h.bytes == 0 || dead >= total-dead || e.residentHeadOverBudgetLocked() {
		return true
	}
	// Interned symbols and postings are shared by many identities. Use their
	// average cost to trigger cleanup, while admission charges the full index.
	estimatedDead := buildbudget.Mul(h.ownedIdentityBytes(), int64(dead)) / int64(total)
	return estimatedDead >= min(32<<20, max(e.residentHeadTarget()/16, 1))
}

// finishDiskReplicaTrimLocked reclaims drained samples even when a later proof failed.
// Writer/state ownership excludes appenders; head read plans already own their copies.
func (e *Engine) finishDiskReplicaTrimLocked(before int64, forceIdentities bool) {
	h := e.head
	h.recountBytes()
	h.replicaTrimmedBytes += max(before-h.bytes, 0)
	deferIdentities := !forceIdentities && e.cfg.Term != nil && e.term() == 0 &&
		(h.bytes > 0 || e.keepWarmReplicaIdentities())
	for id, run := range h.sampleRuns {
		if run.rows() != 0 {
			continue
		}
		delete(h.samples, id)
		ref, _ := h.series.Ref(id)
		if deferIdentities {
			h.replicaRetired.add(ref)
		}
		slot := h.stateRefs[ref]
		if run.column.page != nil {
			h.buffers.columns.remove(slot)
		} else {
			h.buffers.set(slot, nil)
		}
	}
	if h.samples == nil {
		h.sampleRefs = slices.DeleteFunc(h.sampleRefs, func(ref uint32) bool {
			slot := h.stateRefs[ref]
			return h.buffers.get(slot) == nil && h.buffers.columns.location(slot) == 0
		})
	}
	if h.bytes == 0 {
		old := h.memory
		h.memory = sampleArena{}
		if h.samples != nil {
			h.samples = make(map[signal.SeriesID]*sampleBuf)
		} else {
			h.sampleRefs = []uint32{}
		}
		columns := h.buffers.columns
		h.buffers = headBuffers{columns: columns}
		columns.recycle()
		h.replicaTrimmedBytes = 0
		old.release()
	} else if h.replicaTrimmedBytes >= max(h.bytes/2, SampleBytes) {
		h.repackReplicaSamples()
	}
	if !deferIdentities || e.replicaIdentityCleanupDueLocked() {
		e.compactDiskHeadLocked()
	}
	h.replicaSlabs.discardStale(h)
}

func (h *head) repackReplicaSamples() {
	var next sampleArena
	var samples map[signal.SeriesID]*sampleBuf
	buffers := headBuffers{columns: h.buffers.columns}
	if h.samples != nil {
		samples = make(map[signal.SeriesID]*sampleBuf, len(h.samples))
	}
	for id, run := range h.sampleRuns {
		buf := run.buffer
		if buf == nil {
			continue
		}
		copyBuf := next.buffer()
		next.initColumns(copyBuf, len(buf.ts))
		copyBuf.ts = append(copyBuf.ts, buf.ts...)
		copyBuf.values = append(copyBuf.values, buf.values...)
		copyBuf.setWeights(slices.Clone(buf.weights()))
		if samples != nil {
			samples[id] = copyBuf
		}
		ref, _ := h.series.Ref(id)
		buffers.set(h.stateRefs[ref], copyBuf)
	}
	old := h.memory
	h.memory = next
	h.samples, h.buffers = samples, buffers
	h.replicaTrimmedBytes = 0
	old.release()
}
