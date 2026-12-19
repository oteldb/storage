package engine

import (
	"iter"
	"maps"

	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
)

func (h *head) sampleRun(id signal.SeriesID) headSampleRun {
	if h.samples != nil {
		return headSampleRun{buffer: h.samples[id]}
	}
	if ref, ok := h.series.Ref(id); ok {
		return h.buffers.run(h.stateRefs[ref])
	}
	return headSampleRun{}
}

func (h *head) sampleBuffer(id signal.SeriesID) *sampleBuf {
	return h.sampleRun(id).ownedBuffer()
}

// A caller keeping a mutable buffer (for example during rollback) gets a copy of a slab run.
func (r headSampleRun) ownedBuffer() *sampleBuf {
	if r.column.page == nil {
		return r.buffer
	}
	view := r.column.view()
	buf := view.clone()
	return &buf
}

func (h *head) sampleSeriesCount() int {
	if h.samples != nil {
		return len(h.samples)
	}
	return len(h.sampleRefs)
}

func (h *head) sampleEntries() iter.Seq2[signal.SeriesID, *sampleBuf] {
	if h.samples != nil {
		return maps.All(h.samples)
	}
	return h.ordinalSamples(h.series.View(), h.stateRefs, h.sampleRefs)
}

func (h *head) ordinalSamples(view series.View, stateRefs, refs []uint32) iter.Seq2[signal.SeriesID, *sampleBuf] {
	return func(yield func(signal.SeriesID, *sampleBuf) bool) {
		for id, run := range h.ordinalRuns(view, stateRefs, refs) {
			if !yield(id, run.ownedBuffer()) {
				return
			}
		}
	}
}

func (g *pressureGeneration) sampleRun(id signal.SeriesID) headSampleRun {
	if g.head.samples != nil || g.registry == nil {
		return g.head.sampleRun(id)
	}
	r := g.registry
	if ref, ok := r.index.Ref(id); ok && int(ref) < r.view.Len() {
		return g.head.buffers.run(r.stateRefs[ref])
	}
	return headSampleRun{}
}

func (g *pressureGeneration) sampleSeriesCount() int {
	if g.head.samples != nil {
		return len(g.head.samples)
	}
	return len(g.sampleRefs)
}

func (g *pressureGeneration) sampleEntries() iter.Seq2[signal.SeriesID, *sampleBuf] {
	if g.head.samples != nil {
		return maps.All(g.head.samples)
	}
	if r := g.registry; r != nil {
		return g.head.ordinalSamples(r.view, r.stateRefs, g.sampleRefs)
	}
	return g.head.ordinalSamples(g.head.series.View(), g.head.stateRefs, g.sampleRefs)
}

func (e *Engine) hasDetachedSamples() bool {
	return e.flushing != nil || len(e.pressureGenerations) != 0
}

// bufferedSamples returns the active, oldest frozen, and newest frozen buffers in order.
// The caller holds the state lock.
func (e *Engine) bufferedSamples(id signal.SeriesID) [3]sampleBuf {
	out := [3]sampleBuf{e.head.sampleRun(id).view(), (headSampleRun{buffer: e.flushing[id]}).view()}
	for i, g := range e.pressureGenerations {
		out[i+1] = g.sampleRun(id).view()
	}
	return out
}

func (h *head) ordinalRuns(view series.View, stateRefs, refs []uint32) iter.Seq2[signal.SeriesID, headSampleRun] {
	return func(yield func(signal.SeriesID, headSampleRun) bool) {
		for _, ref := range refs {
			if !yield(view.ID(int(ref)), h.buffers.run(stateRefs[ref])) {
				return
			}
		}
	}
}

func (h *head) sampleRuns(yield func(signal.SeriesID, headSampleRun) bool) {
	if h.samples == nil {
		h.ordinalRuns(h.series.View(), h.stateRefs, h.sampleRefs)(yield)
		return
	}
	for id, buf := range h.samples {
		if !yield(id, headSampleRun{buffer: buf}) {
			return
		}
	}
}

func (g *pressureGeneration) sampleRuns(yield func(signal.SeriesID, headSampleRun) bool) {
	switch {
	case g.head.samples != nil:
		g.head.sampleRuns(yield)
	case g.registry != nil:
		r := g.registry
		g.head.ordinalRuns(r.view, r.stateRefs, g.sampleRefs)(yield)
	default:
		g.head.ordinalRuns(g.head.series.View(), g.head.stateRefs, g.sampleRefs)(yield)
	}
}

func (e *Engine) bufferedSampleEntries(yield func(signal.SeriesID, headSampleRun) bool) {
	for id, run := range e.head.sampleRuns {
		if !yield(id, run) {
			return
		}
	}
	for id, buf := range e.flushing {
		if !yield(id, headSampleRun{buffer: buf}) {
			return
		}
	}
	for _, g := range e.pressureGenerations {
		for id, run := range g.sampleRuns {
			if !yield(id, run) {
				return
			}
		}
	}
}
