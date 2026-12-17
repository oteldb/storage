package engine

import (
	"iter"
	"maps"

	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
)

func (h *head) sampleBuffer(id signal.SeriesID) *sampleBuf {
	if h.samples != nil {
		return h.samples[id]
	}
	if ref, ok := h.series.Ref(id); ok {
		return h.buffers.get(h.stateRefs[ref])
	}
	return nil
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
		for _, ref := range refs {
			if !yield(view.ID(int(ref)), h.buffers.get(stateRefs[ref])) {
				return
			}
		}
	}
}

func (g *pressureGeneration) sampleBuffer(id signal.SeriesID) *sampleBuf {
	if g.head.samples != nil || g.registry == nil {
		return g.head.sampleBuffer(id)
	}
	r := g.registry
	if ref, ok := r.index.Ref(id); ok && int(ref) < r.view.Len() {
		return g.head.buffers.get(r.stateRefs[ref])
	}
	return nil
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
func (e *Engine) bufferedSamples(id signal.SeriesID) [3]*sampleBuf {
	out := [3]*sampleBuf{e.head.sampleBuffer(id), e.flushing[id]}
	for i, g := range e.pressureGenerations {
		out[i+1] = g.sampleBuffer(id)
	}
	return out
}

func (e *Engine) bufferedSampleEntries(yield func(signal.SeriesID, *sampleBuf) bool) {
	for id, buf := range e.head.sampleEntries() {
		if !yield(id, buf) {
			return
		}
	}
	for id, buf := range e.flushing {
		if !yield(id, buf) {
			return
		}
	}
	for _, g := range e.pressureGenerations {
		for id, buf := range g.sampleEntries() {
			if !yield(id, buf) {
				return
			}
		}
	}
}
