package engine

import (
	"crypto/sha256"
	"slices"

	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/signal"
)

const (
	maxReplicaSlabBytes   = 64 << 20
	maxReplicaSlabBatches = 1024
)

type replicaSlabRun struct {
	id         signal.SeriesID
	start, end int
}

// replicaBatchSlab owns the numeric backing of one batch. The head's ordinary sample index
// points at its run headers, so queries and promotion read the same buffers as other samples.
type replicaBatchSlab struct {
	digest   [sha256.Size]byte
	runs     []replicaSlabRun
	buffers  []sampleBuf
	times    []int64
	rows     int
	charge   int64
	min, max int64
}

type replicaBatchSlabs struct {
	batches map[replbatch.Tag]*replicaBatchSlab
	bytes   int64
}

func (s *replicaBatchSlabs) remove(tag replbatch.Tag, slab *replicaBatchSlab) {
	delete(s.batches, tag)
	s.bytes -= slab.charge
	if len(s.batches) == 0 {
		s.batches = nil
	}
}

func (s *replicaBatchSlabs) discardStale(h *head) {
	for tag, slab := range s.batches {
		if !slab.intact(h) {
			slab.copyLiveBuffers(h)
			s.remove(tag, slab)
		}
	}
}

// An exact trim can leave a few live headers pinning the whole numeric slab.
func (s *replicaBatchSlab) copyLiveBuffers(h *head) {
	for i, run := range s.runs {
		buf := h.sampleBuffer(run.id)
		if buf != &s.buffers[i] {
			continue
		}
		next := h.memory.buffer()
		h.memory.initColumns(next, len(buf.ts))
		next.ts = append(next.ts, buf.ts...)
		next.values = append(next.values, buf.values...)
		if weights := buf.weights(); weights != nil {
			next.setWeights(slices.Clone(weights))
		}
		ref, _ := h.series.Ref(run.id)
		if h.samples != nil {
			h.samples[run.id] = next
		}
		h.buffers.set(h.stateRefs[ref], next)
	}
}

func (s *replicaBatchSlab) intact(h *head) bool {
	for i, run := range s.runs {
		buf := h.sampleBuffer(run.id)
		if buf != &s.buffers[i] || len(buf.ts) != run.end-run.start ||
			&buf.ts[0] != &s.times[run.start] {
			return false
		}
	}
	return true
}

func (e *Engine) installReplicaBatchSlab(tag replbatch.Tag, digest [sha256.Size]byte) {
	h, b := e.head, e.walB
	if e.term() != 0 || !e.cfg.ReplicaBatchCoverage || !e.cfg.PrivateSeriesBackend || tag.Term == 0 ||
		b.samples == 0 || b.samples > maxPreparedBatchSamples || len(h.replicaSlabs.batches) >= maxReplicaSlabBatches {
		return
	}
	weighted := false
	for i, id := range b.order {
		if h.sampleBuffer(id) != nil {
			return
		}
		weighted = weighted || b.accs[i].sampled
	}
	charge := replicaSlabCharge(len(b.order), b.samples, weighted)
	if h.replicaSlabs.bytes+charge > min(e.residentHeadTarget()/8, maxReplicaSlabBytes) {
		return
	}
	slab := b.allocateReplicaSlab(h, digest, charge, weighted)
	if h.replicaSlabs.batches == nil {
		h.replicaSlabs.batches = make(map[replbatch.Tag]*replicaBatchSlab)
	}
	h.replicaSlabs.batches[tag] = slab
	h.replicaSlabs.bytes += charge
}

func replicaSlabCharge(series, samples int, weighted bool) int64 {
	n := memsize.Of[replicaBatchSlab]() + memsize.MapEntry[replbatch.Tag, *replicaBatchSlab]() +
		int64(series)*(memsize.Of[replicaSlabRun]()+memsize.Of[sampleBuf]()) + int64(samples)*16
	if weighted {
		n += int64(series)*memsize.Of[[]float64]() + int64(samples)*8
	}
	return n
}

func (b *walBatch) allocateReplicaSlab(h *head, digest [sha256.Size]byte, charge int64, weighted bool) *replicaBatchSlab {
	s := &replicaBatchSlab{
		digest: digest, rows: b.samples, charge: charge, min: maxInt64, max: minInt64,
		runs: make([]replicaSlabRun, len(b.order)), buffers: make([]sampleBuf, len(b.order)),
		times: make([]int64, b.samples),
	}
	values := make([]float64, b.samples)
	var weights []float64
	var weightRuns [][]float64
	if weighted {
		weights, weightRuns = make([]float64, b.samples), make([][]float64, len(b.order))
	}
	var start int
	for i, id := range b.order {
		acc := &b.accs[i]
		end := start + len(acc.ts)
		s.runs[i] = replicaSlabRun{id: id, start: start, end: end}
		buf := &s.buffers[i]
		buf.ts, buf.values = s.times[start:start:end], values[start:start:end]
		if acc.sampled {
			weightRuns[i] = weights[start:start:end]
			buf.sf = &weightRuns[i]
		}
		for _, t := range acc.ts {
			s.min, s.max = min(s.min, t), max(s.max, t)
		}
		b.registerIdentity(h, id, acc)
		ref, _ := h.series.Ref(id)
		h.setBuffer(id, ref, buf)
		acc.buffer = buf
		start = end
	}
	return s
}
