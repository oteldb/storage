package engine

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/replbatch"
)

type primaryReplicaCoverage struct {
	span    replbatch.Span
	batches [][sha256.Size]byte
	rows    int
}

func (c *primaryReplicaCoverage) sizeBytes() int64 { return memsize.Slice(c.batches) }

func (c *primaryReplicaCoverage) record(tag replbatch.Tag, data []byte, rows int) {
	if !c.span.SameStream(tag) || tag.Sequence == 0 || c.span.Last != tag.Sequence-1 ||
		len(c.batches) == replbatch.MaxCoverageBatches {
		c.span = replbatch.Span{Term: tag.Term, Stream: tag.Stream, First: tag.Sequence}
		c.batches, c.rows = c.batches[:0], 0
	}
	c.span.Last = tag.Sequence
	c.rows += rows
	c.batches = append(c.batches, sha256.Sum256(data))
}

func (e *Engine) writeReplicaFlushCoverage(ctx context.Context, g *pressureGeneration, parts []*part, rows int) {
	c := g.head.primaryCovered
	if !c.span.Valid() || c.span.Term != g.term || len(parts) == 0 || len(parts) > replbatch.MaxCoverageParts ||
		rows != c.rows || int64(rows)*SampleBytes != g.head.bytes {
		return
	}
	for _, buf := range g.sampleEntries() {
		for i := 1; i < len(buf.ts); i++ {
			if buf.ts[i-1] >= buf.ts[i] {
				return
			}
		}
	}
	proof := replbatch.Coverage{Span: c.span, Batches: c.batches, Parts: make([]replbatch.Part, 0, len(parts))}
	for _, p := range parts {
		if len(p.rollup) != 0 {
			return
		}
		proof.Parts = append(proof.Parts, replbatch.Part{Prefix: p.prefix, Digest: p.reader.ManifestDigest()})
	}
	start := time.Now()
	raw, err := proof.Marshal()
	if err == nil {
		p := parts[0]
		err = p.be.Write(ctx, p.prefix+"/"+replbatch.CoverageObject, raw)
		if err == nil {
			err = backend.SyncPrefix(ctx, p.be, p.prefix)
		}
	}
	phase := "replica_coverage_write"
	if err != nil {
		phase = "replica_coverage_write_failed"
	}
	e.cfg.Obs.Flush.HeadPhase(ctx, phase, time.Since(start))
}

type replicaFlushProof struct {
	coverage replbatch.Coverage
	parts    []*part
}

func loadReplicaFlushProofs(ctx context.Context, parts []*part, indexed map[string]*part) []replicaFlushProof {
	var out []replicaFlushProof
	var raw []byte
	recent := parts[max(0, len(parts)-replbatch.MaxCoverageParts):]
	for _, p := range slices.Backward(recent) {
		if ctx.Err() != nil {
			return nil
		}
		if p.term == 0 || indexed[p.prefix] != p {
			continue
		}
		var err error
		raw, err = backend.ReadAtAppend(ctx, p.be, raw[:0], p.prefix+"/"+replbatch.CoverageObject, 0, replbatch.MaxCoverageBytes+1)
		if err != nil {
			continue
		}
		proof, err := replbatch.DecodeCoverage(raw)
		if err != nil || proof.Span.Term != p.term {
			continue
		}
		if sources := verifiedReplicaCoverageParts(ctx, proof, p, indexed); sources != nil {
			out = append(out, replicaFlushProof{coverage: proof, parts: sources})
		}
	}
	return out
}

func verifiedReplicaCoverageParts(ctx context.Context, proof replbatch.Coverage, anchor *part, indexed map[string]*part) []*part {
	out := make([]*part, 0, len(proof.Parts))
	for _, binding := range proof.Parts {
		p := indexed[binding.Prefix]
		if p == nil || p.term != proof.Span.Term || p.reader.ManifestDigest() != binding.Digest ||
			!p.reader.CoverageObjectsPresent(ctx) {
			return nil
		}
		size, known, err := backend.NativeSizeOf(ctx, p.be, sidxKey(p.prefix))
		if err != nil || !known || size <= 0 {
			return nil
		}
		out = append(out, p)
	}
	if !slices.Contains(out, anchor) {
		return nil
	}
	return out
}

func (p replicaFlushProof) covers(tag replbatch.Tag, slab *replicaBatchSlab, readable []*part) bool {
	if !p.coverage.Proves(tag, slab.digest) {
		return false
	}
	for _, part := range readable {
		if part.maxTime < slab.min || part.minTime > slab.max || slices.Contains(p.parts, part) {
			continue
		}
		for _, run := range slab.runs {
			if part.mayContainDiskID(run.id) {
				return false
			}
		}
	}
	return true
}

// retireReplicaBatchSlabsLocked keeps the catalog gate while verifying locally readable outputs.
func (e *Engine) retireReplicaBatchSlabsLocked(ctx context.Context, readable []*part) bool {
	h := e.head
	if len(h.replicaSlabs.batches) == 0 || e.term() != 0 || len(e.foreign) != 0 {
		return false
	}
	indexed := make(map[string]*part, len(readable))
	for _, p := range readable {
		if _, ok := e.indexed[p.prefix]; ok && p.pending == nil {
			indexed[p.prefix] = p
		}
	}
	version := e.indexVersion
	var proofs []replicaFlushProof
	start := time.Now()
	err := e.mu.WithWriters(func() error {
		proofs = loadReplicaFlushProofs(ctx, readable, indexed)
		if len(proofs) == 0 {
			return ctx.Err()
		}
		_, current, err := e.cfg.Backend.ReadVersioned(ctx, e.indexKey())
		if current != version {
			proofs = nil
		}
		return err
	})
	e.cfg.Obs.Flush.HeadPhase(ctx, "replica_coverage_check", time.Since(start))
	if err != nil || len(proofs) == 0 || e.head != h || e.term() != 0 || e.indexVersion != version ||
		e.hasDetachedSamples() || !e.diskSeriesCompleteLocked() {
		return false
	}
	var retired int64
	for tag, slab := range h.replicaSlabs.batches {
		if !slices.ContainsFunc(proofs, func(proof replicaFlushProof) bool { return proof.covers(tag, slab, readable) }) ||
			!slab.intact(h) {
			continue
		}
		for _, run := range slab.runs {
			ref, _ := h.series.Ref(run.id)
			delete(h.samples, run.id)
			h.buffers.set(h.stateRefs[ref], nil)
			h.replicaRetired.add(ref)
		}
		retired += int64(slab.rows)
		h.replicaSlabs.remove(tag, slab)
	}
	if retired != 0 {
		h.bytes -= retired * SampleBytes
		if h.samples == nil {
			h.sampleRefs = slices.DeleteFunc(h.sampleRefs, func(ref uint32) bool {
				return h.buffers.get(h.stateRefs[ref]) == nil
			})
		}
		e.cfg.Obs.Flush.ReplicaCoveredRows(ctx, retired)
		if h.bytes == 0 && !h.hasUnprovedEmptyIdentities() {
			e.finishDiskReplicaTrimLocked(0, false)
		}
	}
	return retired != 0
}
