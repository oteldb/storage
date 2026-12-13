package engine

import (
	"context"
	"slices"
	"time"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/internal/replbatch"
)

func writeReplicaCoverage(ctx context.Context, g *pressureGeneration, parts []*part, rows int) error {
	span := g.head.primaryCoverage
	if !span.Valid() || span.Term != g.term || len(parts) == 0 || len(parts) > replbatch.MaxCoverageParts ||
		int64(rows)*SampleBytes != g.head.bytes {
		return nil
	}
	proof := replbatch.Coverage{Span: span, Parts: make([]replbatch.Part, 0, len(parts))}
	for _, p := range parts {
		proof.Parts = append(proof.Parts, replbatch.Part{Prefix: p.prefix, Digest: p.reader.ManifestDigest()})
	}
	raw, err := proof.Marshal()
	if err != nil {
		return err
	}
	p := parts[0]
	if err := p.be.Write(ctx, p.prefix+"/"+replbatch.CoverageObject, raw); err != nil {
		return errors.Wrap(err, "write replica coverage")
	}
	return nil
}

// trimReplicaWithCoverageLocked retires a fully covered tagged head without reading sample columns.
// The catalog gate pins local parts while the writer gate is released for proof reads.
func (e *Engine) trimReplicaWithCoverageLocked(ctx context.Context) (trimmed, rebuild bool) {
	h, span := e.head, e.head.replicaCoverage
	if !e.cfg.PrivateSeriesBackend || e.term() != 0 || len(e.foreign) != 0 || h.bytes == 0 || !span.Valid() {
		return false, false
	}
	parts := make(map[string]*part, len(e.parts))
	readable := e.parts
	for _, p := range readable {
		if _, ok := e.indexed[p.prefix]; ok && p.pending == nil {
			parts[p.prefix] = p
		}
	}
	start := time.Now()
	version := e.indexVersion
	var covered bool
	if err := e.mu.WithWriters(func() error {
		if !coversReplicaSpan(ctx, span, readable, parts) {
			return ctx.Err()
		}
		_, current, err := e.cfg.Backend.ReadVersioned(ctx, e.indexKey())
		covered = err == nil && current == version
		return err
	}); err != nil || !covered || e.head != h || h.replicaCoverage != span ||
		e.term() != 0 || e.indexVersion != version || e.flushing != nil || !e.diskSeriesCompleteLocked() {
		return false, false
	}
	rebuild = h.series.Len() != len(h.samples)
	for _, buf := range h.samples {
		rebuild = rebuild || len(buf.ts) == 0
	}
	before := h.bytes
	clear(h.samples)
	h.replicaCoverage = replbatch.Span{}
	e.finishDiskReplicaTrimLocked(before)
	e.cfg.Obs.Flush.HeadPhase(ctx, "replica_coverage_trim", time.Since(start))
	return true, rebuild
}

func coversReplicaSpan(ctx context.Context, target replbatch.Span, readable []*part, indexed map[string]*part) bool {
	var ranges []replbatch.Span
	recent := readable[max(0, len(readable)-replbatch.MaxCoverageParts):]
	for _, p := range slices.Backward(recent) {
		if ctx.Err() != nil {
			return false
		}
		if p.term != target.Term || indexed[p.prefix] != p {
			continue
		}
		raw, err := backend.ReadAtAppend(ctx, p.be, nil, p.prefix+"/"+replbatch.CoverageObject, 0, replbatch.MaxCoverageBytes+1)
		if err != nil {
			continue
		}
		proof, err := replbatch.DecodeCoverage(raw)
		if err != nil || proof.Span.Term != target.Term || proof.Span.Stream != target.Stream {
			continue
		}
		if coveragePartsPresent(ctx, proof.Parts, p.prefix, indexed) {
			ranges = append(ranges, proof.Span)
		}
	}
	slices.SortFunc(ranges, compareCoverageStart)
	next := target.First
	for _, span := range ranges {
		if span.First > next {
			break
		}
		if span.Last >= target.Last {
			return true
		}
		next = max(next, span.Last+1)
	}
	return false
}

func compareCoverageStart(a, b replbatch.Span) int {
	switch {
	case a.First < b.First:
		return -1
	case a.First > b.First:
		return 1
	default:
		return 0
	}
}

func coveragePartsPresent(ctx context.Context, bindings []replbatch.Part, anchor string, indexed map[string]*part) bool {
	foundAnchor := false
	for _, b := range bindings {
		p := indexed[b.Prefix]
		if p == nil || p.reader.ManifestDigest() != b.Digest || !p.reader.CoverageObjectsPresent(ctx) {
			return false
		}
		size, known, err := backend.NativeSizeOf(ctx, p.be, sidxKey(p.prefix))
		if err != nil || !known || size <= 0 {
			return false
		}
		foundAnchor = foundAnchor || b.Prefix == anchor
	}
	return foundAnchor
}
