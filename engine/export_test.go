package engine

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/signal"
)

// LosePart drops the part naming prefix from the live set and records the repair obligation its
// absence owes, standing in for the index load that discovers an unreadable part.
func (e *Engine) LosePart(prefix string, blocks bucketindex.Interval) {
	e.mu.Lock()
	defer e.mu.Unlock()

	ent := bucketindex.Entry{Prefix: prefix, Blocks: blocks}
	for _, p := range e.parts {
		if p.prefix == prefix {
			ent.MinTime, ent.MaxTime, ent.Level = p.minTime, p.maxTime, p.level
		}
	}

	e.parts = replaceParts(e.parts, map[string]struct{}{prefix: {}})
	delete(e.indexed, prefix)

	ix := bucketindex.Index{Wanted: e.wants}
	ix.RecordWant(bucketindex.WantOf(ent, e.generation))
	e.wants = ix.Wanted
}

// SetPartBlocks assigns block identity to the live part naming prefix, which parts written before
// that identity existed carry none of.
func (e *Engine) SetPartBlocks(prefix string, blocks bucketindex.Interval, level uint32) {
	e.mu.Lock()
	defer e.mu.Unlock()

	for _, p := range e.parts {
		if p.prefix == prefix {
			p.blocks, p.level = blocks, level
		}
	}
}

// WantPrefixes reports the outstanding repair obligations.
func (e *Engine) WantPrefixes() []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	out := make([]string, 0, len(e.wants))
	for i := range e.wants {
		out = append(out, e.wants[i].Prefix)
	}

	return out
}

// PartPrefixes reports the live parts' backend prefixes.
func (e *Engine) PartPrefixes() []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	out := make([]string, 0, len(e.parts))
	for _, p := range e.parts {
		out = append(out, p.prefix)
	}

	slices.Sort(out)

	return out
}

// SetMergeReadWindow sets how much of each source column a merge reads ahead.
func (e *Engine) SetMergeReadWindow(n int64) { e.mergeReadWindow = n }

// MergeStreamOutputForTest isolates output-router residency from source admission and decoding.
// The test owns an idle engine and a small input fixture; this is not a production budget bypass.
func (e *Engine) MergeStreamOutputForTest(ctx context.Context, opts MergeOptions) error {
	unlock := e.lockMerge()
	defer unlock()
	e.mu.Lock()
	src, release, err := e.pinMergeSourcesLocked(ctx)
	e.mu.Unlock()
	if err != nil {
		return err
	}
	defer release()
	plan, err := e.planRollup(ctx, src, minInt64, opts.Downsample)
	if err != nil {
		return err
	}
	out, err := e.compactStream(ctx, src, e.mergeCapBytes(ctx), plan, opts)
	if err != nil {
		return err
	}
	planMergeBlocks(src, out)
	_, err = e.publishMerge(ctx, src, out, src, e.term(), plan, 0)
	return err
}

// LoadState snapshots every field an index load replaces, so a test can tell that a failed load
// changed none of them. Part handles compare by identity.
func (e *Engine) LoadState() any {
	e.mu.RLock()
	defer e.mu.RUnlock()

	parts := make([]string, 0, len(e.parts))
	for _, p := range e.parts {
		parts = append(parts, fmt.Sprintf("%s@%p", p.prefix, p))
	}

	foreign := make([]string, 0, len(e.foreignParts))
	for prefix, p := range e.foreignParts {
		foreign = append(foreign, fmt.Sprintf("%s@%p", prefix, p))
	}

	slices.Sort(foreign)

	return struct {
		IndexVersion  backend.Version
		Foreign       []bucketindex.Entry
		ForeignParts  []string
		Parts         []string
		Indexed       map[string]struct{}
		Holes         []bucketindex.Entry
		LostParts     uint64
		Allocated     bucketindex.Block
		IdentityDirty bool
		FlushedEpoch  uint64
		Epochs        []bucketindex.WriterEpoch
		AnonEpoch     uint64
		Generation    bucketindex.Generation
		Removals      []bucketindex.Removal
		Wants         []bucketindex.Want
		PendingWants  []bucketindex.Want
	}{
		e.indexVersion, slices.Clone(e.foreign), foreign, parts, maps.Clone(e.indexed),
		slices.Clone(e.holes), e.lostParts, e.allocated, e.identityDirty, e.flushedEpoch,
		slices.Clone(e.epochs), e.anonEpoch, e.generation, slices.Clone(e.removals),
		slices.Clone(e.wants), slices.Clone(e.pendingWants),
	}
}

// SetMergeResidentObserver installs fn to receive each streamed merge's peak writer residency, its
// largest run and its resident limit, and returns the restore. Callers must not run in parallel.
func SetMergeResidentObserver(fn func(peak, run, limit int64)) func() {
	old := mergeResidentObserver
	mergeResidentObserver = fn

	return func() { mergeResidentObserver = old }
}

// RegroupTolerance is how far an unweighted Sum or Avg over vals may land from the one-pass rollup
// once rolled up in more than one grouping.
func RegroupTolerance(vals []float64) float64 { return regroupTolerance(vals, nil) }

// SetMergeCeilingBytes changes [Config.MergeCeilingBytes] between merges. Callers must not run it
// concurrently with a merge.
func (e *Engine) SetMergeCeilingBytes(n int64) { e.cfg.MergeCeilingBytes = n }

// RecordedAggs is every distinct Agg a readable part's rollup marker records.
func (e *Engine) RecordedAggs() []signal.Aggregation {
	e.mu.RLock()
	defer e.mu.RUnlock()

	var out []signal.Aggregation

	for _, p := range e.readablePartsLocked() {
		for _, t := range p.rollup {
			if t.Interval > 0 && !slices.Contains(out, t.Agg) {
				out = append(out, t.Agg)
			}
		}
	}

	return out
}

// RecordedIntervals is every distinct Interval a readable part's rollup marker records.
func (e *Engine) RecordedIntervals() []int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()

	var out []int64

	for _, p := range e.readablePartsLocked() {
		for _, t := range p.rollup {
			if t.Interval > 0 && !slices.Contains(out, t.Interval) {
				out = append(out, t.Interval)
			}
		}
	}

	return out
}

// RecordedTiers returns the union of the live parts' recorded tier metadata for oracle tests.
func (e *Engine) RecordedTiers() []DownsampleTier {
	e.mu.RLock()
	defer e.mu.RUnlock()
	var tiers []DownsampleTier
	for _, p := range e.readablePartsLocked() {
		tiers = append(tiers, p.rollup...)
	}
	return compactLayout(tiers)
}

// newCanonicalTestEngine keeps fixtures for canonical index, WAL, and part bytes
// on that layout when the assigned-ID build runs the codec suite too.
func newCanonicalTestEngine(cfg Config) *Engine { return newEngine(cfg, false) }
