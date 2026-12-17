package engine

import (
	"context"
	"slices"
	"sync"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/repair"
)

// RepairStats counts what repair has done over this engine's lifetime.
type RepairStats = bucketindex.RepairStats

// RepairStats returns a snapshot of what repair has done.
func (e *Engine) RepairStats() RepairStats { return e.repairs.Stats() }

// LostParts is the shard's monotone data-loss count: the holes its writers have ever committed.
// It lives in the bucket index, so it survives a restart and every owner reads the same number.
func (e *Engine) LostParts() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.lostParts
}

// Holes returns the acknowledged losses this engine's index carries, in prefix order.
func (e *Engine) Holes() []bucketindex.Entry {
	e.mu.Lock()
	defer e.mu.Unlock()

	return slices.Clone(e.holes)
}

// repairWants runs a repair pass before the merge that called it plans its work, so a part pulled
// back joins the same compaction cycle.
func (e *Engine) repairWants(ctx context.Context) {
	if e.cfg.Backend == nil {
		return
	}

	host := &repairHost{e: e}
	repair.Drive(ctx, &e.repairs, repair.Config{Fetcher: e.cfg.Repair, Obs: e.cfg.Obs.Repair, Prefix: e.cfg.Prefix}, host)
	host.closeUnused()
}

// repairHost adapts the engine to [repair.Host].
type repairHost struct {
	e          *Engine
	next       []*part
	opened     []*part
	roots      map[*part][]bucketindex.SeriesRoot
	references map[*part]*bucketindex.Index
}

var _ repair.Host[*part] = &repairHost{}

func (h *repairHost) Locks() (state, flush sync.Locker) { return &h.e.mu, &h.e.flushMu }

// ObligationsLocked includes pending wants: a load that could not commit them left them for the
// first commit this engine makes, and the repair commit is one.
func (h *repairHost) ObligationsLocked() ([]bucketindex.Want, []bucketindex.Entry, []bucketindex.Claim) {
	return slices.Concat(h.e.wants, h.e.pendingWants, h.e.adoptedWants), slices.Clone(h.e.holes), h.e.catalog
}

func (h *repairHost) LiveLocked() ([]*part, []bucketindex.Entry) { return h.e.parts, h.e.foreign }
func (h *repairHost) CommitLocked(ctx context.Context) error {
	if err := h.stageSeriesDependencies(ctx); err != nil {
		return err
	}
	if err := h.e.commitIndexLocked(ctx, h.next, h.e.flushedEpoch, h.e.term(), nil); err != nil {
		return err
	}
	h.e.parts = h.next
	if h.e.cfg.DiskSeries {
		if err := h.e.rebuildDiskStateLocked(ctx); err != nil {
			h.e.loadErr = err
			return err
		}
	}
	return nil
}
func (h *repairHost) RetireLocked(parts []*part)  { h.e.retireLocked(parts) }
func (h *repairHost) Reclaim(ctx context.Context) { h.e.reclaimRetired(ctx) }

func (h *repairHost) Identity(p *part) bucketindex.Entry {
	return bucketindex.Entry{
		Prefix: p.prefix, MinTime: p.minTime, MaxTime: p.maxTime,
		Blocks: p.blocks, Claim: p.claim, Level: p.level, Term: p.term,
	}
}

func (h *repairHost) Open(ctx context.Context, prefix string) (*part, error) {
	p, err := openPart(ctx, h.e.cfg.Backend, prefix, h.e.cfg.Obs.Corruption, h.e.readCompressors)
	if err != nil {
		return nil, err
	}
	if h.e.cfg.DiskSeries {
		if _, err := h.e.prepareDiskPart(ctx, p); err != nil {
			p.closeReaders()
			return nil, err
		}
	}
	h.opened = append(h.opened, p)
	return p, nil
}

func (h *repairHost) OpenFetchedLocked(ctx context.Context, result repair.Result) (*part, error) {
	if !h.e.cfg.SeparateSeries {
		return h.Open(ctx, result.Entry.Prefix)
	}

	snapshot, err := h.e.prepareSeriesRoots(ctx, result.SeriesRoots)
	if err != nil {
		return nil, err
	}
	defer snapshot.release()
	p, err := openPart(withCompactSidxRoots(ctx, snapshot), h.e.cfg.Backend, result.Entry.Prefix, h.e.cfg.Obs.Corruption, h.e.readCompressors)
	if err != nil {
		return nil, err
	}
	if err := h.checkReferenceRepair(p, result.ReferenceCatalog); err != nil {
		p.closeReaders()
		return nil, err
	}
	if err = attachSharedSeriesFrom(p, snapshot); err == nil {
		_, err = h.e.prepareDiskPart(ctx, p)
	}
	if err != nil {
		p.closeReaders()
		return nil, err
	}
	h.opened = append(h.opened, p)
	if len(result.SeriesRoots) > 0 {
		if h.roots == nil {
			h.roots = make(map[*part][]bucketindex.SeriesRoot)
		}
		h.roots[p] = result.SeriesRoots
	}
	if result.ReferenceCatalog != nil {
		if h.references == nil {
			h.references = make(map[*part]*bucketindex.Index)
		}
		h.references[p] = result.ReferenceCatalog
	}
	return p, nil
}

func (h *repairHost) AdoptLocked(ctx context.Context, p *part, ent *bucketindex.Entry) error {
	p.minTime, p.maxTime = ent.MinTime, ent.MaxTime
	p.blocks, p.claim, p.level, p.term = ent.Blocks, ent.Claim, ent.Level, ent.Term
	if h.e.cfg.SeparateSeries {
		return nil // Open validated the part with its pinned descriptor snapshot.
	}

	if h.e.cfg.DiskSeries {
		_, err := h.e.prepareDiskPart(ctx, p)
		return err
	}
	_, err := h.e.registerPartIdentitiesLocked(ctx, ent.Prefix)

	return err
}

func (h *repairHost) SwapLocked(parts []*part, holes []bucketindex.Want) {
	h.next, h.e.pendingHoles = parts, holes
}

func (h *repairHost) stageSeriesDependencies(ctx context.Context) error {
	if len(h.roots) == 0 {
		return nil
	}
	ranges, mark := h.e.pendingMetricRanges, h.e.pendingMetricRefMark
	var roots []bucketindex.SeriesRoot
	seen := make(map[*bucketindex.Index]struct{}, len(h.references))
	for _, p := range h.next {
		roots = append(roots, h.roots[p]...)
		catalog := h.references[p]
		if catalog == nil {
			continue
		}
		if _, ok := seen[catalog]; ok {
			continue
		}
		seen[catalog] = struct{}{}
		var err error
		ranges, err = bucketindex.MergeMetricSeriesRanges(ranges, catalog.MetricSeriesRanges)
		if err != nil {
			return err
		}
		mark = max(mark, catalog.MetricRefHighWater)
	}
	if _, err := bucketindex.MergeMetricSeriesRanges(h.e.metricSeriesRanges, ranges); err != nil {
		return err
	}
	if err := h.e.installSeriesRootsLocked(ctx, roots); err != nil {
		return err
	}
	h.e.pendingMetricRanges, h.e.pendingMetricRefMark = ranges, mark
	return nil
}

func (h *repairHost) checkReferenceRepair(p *part, catalog *bucketindex.Index) error {
	if p.index.paged == nil || p.index.paged.compact == nil {
		return nil
	}
	matches := func(binding compactSidxBinding, ranges []bucketindex.MetricSeriesRange) bool {
		i, ok := slices.BinarySearchFunc(ranges, binding.root, compareMetricSeriesRange)
		return ok && ranges[i].First == binding.First && ranges[i].Count == binding.Count
	}
	for _, dictionary := range p.index.paged.compact {
		binding := dictionary.binding
		if !matches(binding, h.e.metricSeriesRanges) && (catalog == nil || !matches(binding, catalog.MetricSeriesRanges)) {
			return errors.Wrap(bucketindex.ErrCorrupt, "repair did not prove the metric reference range")
		}
	}
	return nil
}

func (h *repairHost) closeUnused() {
	if len(h.opened) == 0 {
		return
	}
	h.e.mu.RLock()
	defer h.e.mu.RUnlock()
	for _, p := range h.opened {
		if !slices.Contains(h.e.parts, p) && !slices.Contains(h.e.retiring, p) {
			p.closeReaders()
		}
	}
}
