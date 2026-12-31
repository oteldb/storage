package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/internal/sidecar"
	"github.com/oteldb/storage/internal/watermark"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func (p *part) sharedSeriesWorkspace(ctx context.Context, matchers int) (int64, error) {
	snapshot := p.acquireSeriesSnapshot(ctx)
	defer snapshot.release()
	n := buildbudget.Add(snapshot.workspace(matchers), 64<<10)
	n = buildbudget.Add(n, buildbudget.Add(memsize.MapBase,
		buildbudget.Mul(int64(p.index.seriesCount()), 2*memsize.MapEntry[signal.SeriesID, struct{}]())))
	stats, err := p.sharedStatsWorkspace(ctx, p.index.seriesCount())
	if err != nil {
		return 0, err
	}
	return buildbudget.Add(n, stats), nil
}

func (p *part) sharedStatsWorkspace(ctx context.Context, selected int) (int64, error) {
	if p.hasSF {
		return 0, nil
	}
	size, known, err := backend.NativeSizeOf(ctx, p.be, statsKey(p.prefix))
	if errors.Is(err, backend.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !known || size < 0 {
		return 0, errors.Wrap(readbudget.ErrExceeded, "cannot bound numeric series statistics")
	}
	n := p.index.seriesCount()
	if selected < n && size == statsPageSize(n) && backend.RangesNatively(ctx, p.be, statsKey(p.prefix)) {
		size = min(size, int64(4+statsPageCount(n)*4+sidecar.OrdinalFooterBytes+statsPageBytes*statsReadAheadPages))
	}
	entries := buildbudget.Mul(int64(min(selected, n)), 2*memsize.MapEntry[signal.SeriesID, SeriesAgg]())
	return buildbudget.Add(size, buildbudget.Add(2*memsize.MapBase, entries)), nil
}

// selectSharedDiskParts resolves global predicates once, retaining only identities in the read window.
func (p *enginePlan) selectSharedDiskParts(ctx context.Context, r fetch.Request,
	selected map[signal.SeriesID]diskSelection, withIdentity bool,
) error {
	snapshot, err := p.sharedQuerySnapshot()
	if err != nil {
		return err
	}
	defer snapshot.release()
	if len(snapshot.roots) == 0 {
		return nil
	}
	if err := p.selectionBudget.Reserve(64 << 10); err != nil {
		return err
	}
	defer p.selectionBudget.Release(64 << 10)
	hasCompact := slices.ContainsFunc(p.liveParts, func(part *part) bool {
		return part.index.paged != nil && part.index.paged.compact != nil
	})
	if hasCompact && p.reserveSelection(2*memsize.MapBase) == nil {
		p.compactHints = make(map[signal.SeriesID]compactLookupHint)
	}
	// Every root is held by a pinned part for the whole plan lifetime.
	err = snapshot.visitWithOrdinal(ctx, r.Matchers, func(id signal.SeriesID, raw []byte, hint compactLookupHint) error {
		if _, exists := selected[id]; exists {
			return nil
		}
		present, err := p.sharedNumericContains(ctx, id, hint)
		if err != nil || !present {
			return err
		}
		if err := p.addDiskSelection(selected, id, raw, withIdentity); err != nil {
			return err
		}
		if p.compactHints != nil && len(p.compactHints) < indexPageEntries &&
			p.reserveSelection(2*memsize.MapEntry[signal.SeriesID, compactLookupHint]()) == nil {
			p.compactHints[id] = hint
		}
		return nil
	})
	return err
}

func (p *enginePlan) sharedQuerySnapshot() (*seriesSnapshot, error) {
	snapshot := newSeriesSnapshot(nil)
	ok := false
	defer func() {
		if !ok {
			snapshot.release()
		}
	}()
	var roots map[bucketindex.SeriesRoot]struct{}
	for _, pt := range p.liveParts {
		if pt.sharedSeries == nil {
			continue
		}
		if roots == nil {
			if err := p.reserveSelection(2 * memsize.MapBase); err != nil {
				return nil, err
			}
			roots = make(map[bucketindex.SeriesRoot]struct{})
		}
		held := pt.sharedSeries.acquire()
		for _, root := range held.roots {
			if _, exists := roots[root.binding]; exists {
				continue
			}
			n := 2*memsize.MapEntry[bucketindex.SeriesRoot, struct{}]() + 2*memsize.Of[*seriesRootHandle]()
			if err := p.reserveSelection(n); err != nil {
				held.release()
				return nil, err
			}
			root.acquire()
			roots[root.binding] = struct{}{}
			snapshot.roots = append(snapshot.roots, root)
		}
		held.release()
	}
	ok = true
	return snapshot, nil
}

func (p *enginePlan) sharedNumericContains(ctx context.Context, id signal.SeriesID, hint compactLookupHint) (bool, error) {
	for _, pt := range p.liveParts {
		if pt.sharedSeries == nil {
			continue
		}
		_, present, err := pt.index.lookupWithCompactHint(pt.reader.ReaderContext(ctx), id, hint)
		if err != nil || present {
			return present, err
		}
	}
	return false, nil
}

func (p *enginePlan) selectSharedNumericMetadata(ctx context.Context, pt *part) error {
	workspace, err := pt.sharedStatsWorkspace(ctx, len(p.ids))
	if err != nil {
		return err
	}
	if err := p.selectionBudget.Reserve(workspace); err != nil {
		return err
	}
	defer p.selectionBudget.Release(workspace)
	stats, err := pt.sharedStatsFor(ctx, p.ids)
	if err != nil {
		return err
	}
	// Shared summaries are matched to SIDX before use. Aggregation never needs
	// the replication watermark, even when the summary is available.
	if len(stats) == 0 {
		return nil
	}
	if err := p.reserveSelection(2 * memsize.MapBase); err != nil {
		return err
	}
	metadata := make(map[signal.SeriesID]seriesindex.Metadata)
	p.diskMetadata[pt] = metadata
	for id, stat := range stats {
		if err := p.reserveSelection(2 * memsize.MapEntry[signal.SeriesID, seriesindex.Metadata]()); err != nil {
			return err
		}
		metadata[id] = seriesindex.Metadata{
			HasStats: true,
			Stats:    seriesindex.Stats{Count: stat.Rows, Sum: stat.Sum, Min: stat.Min, Max: stat.Max},
		}
	}
	return nil
}

func (p *part) visitSharedDiskSeries(ctx context.Context, matchers []fetch.Matcher,
	visit func(signal.SeriesID, []byte, seriesindex.Metadata) error,
) error {
	stats, err := p.sharedSeriesStats(ctx)
	if err != nil {
		return err
	}
	seen := make(map[signal.SeriesID]struct{})
	snapshot := p.acquireSeriesSnapshot(ctx)
	defer snapshot.release()
	return snapshot.visit(ctx, matchers, func(id signal.SeriesID, raw []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, duplicate := seen[id]; duplicate {
			return nil
		}
		meta, present, err := p.sharedSeriesMetadata(ctx, id)
		if err != nil || !present {
			return err
		}
		seen[id] = struct{}{}
		if stat, ok := stats[id]; ok {
			meta.HasStats = true
			meta.Stats = seriesindex.Stats{Count: stat.Rows, Sum: stat.Sum, Min: stat.Min, Max: stat.Max}
		}
		return visit(id, raw, meta)
	})
}

// diskSeriesLookupRaw borrows a checked descriptor only for the callback's lifetime.
func (p *part) diskSeriesLookupRaw(ctx context.Context, id signal.SeriesID, visit func([]byte) error) (bool, error) {
	present, err := p.index.has(p.reader.ReaderContext(ctx), id)
	if err != nil || !present {
		return false, err
	}
	if p.sharedSeries != nil {
		snapshot := p.acquireSeriesSnapshot(ctx)
		defer snapshot.release()
		found, err := snapshot.lookup(ctx, id, visit)
		if err == nil && !found {
			return false, errors.Wrap(seriesindex.ErrCorrupt, "shared descriptor missing numeric series")
		}
		return found, err
	}
	s, _, found, err := p.lookupDiskSeries(ctx, id)
	if err != nil || !found {
		return false, err
	}
	if err := visit(s.AppendHashInput(nil)); err != nil {
		return false, err
	}
	return true, nil
}

func (p *part) lookupSharedDiskSeries(ctx context.Context, id signal.SeriesID) (signal.Series, seriesindex.Metadata, bool, error) {
	meta, present, err := p.sharedSeriesMetadata(ctx, id)
	if err != nil || !present {
		return signal.Series{}, seriesindex.Metadata{}, false, err
	}
	var identity signal.Series
	found, err := p.diskSeriesLookupRaw(ctx, id, func(raw []byte) error {
		var err error
		var used int
		identity, used, err = signal.DecodeSeries(bytes.Clone(raw))
		if err != nil || used != len(raw) || identity.Hash() != id {
			return errors.Wrap(seriesindex.ErrCorrupt, "shared descriptor canonical ID")
		}
		return nil
	})
	if err != nil || !found {
		return signal.Series{}, seriesindex.Metadata{}, false, err
	}
	stats, err := p.sharedStatsFor(ctx, []signal.SeriesID{id})
	if err != nil {
		return signal.Series{}, seriesindex.Metadata{}, false, err
	}
	if stat, ok := stats[id]; ok {
		meta.HasStats = true
		meta.Stats = seriesindex.Stats{Count: stat.Rows, Sum: stat.Sum, Min: stat.Min, Max: stat.Max}
	}
	return identity, meta, true, nil
}

func (p *part) sharedSeriesMetadata(ctx context.Context, id signal.SeriesID) (seriesindex.Metadata, bool, error) {
	ctx = p.reader.ReaderContext(ctx)
	pos, present, err := p.index.position(ctx, id)
	if err != nil || !present {
		return seriesindex.Metadata{}, false, err
	}
	r, err := p.sharedWatermarkReader(ctx)
	if err != nil {
		return seriesindex.Metadata{}, false, err
	}

	covered, found, err := r.LookupSeries(ctx, id, pos)
	if err != nil {
		return seriesindex.Metadata{}, false, err
	}
	if !found {
		return seriesindex.Metadata{}, false, errors.Wrap(seriesindex.ErrCorrupt, "numeric watermark missing series")
	}
	return seriesindex.Metadata{Covered: covered}, true, nil
}

func (p *part) sharedWatermarkReader(ctx context.Context) (*watermark.Reader, error) {
	var err error
	p.diskWatermarkMu.Lock()
	r := p.diskWatermark
	if r == nil {
		r, err = p.openPartWatermarks(ctx)
		if err == nil {
			p.diskWatermark = r
		}
	}
	p.diskWatermarkMu.Unlock()
	if err != nil {
		return nil, errors.Wrap(err, "open numeric series watermark")
	}
	return r, nil
}

func (p *part) sharedSeriesStats(ctx context.Context) (map[signal.SeriesID]SeriesAgg, error) {
	return p.sharedStatsFor(ctx, nil)
}

//nolint:nilnil // Missing or corrupt optional statistics fall back to sample decoding.
func (p *part) sharedStatsFor(ctx context.Context, selected []signal.SeriesID) (map[signal.SeriesID]SeriesAgg, error) {
	if p.hasSF {
		return nil, nil
	}
	ctx = p.reader.ReaderContext(ctx)
	stats, err := p.readSharedStats(ctx, selected)
	if errors.Is(err, errStatsCorrupt) || errors.Is(err, errStatsUnverified) || errors.Is(err, backend.ErrNotExist) {
		return nil, nil
	}
	return stats, err
}

func (p *part) readSharedStats(ctx context.Context, selected []signal.SeriesID) (map[signal.SeriesID]SeriesAgg, error) {
	key := statsKey(p.prefix)
	if selected != nil && p.index.seriesCount() > statsPageRows && backend.RangesNatively(ctx, p.be, key) {
		header, err := backend.ReadPageView(ctx, p.be, key, 0, 4)
		if err != nil {
			return nil, err
		}
		if len(header) == 4 && binary.BigEndian.Uint32(header) == statsPageMagic {
			return p.selectedPagedStats(ctx, selected, nil)
		}
	}
	raw, err := backend.ReadUncached(ctx, p.be, key)
	if err != nil {
		return nil, err
	}
	if len(raw) < 8 {
		return nil, errStatsCorrupt
	}
	switch binary.BigEndian.Uint32(raw) {
	case statsPageMagic:
		if selected != nil {
			return p.selectedPagedStats(ctx, selected, raw)
		}
		return p.decodePagedStats(ctx, raw)
	case statsOrdinalMagic:
		if selected != nil {
			return p.selectedOrdinalStats(ctx, raw, selected)
		}
		return p.decodePartStats(ctx, raw)
	}
	count, used := binary.Uvarint(raw[4 : len(raw)-4])
	if used <= 0 || count != uint64(p.index.seriesCount()) || count > uint64((len(raw)-8)/41) {
		return nil, errStatsCorrupt
	}
	stats, err := decodeSelectedSeriesStats(raw, selected)
	if err != nil || selected == nil {
		return stats, err
	}
	// Legacy ID-bearing stats are not bound to SIDX. Check membership before
	// allowing a summary to stand in for a run lookup.
	return stats, p.checkLegacyStatsMembership(ctx, selected, stats)
}

func (p *part) checkLegacyStatsMembership(ctx context.Context, selected []signal.SeriesID, stats map[signal.SeriesID]SeriesAgg) error {
	var cursor sidxPositionCursor
	for _, id := range selected {
		if _, ok := stats[id]; !ok {
			continue
		}
		_, found, err := cursor.position(ctx, p.index, id)
		if err != nil {
			return err
		}
		if !found {
			delete(stats, id)
		}
	}
	return nil
}

func (p *part) validateSharedSeriesIDs(ctx context.Context) error {
	if p.sharedSeries == nil {
		return errors.Wrap(seriesindex.ErrCorrupt, "empty shared numeric part")
	}
	snapshot := p.acquireSeriesSnapshot(ctx)
	defer snapshot.release()
	return p.validateSharedSeriesAgainst(ctx, snapshot)
}

func (p *part) validateSharedSeriesAgainst(ctx context.Context, snapshot *seriesSnapshot) error {
	count := p.index.seriesCount()
	if count == 0 || snapshot == nil {
		return errors.Wrap(seriesindex.ErrCorrupt, "empty shared numeric part")
	}
	words := 1 + (count-1)/64
	resident, open := watermark.MemoryBound()
	n := buildbudget.Add(int64(words)*8, max(resident, open))
	if index := p.index.paged; index != nil {
		n = buildbudget.Add(n, int64(min(count, indexPageEntries)*index.entryWidth()))
	}
	budget := readbudget.From(ctx)
	if err := budget.Reserve(n); err != nil {
		return err
	}
	defer budget.Release(n)

	rowsCtx := p.reader.ReaderContext(ctx)
	coverage, err := p.sharedWatermarkReader(rowsCtx)
	if err != nil {
		return err
	}
	var cursor watermark.Cursor
	cursor.Reset(rowsCtx, coverage)
	seen := make([]uint64, words)
	remaining := count
	for _, root := range snapshot.roots {
		r, err := root.run.NewReader(ctx)
		if err != nil {
			return err
		}
		found, err := p.validateSharedRootIDs(rowsCtx, r, &cursor, seen)
		closeErr := r.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		remaining -= found
		if remaining == 0 {
			return nil
		}
	}
	return errors.Wrap(seriesindex.ErrCorrupt, "shared descriptors do not cover numeric part")
}

func (p *part) validateSharedRootIDs(
	ctx context.Context, r *seriestable.Reader, cursor *watermark.Cursor, seen []uint64,
) (int, error) {
	found := 0
	ids := p.diskRowIDs(ctx)
	// SIDX row IDs arrive in the same order used to write the bound watermarks.
	for ordinal := 0; ids.Next(); ordinal++ {
		word, bit := ordinal/64, uint64(1)<<uint(ordinal%64)
		if seen[word]&bit != 0 {
			continue
		}
		id := ids.At()
		if _, ok, err := r.LookupRaw(id); err != nil {
			return 0, err
		} else if !ok {
			continue
		}
		entry, err := cursor.AtSeries(ordinal, id)
		if err != nil {
			return 0, err
		}
		if entry.ID != id {
			return 0, errors.Wrap(seriesindex.ErrCorrupt, "numeric watermark IDs disagree with SIDX")
		}
		seen[word] |= bit
		found++
	}
	return found, ids.Err()
}
