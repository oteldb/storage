package engine

import (
	"context"
	"encoding/binary"
	"slices"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/indexcommit"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/repair"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/signal"
)

// The engine maintains a [bucketindex] alongside its parts so the part set is durable and a
// node can reconstruct it from the object store without local state (the object-store-native
// read path). The index is rewritten on every flush and merge, through the backend's
// compare-and-swap, so two writers over one prefix cannot overwrite each other's parts.

// indexKey is the backend key of this engine's bucket index.
func (e *Engine) indexKey() string {
	return e.cfg.Prefix + "/" + bucketindex.Object
}

// seriesKey is the backend key of this engine's persisted identity index (the series
// labels). Parts store only series ids; the labels needed to resolve matchers and to label
// fetched batches live here, so a stateless reader can rebuild the postings/series index
// without the (local) WAL.
func (e *Engine) seriesKey() string { return e.cfg.Prefix + "/series.bin" }

// indexCommitAttempts bounds the reload-and-retry loop of [Engine.updateIndexLocked]. A retry
// only happens after a rival writer committed, so the loop makes progress; the bound is there so
// pathological contention ends in a reported error instead of an unbounded spin. Exhausting it
// fails the flush or merge that asked for the commit, which is the point: a part whose entry
// never landed is unreachable, and reporting success over it is what loses data.
const indexCommitAttempts = 8

// updateIndexLocked commits a bucket index matching the engine's current parts, conditionally on
// the version this engine last saw. A rival writer over the same prefix (a shared object store,
// where every replica of a shard writes one index object) makes the commit fail rather than
// overwrite: the loser then rebases on what was committed and tries again, so neither writer's
// part is dropped from the index that survives. It is a no-op for a head-only engine (no
// backend), and refused while the engine is fenced ([Engine.fenceLocked]). Caller holds e.mu.
func (e *Engine) updateIndexLocked(ctx context.Context) error {
	return e.commitIndexLocked(ctx, e.parts, e.flushedEpoch, e.term(), nil)
}

// commitIndexLocked is [Engine.updateIndexLocked] for an operation that began under ownership term
// stamp. Every attempt first passes the tenure fence ([Engine.tenureLocked]), so a writer displaced
// while the operation ran — or one a rebase shows a later tenure has overtaken — commits nothing.
// A guard runs before each attempt and after rebases, retaining writer ownership through the CAS
// so acknowledged head admissions cannot invalidate a rollup after validation. Readers proceed.
// Unguarded publications admit ingestion during I/O. Caller holds e.mu.
func (e *Engine) commitIndexLocked(ctx context.Context, parts []*part, epoch, stamp uint64, guard func() error) error {
	if err := e.validateSeparateSeries(); err != nil {
		return err
	}
	if e.cfg.Backend == nil {
		return nil
	}

	if err := e.fenceLocked(); err != nil {
		return err
	}

	for range indexCommitAttempts {
		if err := e.tenureLocked(stamp); err != nil {
			return err
		}

		if guard != nil {
			if err := guard(); err != nil {
				return err
			}
		}
		landed, err := e.commitOnceLocked(ctx, parts, epoch, guard != nil)
		if err != nil || landed {
			return err
		}

		if err := e.adoptIndexLocked(ctx); err != nil {
			return err
		}

		if guard != nil {
			if err := guard(); err != nil {
				return err
			}
		}
	}

	return errors.Wrapf(bucketindex.ErrConflict,
		"commit bucket index after %d attempts", indexCommitAttempts)
}

// commitOnceLocked makes one conditional write of the index this engine would commit now, reporting
// whether it landed; a lost race is not an error. Caller holds e.mu.
func (e *Engine) commitOnceLocked(ctx context.Context, parts []*part, epoch uint64, guarded bool) (bool, error) {
	publishedRoots := e.seriesTable
	ix := e.nextIndexLocked(ctx, parts, epoch)
	if err := e.assignMetricSeriesRangesLocked(ix); err != nil {
		return false, err
	}

	var version backend.Version
	save := func() (err error) {
		version, err = indexcommit.Save(ctx, ix, e.cfg.Backend, e.indexKey(), e.indexVersion)
		return err
	}
	var err error
	if guarded {
		err = e.mu.WithReaders(save)
	} else {
		err = e.mu.WithWriters(save)
	}
	if err != nil {
		if errors.Is(err, bucketindex.ErrConflict) {
			return false, nil
		}

		return false, errors.Wrap(err, "save bucket index")
	}

	e.indexVersion = version
	e.compactMetricMetadata = ix.CompactMetricMetadata
	e.metricFeatures = ix.MetricFeatures
	e.metricRefHighWater = ix.MetricRefHighWater
	e.metricSeriesRanges = ix.MetricSeriesRanges
	e.pendingMetricRanges, e.pendingMetricRefMark = nil, 0
	if publishedRoots != nil {
		for _, root := range publishedRoots.roots {
			root.published.Store(true)
			if e.cfg.PrivateSeriesBackend {
				root.durable = true
			}
		}
	}
	// Only a commit that landed discharges a want: the obligation is dropped from the engine's own
	// list here, never while building an index that may not be written.
	e.wants = ix.Wanted
	e.pendingWants, e.adoptedWants = nil, nil
	// Same rule for the blocks this attempt allocated: a part numbered before its CAS landed would
	// hold a block the winner took, and the retry would not re-allocate.
	for i := range e.pendingBlocks {
		a := &e.pendingBlocks[i]
		a.part.blocks, a.part.claim, a.part.level, a.part.term = a.blocks, a.claim, a.level, a.term
		a.part.pending = nil
	}

	e.pendingBlocks = nil
	e.holes, e.lostParts = ix.Holes(), ix.LostParts
	e.allocated = ix.AllocatedBlocks
	e.catalog = ix.Catalog
	e.pendingHoles = nil
	if e.cfg.SeparateSeries {
		e.rebindSeriesPartsLocked(parts, ix.SeriesRoots, len(ix.RetiredSeriesRoots))
	}

	return true, nil
}

// adoptIndexLocked rebases this engine on the index a rival writer committed: it takes that
// index's version (so the retry conditions on it), raises the generation above the rival's (so
// the retry supersedes rather than reads as stale), and records the entries the rival added as
// [Engine.foreign] so the retry carries them instead of dropping them. Caller holds e.mu.
func (e *Engine) adoptIndexLocked(ctx context.Context) error {
	var ix *bucketindex.Index
	var version backend.Version
	err := e.mu.WithWriters(func() (err error) {
		ix, version, err = bucketindex.LoadVersioned(ctx, e.cfg.Backend, e.indexKey())
		return err
	})
	if err != nil {
		e.countCorrupt(ctx, err, "bucket_index", obs.CorruptFatal)

		return errors.Wrap(err, "reload bucket index")
	}
	if err := e.validateMetricIDCatalog(ix, version); err != nil {
		return err
	}
	roots, err := e.prepareCatalogSeriesRoots(ctx, ix)
	if err != nil {
		return err
	}
	if err := e.installSeriesSnapshotLocked(roots, ix.RetiredSeriesRoots); err != nil {
		return err
	}

	e.indexVersion = version
	e.compactMetricMetadata = ix.CompactMetricMetadata
	e.metricFeatures = ix.MetricFeatures
	e.adoptAssignedHighWater(ix)
	e.metricRefHighWater = max(e.metricRefHighWater, ix.MetricRefHighWater)
	e.metricSeriesRanges = ix.MetricSeriesRanges
	if ix.Generation.Compare(e.generation) > 0 {
		e.generation = ix.Generation
	}

	// The rival's slots, not this engine's watermark: e.flushedEpoch counts this node's own
	// flushes and nothing another writer committed can say anything about it.
	e.epochs, e.anonEpoch = ix.Epochs, ix.FlushedEpoch

	// The rival's wants are obligations over the same prefix, and this engine's commit is about to
	// rewrite the object holding them. They are unioned with this engine's rather than replacing
	// them: the losing commit never landed, so whatever it was going to record is still owed. A
	// want either side has already met is dropped again by the trim in [Engine.nextIndexLocked].
	merged := bucketindex.Index{Wanted: e.wants}
	for i := range ix.Wanted {
		merged.RecordWant(ix.Wanted[i])
	}

	e.wants = merged.Wanted

	// A rival's holes are this shard's losses too, and its loss count is a fact this commit must
	// not walk back: the counter only ever rises.
	e.holes = mergeHoles(e.holes, ix.Holes())
	e.lostParts = max(e.lostParts, ix.LostParts)
	e.allocated = bucketindex.MaxBlock(e.allocated, ix.AllocatedBlocks)
	e.catalog = bucketindex.MergeLineage(e.catalog, ix.Catalog)

	e.foreign = foreignEntries(ix.Entries, e.indexed, e.removals, e.wants)
	if err := e.openForeignLocked(ctx); err != nil {
		return err
	}
	if e.cfg.DiskSeries {
		if err := e.rebuildDiskStateLocked(ctx); err != nil {
			e.loadErr = err
			return err
		}
	}

	return nil
}

// mergeHoles unions the holes a rival writer committed into this engine's, keyed by prefix.
func mergeHoles(cur, other []bucketindex.Entry) []bucketindex.Entry {
	ix := bucketindex.Index{Entries: slices.Clone(cur)}
	for i := range other {
		ix.Add(other[i])
	}

	return ix.Entries
}

// openForeignLocked opens the parts of the entries this engine adopted, so the part set it can
// serve matches the index it is about to commit — the index names them, and until they are open
// only [Engine.LoadParts] would make them readable (#398).
//
// Already-open handles are reused, so a commit retrying under contention re-reads nothing, and one
// that cannot be opened (a rival that merged it away between the two commits) is left out of the
// readable set but kept in the index: the entry is what keeps the part reachable, and only its
// writer knows whether it is still live. Caller holds e.mu.
func (e *Engine) openForeignLocked(ctx context.Context) error {
	if len(e.foreign) == 0 {
		for _, p := range e.foreignParts {
			p.closeReaders()
		}
		e.foreignParts = nil

		return nil
	}

	open := make(map[string]*part, len(e.foreign))

	for i := range e.foreign {
		ent := &e.foreign[i]
		if p, ok := e.foreignParts[ent.Prefix]; ok {
			open[ent.Prefix] = p
			fillRollup(ent, p)

			continue
		}

		var p *part
		openCtx := withCompactSidxRepair(withCompactSidxRoots(ctx, e.seriesTable), e.cfg.RepairSeriesRoot)
		err := e.mu.WithWriters(func() (err error) {
			p, err = e.openPart(openCtx, ent.Prefix)
			return err
		})
		if err != nil {
			if e.cfg.DiskSeries {
				e.loadErr = err
				return errors.Wrap(err, "open adopted disk part")
			}
			zctx.From(ctx).Debug("adopted part is not readable here",
				zap.String("prefix", ent.Prefix), zap.Error(err))
			e.countCorrupt(ctx, err, "part", obs.CorruptTolerated)

			continue
		}

		p.minTime, p.maxTime = ent.MinTime, ent.MaxTime
		if e.cfg.SeparateSeries {
			if err := attachSharedSeriesFrom(p, e.seriesTable); err != nil {
				p.closeReaders()
				return err
			}
		}
		open[ent.Prefix] = p
		fillRollup(ent, p)

		if e.cfg.DiskSeries {
			if _, err := e.prepareDiskPart(ctx, p); err != nil {
				e.loadErr = err
				return errors.Wrap(err, "prepare adopted part identities")
			}
		} else if _, err := e.registerPartIdentities(ctx, ent.Prefix, true); err != nil {
			zctx.From(ctx).Debug("adopted part identities are not readable here", zap.String("prefix", ent.Prefix), zap.Error(err))
		}
	}

	for prefix, p := range e.foreignParts {
		if open[prefix] != p {
			p.closeReaders()
		}
	}
	e.foreignParts = open
	return nil
}

// readablePartsLocked is the part set a query may read: this engine's own, plus the ones it
// adopted from a rival writer's index. The two are kept apart because only the first are this
// engine's to merge, remove or delete — but both are named by the index it committed, so both must
// answer a read. Caller holds e.mu.
func (e *Engine) readablePartsLocked() []*part {
	if len(e.foreignParts) == 0 {
		return e.parts
	}

	out := make([]*part, 0, len(e.parts)+len(e.foreignParts))
	out = append(out, e.parts...)

	for _, p := range e.foreignParts {
		out = append(out, p)
	}

	e.sortPressureParts(out)
	return out
}

// nextIndexLocked builds the index state this engine wants committed and advances the
// bookkeeping the next one is diffed against. Caller holds e.mu.
func (e *Engine) nextIndexLocked(ctx context.Context, parts []*part, epoch uint64) *bucketindex.Index {
	// The generation advances on every write, including one that only removes parts — which is
	// the whole point of it, since that is exactly the rewrite the part names cannot express.
	e.generation = e.generation.Next(e.term())

	ix := &bucketindex.Index{
		// The watermark goes into this writer's own slot, and every other writer's is carried
		// through untouched: they count flushes of WALs this engine has never seen, and a commit
		// that stamped its own number over one of them would make that node replay records its
		// parts already hold, or skip records it still holds only in memory (#397).
		FlushedEpoch:          e.anonEpoch,
		Epochs:                slices.Clone(e.epochs),
		Generation:            e.generation,
		SeriesRoots:           e.seriesTable.bindings(),
		CompactMetricMetadata: e.compactMetricMetadata || (e.cfg.SeparateSeries && e.fixedHeadRotation() && e.commitOwnedRotation()),
		RetiredSeriesRoots:    slices.Clone(e.seriesRetired),
		MetricFeatures:        e.metricFeatures,
		MetricRefHighWater:    e.metricRefHighWater,
	}
	if e.cfg.SeparateSeries && e.cfg.Term != nil {
		ix.MetricFeatures |= bucketindex.MetricFeatureSharedSeries
	}
	if e.uses64BitMetricIDs() {
		ix.MetricFeatures |= bucketindex.MetricFeatureAssignedIDs
		if e.cfg.WAL != nil {
			ix.MetricFeatures |= bucketindex.MetricFeatureAssignedWALReuse
			if e.cfg.PrivateSeriesBackend && e.cfg.PrivateCatalogWAL {
				ix.MetricFeatures |= bucketindex.MetricFeaturePrivateCatalogWAL
			}
		}
		ix.MetricCollisionHighWater = signal.MetricSeriesID(e.assignedHighWater.Load())
		ix.CompactMetricMetadata = false
	}
	if e.cfg.PackedWAL && e.cfg.WAL != nil && e.cfg.SeparateSeries && e.fixedHeadRotation() {
		ix.MetricFeatures |= bucketindex.MetricFeaturePackedWAL
		if e.cfg.MetricSeriesReferences && e.commitOwnedRotation() {
			ix.MetricFeatures |= bucketindex.MetricFeatureCompactReferenceWAL
		}
	}
	ix.SetWriterEpoch(e.cfg.WriterID, epoch, e.generation)
	ix.Epochs = bucketindex.TrimWriters(ix.Epochs, e.cfg.WriterID, bucketindex.MaxWriters)
	e.epochs, e.anonEpoch = ix.Epochs, ix.FlushedEpoch

	// A rival writer's entries go in first, so this engine's own parts win any prefix collision.
	for i := range e.foreign {
		ix.Add(e.foreign[i])
	}

	// Block numbers are allocated here, per attempt, because a rival's entries are only known
	// after a rebase: allocating once and reusing it across retries would hand a part a block the
	// winner already claimed. The assignments are held, not applied — see [Engine.updateIndexLocked].
	alloc := bucketindex.NewAllocator(e.nextBlockLocked(ix, parts))

	var assigned []blockAssignment

	live := make(map[string]struct{}, len(parts))

	for _, p := range parts {
		blocks, claim, level, term := p.blocks, p.claim, p.level, p.term
		if plan := p.pending; plan != nil {
			blocks, claim = alloc.Assign(plan)
			level, term = plan.Level, alloc.Term()

			assigned = append(assigned, blockAssignment{part: p, blocks: blocks, claim: claim, level: level, term: term})
		}

		ix.Add(bucketindex.Entry{
			Prefix: p.prefix, MinTime: p.minTime, MaxTime: p.maxTime,
			Blocks: blocks, Claim: claim, Level: level, Term: term, Rollup: entryRollup(p),
		})
		live[p.prefix] = struct{}{}
	}

	// The last block handed out, over every source this attempt considered — so the mark only ever
	// rises, and a shard whose live set has since emptied never renumbers over a part it once held.
	ix.AllocatedBlocks = alloc.Mark()

	e.pendingBlocks = assigned

	// A part the last index named and this one does not was removed here, and says so. Absence
	// on its own is not evidence — a part missing from an index is either one a merge consumed
	// or one the node lost, and a reader cannot tell those apart without being told.
	for prefix := range e.indexed {
		if _, ok := live[prefix]; !ok {
			e.removals = append(e.removals, bucketindex.Removal{Prefix: prefix, Generation: e.generation})
		}
	}

	// A hole is revoked by the part turning up, so the trim runs against the entries this commit
	// publishes: every path that commits the data back — a repair fetch, a rival's entry adopted
	// under CAS, a merge — replaces the hole as a side effect of the commit. What survives counts
	// as indexed, or the next commit would read it as a removal.
	ix.LostParts = e.lostParts

	trimmed := bucketindex.TrimHoles(slices.Clone(e.holes), ix.Entries, e.catalog...)
	for i := range trimmed {
		ix.Add(trimmed[i])
		live[trimmed[i].Prefix] = struct{}{}
	}

	// Acknowledging a loss is one index mutation, so the hole, the want it discharges and the
	// data-loss counter all land in the same CAS commit — or none of them do.
	for i := range e.pendingHoles {
		w := &e.pendingHoles[i]
		live[w.Prefix] = struct{}{}
		ix.RecordHole(*w)
	}

	e.removals = bucketindex.TrimRemovals(e.removals, live, bucketindex.MaxRemovals)
	ix.Removed = e.removals
	e.indexed = live

	// The same commit that drops an unreadable part from Entries states the obligation to get it
	// back: a part leaves Entries only into Removed or into Wanted, and one CAS commit carries both
	// halves, so no crash can land the drop without the want.
	ix.Wanted = slices.Clone(e.wants)

	for i := range e.pendingWants {
		w := e.pendingWants[i]
		w.Generation = e.generation
		ix.RecordWant(w)
	}

	// Adopted obligations are stated at this engine's own generation too: they name a part this
	// index never held, so the discovering peer's generation says nothing about when this node
	// came to owe it.
	for i := range e.adoptedWants {
		w := e.adoptedWants[i]
		w.Generation = e.generation
		ix.RecordWant(w)
	}

	// Committing a part is what discharges a want, so the trim runs against the entries this
	// commit publishes: a want naming a part the index holds again, or one a live part contains,
	// is repaired by the act of writing this index.
	ix.Wanted = bucketindex.TrimWants(ix.Wanted, ix.Entries, e.catalog...)

	// The lineage of every group this commit publishes joins the catalog here, and reaches e.catalog
	// only if the commit lands: a group run a lost attempt allocated may be handed to other parts.
	ix.Catalog = slices.Clone(e.catalog)
	if over := ix.RecordLineage(); over > 0 && e.lineageWarned.CompareAndSwap(false, true) {
		zctx.From(ctx).Warn("lineage catalog holds more reachable groups than its target; none is aged out",
			zap.String("prefix", e.cfg.Prefix), zap.Int("over", over), zap.Int("target", bucketindex.MaxLineage))
	}

	// Past the horizon the node needs the wholesale adoption cluster/partsync performs, not
	// part-by-part repair. The wants stay either way: each is the only record that its part is
	// owed, and the read policy disclaims over them.
	if len(ix.Wanted) > bucketindex.MaxWants {
		zctx.From(ctx).Warn("outstanding repairs exceed the part-by-part repair horizon",
			zap.String("prefix", e.cfg.Prefix), zap.Int("wanted", len(ix.Wanted)),
			zap.Int("horizon", bucketindex.MaxWants))
	}

	return ix
}

// foreignEntries returns the entries of a committed index that belong to another writer: neither
// a part this engine has ever indexed nor one it removed. Only that writer knows whether they are
// still live, so this engine's job is to carry them across its own commits — an entry dropped
// here leaves durable part objects unreferenced, and the next open-time orphan sweep deletes them.
func foreignEntries(
	entries []bucketindex.Entry, indexed map[string]struct{},
	removals []bucketindex.Removal, wants []bucketindex.Want,
) []bucketindex.Entry {
	var out []bucketindex.Entry

	for i := range entries {
		e := &entries[i]

		// A hole is carried through [Engine.holes], which is also what re-attempts and revokes it;
		// letting one in here would commit it twice and try to open objects that do not exist.
		if e.Hole {
			continue
		}

		if _, ours := indexed[e.Prefix]; ours {
			continue
		}

		if slices.ContainsFunc(removals, func(r bucketindex.Removal) bool { return r.Prefix == e.Prefix }) {
			continue
		}

		// A part this engine already found unreadable is not adopted back: carrying its entry
		// forward would put it in Entries again and discharge the want that names it, leaving the
		// index pointing at bytes no one has.
		if slices.ContainsFunc(wants, func(w bucketindex.Want) bool { return w.Prefix == e.Prefix }) {
			continue
		}

		out = append(out, *e)
	}

	return out
}

// LoadParts reconstructs the engine's durable state from the object store: the part set from
// the bucket index, and the series identity index (postings + labels) from the persisted
// identity object. It is how a fresh engine over an existing prefix serves reads with no
// in-memory state carried over from the writer (the stateless read path); typically called
// once after [New] during recovery. WAL [Engine.Replay] is complementary — it restores the
// unflushed head samples — but is not required to query flushed data.
//
// It replaces any current parts. A head-only engine (no backend) is a no-op. It assumes this node owns the prefix — it
// sweeps the part objects the index does not name (see [Engine.sweepOrphansLocked]) and commits a
// want for each part the index names that is not there.
func (e *Engine) LoadParts(ctx context.Context) error {
	e.identityMu.RLock()
	defer e.identityMu.RUnlock()
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.loadPartsLocked(ctx, loadOwner)
}

// LoadPartsUnclaimed is [Engine.LoadParts] for a node whose authority over the prefix is not yet
// established (a cluster node recovering before it holds any claim): a part the index names but the
// backend lacks becomes a pending want, committed by the first commit this engine makes as a writer
// rather than now. Reads over it disclaim meanwhile ([Engine.WantOverlaps]).
func (e *Engine) LoadPartsUnclaimed(ctx context.Context) error {
	if e.cfg.SeparateSeries {
		if e.cfg.PrivateSeriesBackend {
			e.identityMu.RLock()
			defer e.identityMu.RUnlock()
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.loadPartsLocked(ctx, loadPrivateRecovery)
		}
		if !e.cfg.SharedSeriesBackend {
			return errors.New("engine: separate series does not support unclaimed loads")
		}
		// The active owner may still publish roots and sample parts absent from our snapshot.
		return e.LoadPartsReadOnly(ctx)
	}
	e.identityMu.RLock()
	defer e.identityMu.RUnlock()
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.loadPartsLocked(ctx, loadUnclaimed)
}

// LoadPartsReadOnly is [Engine.LoadParts] for an engine that must never mutate its prefix: it
// sweeps no orphan objects and commits no index, so opening over a data directory leaves every
// object in it untouched. A part the index names but the backend lacks becomes a pending want that
// reads disclaim ([Engine.WantOverlaps]), never a repair commit. It is what backs
// storage.WithReadOnly (backup, verification, offline inspection).
func (e *Engine) LoadPartsReadOnly(ctx context.Context) error {
	e.identityMu.RLock()
	defer e.identityMu.RUnlock()
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.loadPartsLocked(ctx, loadReplica)
}

// loadMode is what a load may do about a part the index names but the backend does not hold.
type loadMode uint8

const (
	// loadReplica keeps the part as a pending want and sweeps nothing: a replica shares the prefix
	// with the owner, whose in-flight (not yet committed) part must not be deleted underneath it.
	// The want reaches an index only through the first commit this engine makes as a writer.
	loadReplica loadMode = iota
	// loadUnclaimed sweeps orphans and keeps the part as a pending want for the engine's first
	// commit, which only an owner makes.
	loadUnclaimed
	// loadOwner sweeps orphans and commits the want at once.
	loadOwner
	// loadPrivateRecovery restores the local WAL position while unavailable descriptors fence the shard.
	loadPrivateRecovery
	// loadReplicaRefresh allows incremental accounting during ordinary replica refresh.
	loadReplicaRefresh
)

// livePart resolves the handle for ent, taking it out of open (the previous load's part set) when
// that handle can be reused: one whose objects are still present and that already carries everything
// ent records ([part.matchesEntry]). A published handle is read off the lock, so it is never written;
// any other prefix the index names gets a fresh handle. A part whose objects are gone is left in open
// (it counts as dropped) and reported through [partGone], which the caller turns into a repair want.
func (e *Engine) livePart(
	ctx context.Context, ent *bucketindex.Entry, open map[string]*part, roots *seriesSnapshot,
) (*part, error) {
	if p := open[ent.Prefix]; p != nil && p.matchesEntry(ent) &&
		(!e.cfg.DiskSeries || !errors.Is(e.loadErr, seriesindex.ErrCorrupt)) {
		live, err := block.PartPresent(ctx, e.cfg.Backend, ent.Prefix)
		if err != nil {
			return nil, errors.Wrapf(err, "probe part %q", ent.Prefix)
		}

		if live {
			delete(open, ent.Prefix)

			return p, nil
		}
	}

	openCtx := withCompactSidxRepair(withCompactSidxRoots(ctx, roots), e.cfg.RepairSeriesRoot)
	p, err := e.openPart(openCtx, ent.Prefix)
	if err != nil {
		return nil, errors.Wrapf(err, "open part %q", ent.Prefix)
	}
	if e.cfg.SeparateSeries {
		if err := attachSharedSeriesFrom(p, roots); err != nil {
			p.closeReaders()
			return nil, err
		}
	}

	// The handle this one replaces names a part that is still live, so it is not a dropped one.
	delete(open, ent.Prefix)

	p.minTime, p.maxTime = ent.MinTime, ent.MaxTime
	p.blocks, p.claim, p.level, p.term = ent.Blocks, ent.Claim, ent.Level, ent.Term

	return p, nil
}

// matchesEntry reports whether p already carries every field ent records about it, with no identity
// still pending, so reusing it needs no write.
func (p *part) matchesEntry(ent *bucketindex.Entry) bool {
	return p.pending == nil && p.minTime == ent.MinTime && p.maxTime == ent.MaxTime &&
		p.level == ent.Level && p.term == ent.Term && p.blocks.Equal(ent.Blocks) && p.claim.Equal(ent.Claim)
}

// indexLoad is the state a load replaces, read and opened into locals so that a load failing
// anywhere before [Engine.adoptLoadLocked] leaves the engine exactly as it was.
type indexLoad struct {
	ix      *bucketindex.Index
	roots   *seriesSnapshot
	version backend.Version
	parts   []*part
	indexed map[string]struct{}
	holes   []bucketindex.Entry
	lost    []bucketindex.Want
	// dropped reports that a handle the engine held is neither in the new set nor carried.
	dropped bool
	// carried reports that parts holds flushed parts whose commit never landed.
	carried bool
	// replaced reports that a previous handle could no longer be reused.
	replaced bool
}

// corruptLoadsBeforeWant is how many consecutive loads must find a part corrupt before the next one
// records it as a repair want: a manifest is written once, whole, as the part's commit point, so
// corruption that repeats over three loads (three maintenance cycles) is the object, not the read,
// the same bar repair sets before concluding a part is gone ([repair.HoleConfirmations]).
const corruptLoadsBeforeWant = repair.HoleConfirmations

var errSharedSeriesReference = errors.New("engine: shared series reference is invalid")

func (e *Engine) loadReferencedPart(
	ctx context.Context, ent *bucketindex.Entry, open map[string]*part, roots *seriesSnapshot,
) (*part, error) {
	previous := open[ent.Prefix]
	p, err := e.livePart(ctx, ent, open, roots)
	if err == nil && e.cfg.DiskSeries {
		_, err = e.prepareDiskPart(ctx, p)
		if err != nil && e.cfg.SeparateSeries && !e.cfg.PrivateSeriesBackend {
			err = errors.Join(errSharedSeriesReference, err)
		}
	}
	if err != nil && p != nil && p != previous {
		p.closeReaders()
	}
	return p, err
}

func (e *Engine) validateSeriesCatalog(ix *bucketindex.Index) error {
	if err := e.validateSeparateSeries(); err != nil {
		return err
	}
	if e.cfg.Term != nil && len(ix.MetricSeriesRanges) != 0 &&
		e.cfg.PrivateSeriesBackend != (ix.MetricSeriesRanges[0].Term != 0) {
		return errors.Wrap(bucketindex.ErrCorrupt, "metric reference range ownership scope")
	}
	if ix.HasSeparateSeries() {
		if !e.cfg.SeparateSeries {
			return errors.New("engine: separate series catalog requires SeparateSeries")
		}
		if e.cfg.Term != nil && ix.MetricFeatures&bucketindex.MetricFeatureSharedSeries == 0 {
			return errors.New("engine: clustered storage cannot adopt standalone series roots")
		}
	}
	if e.cfg.SeparateSeries && len(ix.SeriesRoots) == 0 && len(ix.Entries) > 0 {
		return errors.New("engine: SeparateSeries requires a fresh sample catalog")
	}
	return nil
}

// readIndexLocked loads the bucket index and opens the parts it names, writing nothing on the
// engine. A load that failed on corrupt parts also returns every part it found corrupt. Caller holds
// e.mu.
func (e *Engine) readIndexLocked(ctx context.Context) (*indexLoad, []string, error) {
	ix, version, err := bucketindex.LoadVersioned(ctx, e.cfg.Backend, e.indexKey())
	if err != nil {
		e.countCorrupt(ctx, err, "bucket_index", obs.CorruptFatal)

		return nil, nil, errors.Wrap(err, "load bucket index")
	}
	if err := e.validateMetricIDCatalog(ix, version); err != nil {
		return nil, nil, err
	}
	roots, err := e.prepareCatalogSeriesRoots(ctx, ix)
	if err != nil {
		return &indexLoad{ix: ix}, nil, err
	}

	l := &indexLoad{
		ix: ix, version: version, roots: roots,
		parts:   make([]*part, 0, len(ix.Entries)),
		indexed: make(map[string]struct{}, len(ix.Entries)),
	}

	// The previous load's handles, which [Engine.livePart] reuses and takes out of the map; each is
	// therefore claimed by at most one entry, and whatever is left over was dropped by this index.
	open := make(map[string]*part, len(e.parts))
	for _, p := range e.parts {
		open[p.prefix] = p
	}

	var opened []*part
	completed := false
	defer func() {
		if !completed {
			for _, p := range opened {
				p.closeReaders()
			}
			l.roots.release()
		}
	}()
	named := make(map[string]struct{}, len(ix.Entries))

	var (
		corrupt    []string
		corruptErr error
	)

	for i := range ix.Entries {
		ent := &ix.Entries[i]
		named[ent.Prefix] = struct{}{}

		// A hole names no objects, so there is nothing to open: it is carried as what it is, an
		// acknowledged loss the next repair pass re-attempts.
		if ent.Hole {
			l.holes = append(l.holes, *ent)

			continue
		}

		previous := open[ent.Prefix]
		p, err := e.loadReferencedPart(ctx, ent, open, l.roots)
		if err != nil {
			switch {
			case errors.Is(err, errSharedSeriesReference):
				e.countCorrupt(ctx, err, "series_reference", obs.CorruptFatal)
				return nil, nil, err
			case partGone(err):
				zctx.From(ctx).Error("part named by the index is gone; recording a repair",
					zap.String("prefix", ent.Prefix), zap.Error(err))
			case !partCorrupt(err):
				e.countCorrupt(ctx, err, "part", obs.CorruptFatal)

				return nil, nil, err
			case e.corruptLoads[ent.Prefix] < corruptLoadsBeforeWant:
				// Scanned on past, so every corrupt part advances its count: stopping at the first
				// would let two of them reset each other's run forever.
				e.countCorrupt(ctx, err, "part", obs.CorruptFatal)

				corrupt = append(corrupt, ent.Prefix)
				if corruptErr == nil {
					corruptErr = err
				}

				continue
			default:
				e.countCorrupt(ctx, err, "part", obs.CorruptWanted)
				zctx.From(ctx).Error("part named by the index stayed corrupt; recording a repair",
					zap.String("prefix", ent.Prefix), zap.Int("loads", e.corruptLoads[ent.Prefix]), zap.Error(err))

				corrupt = append(corrupt, ent.Prefix)
			}

			l.lost = append(l.lost, bucketindex.WantOf(*ent, e.generation))

			continue
		}

		if p != previous {
			opened = append(opened, p)
			l.replaced = l.replaced || previous != nil
		}
		l.parts = append(l.parts, p)
		// Only the parts that opened: a lost one left out is what keeps the next commit from also
		// calling it a removal, which would restate a loss as a deliberate deletion.
		l.indexed[p.prefix] = struct{}{}
	}

	if corruptErr != nil {
		return nil, corrupt, corruptErr
	}

	// A flushed part whose commit failed is in no index, and its rows have already left the head:
	// dropping the handle here would leave them readable nowhere until a restart replays the WAL.
	// It is kept for the next commit to publish, as it would have been without the reload.
	for _, p := range e.parts {
		if _, ok := named[p.prefix]; ok || p.pending == nil {
			continue
		}

		l.parts = append(l.parts, p)
		l.carried = true

		delete(open, p.prefix)
	}

	l.dropped = len(open) > 0
	completed = true

	return l, nil, nil
}

// adoptLoadLocked makes l the engine's state and lifts the commit fence. It cannot fail, which is
// what makes a load all-or-nothing. Caller holds e.mu.
func (e *Engine) adoptLoadLocked(l *indexLoad) {
	if stamp := &e.head.replicaTrim; len(stamp.parts) != 0 &&
		(!slices.Equal(stamp.parts, l.parts) || stamp.version != l.version || l.replaced || l.dropped) {
		stamp.clear()
	}
	e.seriesRetired, _ = bucketindex.MergeSeriesRoots(e.seriesRetired, l.ix.RetiredSeriesRoots)
	oldRoots := e.seriesTable
	e.seriesTable, l.roots = l.roots, nil
	oldRoots.release()
	if e.cfg.SeparateSeries {
		e.rebindSeriesPartsLocked(l.parts, l.ix.SeriesRoots, len(l.ix.RetiredSeriesRoots))
	}
	kept := make(map[*part]struct{}, len(l.parts))
	for _, p := range l.parts {
		kept[p] = struct{}{}
	}
	for _, p := range e.parts {
		if _, ok := kept[p]; !ok {
			p.closeReaders()
		}
	}
	for _, p := range e.foreignParts {
		if _, ok := kept[p]; !ok {
			p.closeReaders()
		}
	}

	// The loaded index is the one the next commit conditions on, and it accounts for every entry it
	// names, so nothing is foreign any more. The adopted handles' objects belong to their writer and
	// are not deleted here.
	e.indexVersion = l.version
	e.compactMetricMetadata = l.ix.CompactMetricMetadata
	e.metricFeatures = l.ix.MetricFeatures
	e.adoptAssignedHighWater(l.ix)
	e.metricRefHighWater = max(e.metricRefHighWater, l.ix.MetricRefHighWater)
	e.metricSeriesRanges = l.ix.MetricSeriesRanges
	e.foreign, e.foreignParts = nil, nil

	e.holes, e.lostParts, e.allocated = l.holes, l.ix.LostParts, l.ix.AllocatedBlocks
	e.catalog = l.ix.Catalog

	// A part disappearing means identities may have died with it, which is what arms the identity
	// prune on a node that never merges (a replica adopting the owner's part set).
	if l.dropped {
		e.identityDirty = true
	}

	e.parts, e.indexed = l.parts, l.indexed

	// A carried part holds the records of a flush this engine counted but never committed, so the
	// watermark must not fall below it.
	flushed := l.ix.WriterEpoch(e.cfg.WriterID)
	if l.carried {
		flushed = max(flushed, e.flushedEpoch)
	}

	e.flushedEpoch = flushed
	e.epochs, e.anonEpoch = l.ix.Epochs, l.ix.FlushedEpoch
	e.generation = l.ix.Generation
	e.removals = l.ix.Removed
	e.wants, e.pendingWants = l.ix.Wanted, l.lost
	e.loadErr, e.corruptLoads = nil, nil
}

// fenceLocked is the error every commit returns while the last index load failed, nil otherwise.
// Caller holds e.mu.
func (e *Engine) fenceLocked() error {
	if e.loadErr == nil {
		return nil
	}

	return errors.Wrapf(bucketindex.ErrFenced, "%s: last load: %v", e.cfg.Prefix, e.loadErr)
}

// nextCorruptLoads advances the run of each part a failed load found corrupt. A part that load did
// not find corrupt starts over, and a load that failed for any other reason clears every run.
func nextCorruptLoads(prev map[string]int, corrupt []string) map[string]int {
	if len(corrupt) == 0 {
		return nil
	}

	next := make(map[string]int, len(corrupt))
	for _, prefix := range corrupt {
		next[prefix] = prev[prefix] + 1
	}

	return next
}

// IndexFenced reports whether the last index load failed, so the engine refuses every commit and
// its part set may be missing what the stored index names.
func (e *Engine) IndexFenced() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.loadErr != nil
}

func (e *Engine) fence() error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.fenceLocked()
}

// ReloadFenced retries the index load of an engine whose last load failed, lifting the commit fence
// once one succeeds; a no-op when the engine is not fenced. It loads like [Engine.RefreshReplica]
// but trims no head: an owner's head holds records that are in no part yet.
func (e *Engine) ReloadFenced(ctx context.Context) error {
	e.identityMu.RLock()
	defer e.identityMu.RUnlock()
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.loadErr == nil {
		return nil
	}

	return e.loadPartsLocked(ctx, loadReplica)
}

// loadPartsLocked is [Engine.LoadParts] under a [loadMode]. A load that fails before the index is
// adopted changes nothing but the fence: every commit is refused until a load succeeds. Caller holds
// e.mu.
func (e *Engine) loadPartsLocked(ctx context.Context, mode loadMode) error {
	incremental := mode == loadReplicaRefresh
	if incremental {
		mode = loadReplica
	}
	sweep := mode == loadOwner || mode == loadUnclaimed
	if err := e.validateSeparateSeries(); err != nil {
		return err
	}

	if e.cfg.Backend == nil {
		return nil
	}

	var l *indexLoad
	var corrupt []string
	err := e.mu.WithReaders(func() (err error) {
		l, corrupt, err = e.readIndexLocked(ctx)
		return err
	})
	if err != nil {
		e.loadErr = err
		e.corruptLoads = nextCorruptLoads(e.corruptLoads, corrupt)
		e.cfg.Obs.Corruption.FencedLoad(ctx, metricSignal, fenceReason(err))
		if mode == loadPrivateRecovery && l != nil && unavailableSeriesRoot(err) &&
			l.ix.MetricFeatures&bucketindex.MetricFeaturePrivateCatalogWAL == 0 {
			e.preparePrivateWALRecovery(l.ix)
			return nil
		}

		return err
	}

	var delta *replicaDiskDelta
	if incremental {
		delta = e.prepareReplicaDiskDelta(ctx, l)
	}

	// Retired head ordinals rely on the same numeric coverage staying readable.
	// Discard them before counting membership in a catalog that may drop it.
	if e.head.replicaRetired.count != 0 && (mode != loadReplica || e.term() != 0 ||
		l.dropped || l.replaced || len(e.foreignParts) != 0) {
		if e.head.hasUnprovedEmptyIdentities() {
			delta = nil
		}
		e.compactDiskHeadLocked()
	}
	seriesHistory := e.replicaLoadCacheLocked(mode, l)
	e.adoptLoadLocked(l)

	// New head records belong to the generation past the recovered watermark; replay (which the
	// facade runs next) then skips everything the loaded parts already hold.
	e.setRecoveryWALEpoch()

	if sweep && e.activeBuilds.Load() == 0 {
		if err := e.sweepOrphansLocked(ctx); err != nil {
			return err
		}
	}

	complete, err := e.loadIdentitiesLocked(ctx, l.parts)
	if err != nil {
		e.loadErr = err
		return err
	}
	if err := e.restoreLoadedDiskState(ctx, mode, seriesHistory, delta); err != nil {
		e.loadErr = err
		return err
	}

	// Identity and the next WAL epoch must be ready before the repair commit admits readers/writers.
	// Pending block identities wait for maintenance; an unestablished tenure cannot commit.
	if len(l.lost) > 0 && mode == loadOwner && !l.carried && e.tenureLocked(e.term()) == nil {
		if err := e.updateIndexLocked(ctx); err != nil {
			return errors.Wrap(err, "record repair wants")
		}
	}

	// Once every live part carries its own identities, the legacy whole-set object holds nothing
	// live that the parts do not — only identities whose data is gone. Deleting it completes the
	// migration for a prefix written by an older build, and stops recovery from resurrecting dead
	// identities on every restart.
	if err := e.initializeAssignedCatalog(ctx, mode); err != nil {
		e.loadErr = err
		return err
	}

	if complete && sweep && !e.cfg.DiskSeries {
		if err := e.cfg.Backend.Delete(ctx, e.seriesKey()); err != nil && !errors.Is(err, backend.ErrNotExist) {
			return errors.Wrap(err, "delete legacy series index")
		}
	}

	return nil
}

func (e *Engine) restoreLoadedDiskState(ctx context.Context, mode loadMode, history *diskSeriesCache, delta *replicaDiskDelta) error {
	if delta != nil {
		return e.applyReplicaDiskDelta(ctx, delta)
	}
	if !e.cfg.DiskSeries {
		return nil
	}
	// Reuse empty buckets only when no background watermark writer can touch the old cache.
	reuseBuckets := mode == loadReplica && e.cfg.Term != nil && e.term() == 0 &&
		e.head.retiring.Load() == nil && !e.hasDetachedSamples()
	return e.rebuildDiskState(ctx, history, reuseBuckets)
}

func (e *Engine) setRecoveryWALEpoch() {
	if e.cfg.WAL == nil {
		return
	}
	epoch := e.flushedEpoch + 1
	if e.hasDetachedSamples() || e.cfg.PrivateSeriesBackend && e.twoPressureGenerations() {
		// A displaced owner may have rolled sealed generations back into its head.
		epoch = max(epoch, e.cfg.WAL.Epoch())
	}
	e.cfg.WAL.SetEpoch(epoch)
}

// replicaLoadCacheLocked reuses watermarks only after probing the same local parts.
func (e *Engine) replicaLoadCacheLocked(mode loadMode, l *indexLoad) *diskSeriesCache {
	if mode != loadReplica || !e.cfg.DiskSeries || !e.diskSeriesCompleteLocked() ||
		l.version != e.indexVersion || l.carried || len(l.lost) != 0 ||
		len(l.ix.Wanted) != 0 || len(l.holes) != 0 || len(e.foreign) != 0 ||
		!slices.Equal(e.parts, l.parts) {
		return nil
	}
	return e.head.disk.cache
}

// RefreshReplica brings a replica node's view up to date with the shared object store: it
// reconstructs the flushed parts from the bucket index and trims its head to the
// still-unflushed window — samples a primary has already flushed (covered by a part) are
// dropped, bounding replica memory. With no shared store (this node cannot see the parts), it
// is a safe no-op: nothing loads, so nothing is trimmed. A part the index names but the store
// lacks is not an error: it leaves the part set and is counted as a pending want ([Stats.WantedParts],
// [Engine.WantOverlaps]) until a refresh finds it again or this node commits as an owner.
func (e *Engine) RefreshReplica(ctx context.Context) error {
	if e.cfg.SeparateSeries && !e.cfg.SharedSeriesBackend && !e.cfg.PrivateSeriesBackend {
		return errors.New("engine: separate series does not support replica refresh")
	}
	return e.coalesceReplicaRefresh(ctx)
}

func (e *Engine) refreshReplicaLocked(ctx context.Context) error {
	if err := e.loadPartsLocked(ctx, loadReplicaRefresh); err != nil {
		e.head.replicaTrim.clear()
		return err
	}

	if len(e.parts) == 0 {
		return nil
	}

	if e.cfg.DiskSeries {
		rebuild, err := e.trimDiskReplicaLocked(ctx)
		if rebuild {
			return errors.Join(err, e.rebuildDiskStateLocked(ctx))
		}
		return err
	}

	// Each series is trimmed against its own newest flushed timestamp, not the newest in the part
	// set: a series absent from every part keeps its whole head (a late-registered series whose
	// timestamps overlap already-flushed data — ordinary backfill — would otherwise lose its only
	// replicated copies), and one present keeps everything past what is durable *for it*.
	covered := make(map[signal.SeriesID]int64)
	for _, p := range e.parts {
		err := p.forEachSeriesMaxTime(ctx, func(id signal.SeriesID, t int64) {
			if prev, ok := covered[id]; !ok || t > prev {
				covered[id] = t
			}
		})
		if err != nil {
			return errors.Wrapf(err, "series times of part %q", p.prefix)
		}
	}

	e.head.trimBelowCovered(covered)

	return nil
}

// loadSeriesIndexLocked registers the identities of the **legacy** whole-set object written by
// builds before identity was part-scoped. A missing object — every prefix this build wrote — is a
// no-op. It is read once per open and deleted as soon as every live part carries its own
// identities (see [Engine.loadIdentitiesLocked]). Caller holds e.mu.
func (e *Engine) loadSeriesIndexLocked(ctx context.Context) error {
	data, err := backend.ReadUncached(ctx, e.cfg.Backend, e.seriesKey())
	if err != nil {
		if errors.Is(err, backend.ErrNotExist) {
			return nil
		}

		return errors.Wrap(err, "read series index")
	}

	if err := decodeSeriesSet(data, e.head.registerSeries); err != nil {
		return errors.Wrap(err, "decode series index")
	}

	return nil
}

// decodeSeriesSet parses the legacy whole-set identity object, calling fn for each identity. It is
// defensive against truncated input. Nothing writes this format any more; it is read to migrate a
// prefix written by an older build.
func decodeSeriesSet(data []byte, fn func(signal.Series)) error {
	return decodeSeriesSetVisit(data, func(s signal.Series) error { fn(s); return nil })
}

func decodeSeriesSetVisit(data []byte, fn func(signal.Series) error) error {
	count, n := binary.Uvarint(data)
	if n <= 0 {
		return errors.Wrap(signal.ErrMalformed, "series count")
	}
	data = data[n:]

	for range count {
		l, n := binary.Uvarint(data)
		if n <= 0 || l > uint64(len(data)-n) {
			return errors.Wrap(signal.ErrMalformed, "series length")
		}
		data = data[n:]

		s, consumed, err := signal.DecodeSeries(data[:l])
		if err != nil {
			return errors.Wrap(err, "decode series")
		}

		if consumed != int(l) {
			return errors.Wrap(signal.ErrMalformed, "series trailing bytes")
		}
		if err := fn(s); err != nil {
			return err
		}
		data = data[l:]
	}

	return nil
}

// colsTimeRange returns the inclusive min/max timestamp across cols (which has ≥ 1 sample
// when a part is written).
func colsTimeRange(cols *flushColumns) (minTime, maxTime int64) {
	minTime, maxTime = maxInt64, minInt64
	for _, t := range cols.ts {
		if t < minTime {
			minTime = t
		}

		if t > maxTime {
			maxTime = t
		}
	}

	return minTime, maxTime
}

// tenureLocked is the commit fence of a clustered writer ([bucketindex.CheckTenure]) for an
// operation that began under term stamp, checked against the term of the index the commit builds on.
// It also refuses a tenure not yet established ([Engine.establishTenureLocked]). A writer with no
// cluster has no tenure to lose. Caller holds e.mu.
func (e *Engine) tenureLocked(stamp uint64) error {
	if e.cfg.Term == nil {
		return nil
	}

	current := e.term()
	if err := bucketindex.CheckTenure(stamp, current, e.generation.Term); err != nil {
		return err
	}

	if e.established != current {
		return errors.Wrapf(bucketindex.ErrSuperseded, "term %d is not established", current)
	}

	return nil
}

// establishTenure is [Engine.establishTenureLocked] for a caller holding neither lock.
func (e *Engine) establishTenure(ctx context.Context) error {
	if e.cfg.Term == nil || e.cfg.Backend == nil {
		return nil
	}
	ctx, span := e.cfg.Obs.Tracer.Start(ctx, "engine.establishTenure")
	defer span.End()
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()

	return e.establishTenureLocked(ctx)
}

// establishTenureLocked makes the first commit of the engine's current tenure, before any flush,
// merge or repair of that tenure may commit: a fresh load of the index, committed back under the new
// term. The commit is what closes the window between a predecessor's tenure check and its CAS — the
// index version moves, so a predecessor's held commit can only fail, rebase into this term and be
// refused — and the fresh load is what makes a predecessor commit that landed first this tenure's
// starting point, rather than something a rebase of the view held as a replica would carry the
// consumed inputs back in beside. A no-op once established, without a cluster, or without a claim.
// It makes one attempt per call, and until one lands every commit of the tenure is refused, so a
// flush keeps its rows in the head and the WAL. Caller holds e.flushMu and e.mu.
func (e *Engine) establishTenureLocked(ctx context.Context) error {
	if e.cfg.Term == nil || e.cfg.Backend == nil {
		return nil
	}

	term := e.term()
	if term == 0 || e.established == term {
		return nil
	}

	// One attempt, not a loop: a failure leaves the engine exactly where a failed flush would, and
	// the next flush or merge tries again, so a contended or unreachable index costs one load and one
	// CAS per operation instead of holding the locks through a retry loop.
	if err := e.loadPartsLocked(ctx, loadReplica); err != nil {
		e.cfg.Obs.Corruption.EstablishFailed(ctx, metricSignal, obs.EstablishUnavailable)

		return errors.Wrap(err, "load bucket index to establish the tenure")
	}

	if err := bucketindex.CheckTenure(term, e.term(), e.generation.Term); err != nil {
		return err
	}

	landed, err := e.commitOnceLocked(ctx, e.parts, e.flushedEpoch, false)
	if err != nil {
		e.cfg.Obs.Corruption.EstablishFailed(ctx, metricSignal, obs.EstablishUnavailable)

		return errors.Wrapf(err, "establish term %d", term)
	}

	if !landed {
		e.cfg.Obs.Corruption.EstablishFailed(ctx, metricSignal, obs.EstablishConflict)

		return errors.Wrapf(bucketindex.ErrConflict, "establish term %d", term)
	}

	if e.uses64BitMetricIDs() && e.cfg.WAL != nil {
		e.cfg.WAL.InvalidateRegistrationScope()
	}
	e.established = term

	return nil
}

// tenureUnestablishedLocked reports a clustered engine that holds a claim whose tenure has not yet
// made its first commit, so it commits nothing. Caller holds e.mu.
func (e *Engine) tenureUnestablishedLocked() bool {
	if e.cfg.Term == nil || e.cfg.Backend == nil {
		return false
	}

	term := e.term()

	return term != 0 && e.established != term
}
