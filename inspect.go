package storage

import (
	"sort"
	"time"

	"github.com/oteldb/storage/backend"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/profile"
)

// StoreStats is a point-in-time, in-memory snapshot of store state for an embedder's CLI/UI
// dashboard (and for debugging). It is pull-based and does **no backend I/O and no column decode**,
// so it is safe to poll at dashboard cadence — each call takes only a brief per-engine read lock to
// copy counters, never touching the ingest/query hot path. On-disk part byte sizes are deliberately
// omitted (they would require backend stat calls); this is an in-memory view of head, part counts,
// time spans, admission, and cluster state.
type StoreStats struct {
	// Tenants is one entry per tenant that has any engine, sorted by tenant id.
	Tenants []TenantStats
	// Cluster is the cluster-mode view (membership, owned shards, last rebalance); nil single-node.
	Cluster *ClusterStats
	// Caches aggregates the read-path caches.
	Caches CacheStats
	// Maintenance describes the background maintenance loop (cycles, recency, last-cycle size).
	Maintenance MaintenanceStats
	// WALSync is the background WAL fsync loop's health.
	WALSync WALSyncStats
}

// TenantStats is one tenant's per-signal breakdown plus its (cross-signal) admission counters.
type TenantStats struct {
	Tenant signal.TenantID
	// Admission is the tenant's cumulative admission tally (shared across signals — the valves are
	// keyed by tenant, not signal).
	Admission AdmissionStats
	// Signals is one entry per signal the tenant has ingested, sorted by signal.
	Signals []SignalStats
}

// SignalStats is one (tenant, signal) engine's in-memory shape.
type SignalStats struct {
	// RetainFromUnixNano is the last authorized requested cutoff, not proof of completed cleanup.
	RetainFromUnixNano int64
	// RetentionBoundBy identifies that cutoff's winning bound; replicas report none.
	RetentionBoundBy RetentionBound
	Signal           signal.Signal
	// Series is the distinct series/streams ever seen (index span: head ∪ flushed parts).
	Series int64
	// SeriesComplete is false when the local historical metric count is unavailable or stale.
	SeriesComplete bool
	// HeadItems is the samples (metrics) or records (logs/traces/profiles) buffered unflushed.
	HeadItems int64
	// HeadBytes is the head's buffered bytes — the in-flight memory measure a flush drains.
	HeadBytes int64
	// ReusableBytes is idle record-head buffer capacity, separate from flushable HeadBytes.
	ReusableBytes int64
	// HeadAge is how long the head has been accumulating since its last flush (0 when empty) — the
	// flush lag. It is wall clock, not data time: a backfilled timestamp says nothing about how
	// long the head has held the data.
	HeadAge time.Duration
	// IdentityBytes is resident identity/index state, separate from buffered sample/record bytes.
	// Disk-series metric engines reclaim historical metadata after publication; legacy engines retain it.
	IdentityBytes int64
	// Parts is the number of flushed immutable parts (the compaction-backlog proxy: many small
	// parts means merge is behind).
	Parts int
	// MinTimeUnixNano / MaxTimeUnixNano bound the data this engine holds (0 when empty); MinTime is
	// over flushed parts, MaxTime includes the head's newest.
	MinTimeUnixNano int64
	MaxTimeUnixNano int64
	// MergeRunning is true while a compaction/merge is executing on this engine.
	MergeRunning bool
	// MergeDeferred is true when memory or sample precedence deferred the last merge.
	// The corresponding merge counters distinguish the causes.
	MergeDeferred bool
	// SealedParts is the parts at the merge cap, excluded from size compaction. Forced rewrites
	// may still take them.
	SealedParts int
	// MergeBacklog is the unsealed parts (Parts − SealedParts). Sealed parts needing a forced
	// rewrite are not counted here.
	MergeBacklog int
	// MergeCandidates is how many parts the next merge would select, and MergeForceCandidates how
	// many [Admin.CompactNow] would. MergeCandidates zero with MergeForceCandidates above it is the
	// state a cycle cannot fix by itself and CompactNow breaks; both zero with a non-zero
	// MergeBacklog is every unsealed part alone in its time bucket, which no merge reduces.
	MergeCandidates      int
	MergeForceCandidates int
	// MergeCandidatesStale reports that the tenant's size-retention cutoff was measured for an
	// earlier part set — something flushed or merged since the last maintenance cycle — so the two
	// counts above apply that cutoff rather than the one the next cycle will measure. Inspect never
	// reads part sizes from the backend to find out.
	MergeCandidatesStale bool
	// MergeCapBytes is the last measured stored-byte seal threshold, independent of resident memory.
	// It reads zero before the first merge or when disk sealing is disabled.
	MergeCapBytes int64
	// MergePlan is the last numeric selection, workspace estimate and admission outcome.
	MergePlan engine.MergePlan
	// VerifiedIdentities reports descriptor verification, independent of page caching.
	VerifiedIdentities engine.VerifiedIdentityStats
	// WAL is true when this engine has a write-ahead log (false for the ephemeral in-memory engine);
	// the WAL* fields below are meaningful only when it is true.
	WAL bool
	// WALSegments is the WAL segment files on disk: closed ones no flush has checkpointed yet, plus
	// the open one.
	WALSegments int
	// WALBytes is the bytes those segments hold.
	WALBytes int64
	// WALEpoch is the WAL's active flush generation (the epoch stamped onto new segments). The same
	// generation across both engine families; not the recovery watermark.
	WALEpoch uint64
	// HasReadGap is true while this node holds the shard but cannot answer for all of it: it recovered
	// (or was handed the shard) without the head the shard held unflushed, so a query reaching past
	// ReadGapAfterUnixNano fails over to another owner instead of answering short. It clears once a
	// flush by the shard's compaction owner puts newer data in this node's parts.
	HasReadGap bool
	// ReadGapAfterUnixNano is the newest data this node's parts held when it came back without a head:
	// everything after it is missing here. math.MinInt64 when the shard had no parts at all — nothing
	// here is known to be complete. Meaningful only while HasReadGap.
	ReadGapAfterUnixNano int64
	// OutOfSpace is true while this engine refuses writes because its backend is out of bytes or
	// out of inodes: a flush found the medium short of room (or got ENOSPC writing a part), so
	// ingest is rejected with an error wrapping backend.ErrNoSpace rather than accepted and lost.
	// Reads keep answering from what is on disk, and it clears when a later flush finds room.
	OutOfSpace bool
	// WantedParts is the repair obligations outstanding right now: parts this engine's index names
	// but cannot read, awaiting a copy from a peer. Non-zero means the shard is not fully repaired;
	// it clears when the parts come back or the losses are acknowledged.
	WantedParts int
	// Holes is the index entries standing for an acknowledged loss rather than a part: no owner of
	// the shard had the part or any successor of it, so a zero-row marker was committed at its
	// identity to stop the obligation blocking. They are **not** counted in Parts — a query over a
	// hole's range is short by whatever the lost part held. A hole is revocable: if the part turns
	// up on any owner it replaces the hole and this drops back to zero.
	Holes int
	// LostParts is the shard's monotone data-loss count as its bucket index records it: every hole
	// its writers have ever committed, including ones since revoked. It never decreases and every
	// owner reads the same number, so it is the durable answer to "did this shard ever lose data?"
	// — unlike Holes, which is the current state.
	LostParts uint64
	// IndexFenced is true while this engine's last bucket-index load failed (an unreadable index,
	// or a part it names that could not be opened). The engine then commits nothing — flush, merge,
	// retention and repair are all refused, so the head keeps its records and grows — and every
	// maintenance cycle retries the load. Without a cluster, reads keep answering from the last part
	// set that loaded; a cluster node disclaims the shard's reads so they fail over. It clears when a
	// load succeeds, or when a part that stayed corrupt over three loads is handed to repair as a want.
	IndexFenced bool
	// IndexLoadError is the error of the failed load behind IndexFenced: which part or index, and
	// why. Empty while not fenced.
	IndexLoadError string
	// TenureUnestablished is true while this node holds the shard's claim but its tenure's first
	// index commit has not landed (storage.index.establish_failures counts the attempts). Like a
	// fenced engine it commits nothing, so the head keeps its records and grows; every flush and
	// merge tries again. It is set for a moment after every handoff; one that stays set is an index
	// the node cannot load or commit to.
	TenureUnestablished bool
}

// ClusterStats is the cluster-mode view of this node.
type ClusterStats struct {
	// Self is this node's address.
	Self string
	// Members is the live ring membership (sorted by id).
	Members []MemberStats
	// Owned is the shards this node currently holds a compaction claim on (sorted).
	Owned []string
	// Placements is this node's ring owner sets for locally known shard keys, not a global inventory.
	Placements []ShardPlacement
	// LastRebalance is the owner-set handoffs enacted at the most recent ring change (empty if
	// none), at each shard's per-tenant replication factor.
	LastRebalance []RebalanceMove
	// PrivateBackend is [cluster.Config.PrivateBackend] as configured: set, this node mirrors
	// flushed parts to and from its peers (see PartSync); unset, parts are exchanged through a
	// backend every node can read.
	PrivateBackend bool
	// SelfAbsent reports that this node is missing from the cluster member set while still
	// running: its etcd lease was lost (or its member key deleted) and re-registration has not
	// yet succeeded. While it holds, no peer routes anything here and this node owns no shards
	// — the node is up but invisible. It is transient by design (the node re-registers), so a
	// value that is true for more than a few seconds means etcd is unreachable from here.
	SelfAbsent bool
	// Rejoins counts how many times this node has had to re-register after losing its
	// membership registration. Non-zero is survivable — that is the repair working — but a
	// number that keeps climbing means the lease TTL (cluster.Config.MemberTTL) is too tight
	// for this environment.
	Rejoins int64
	// Fenced reports that this node is past its membership lease's fence deadline: it cannot prove
	// it owns any shard, so it refuses primary writes and stops flushing while still serving reads.
	// It is derived from the last keep-alive etcd answered, not from the connection, so during an
	// etcd partition it turns true on time while SelfAbsent still reads false.
	Fenced bool
	// FenceDeadlineUnixNano is the instant this node stops being able to prove its claims (last
	// keep-alive + lease TTL − margin); zero when it holds no lease at all.
	FenceDeadlineUnixNano int64
	// PartSync is the shared-nothing part-mirroring activity (cluster/partsync), cumulative since
	// process start; nil unless the cluster runs with a private (per-node) backend.
	PartSync *PartSyncStats
	// EC is the erasure-coding activity (convert/repair/prune/reconstruct), cumulative since
	// process start; nil unless the cluster runs with a private (per-node) backend. All zeros
	// when no tenant has an EC policy.
	EC *ECStats
}

// ShardPlacement is the ring's replica or EC owner set in slot order for one locally known shard.
type ShardPlacement struct {
	Shard  string
	Owners []string
}

// PartSyncStats is the cumulative shared-nothing part-mirroring activity of this node: how the
// flushed parts of shards it replicates (or gained) arrived over the parts endpoints. Counters
// only (a copy of the syncer's totals — no backend I/O).
type PartSyncStats struct {
	// Passes is every sync attempt, including no-ops — the "is the sync loop running?" probe.
	Passes int64
	// Mirrored is the passes that installed a newer peer copy.
	Mirrored int64
	// Copied is the objects fetched from peers; CopiedBytes their total size.
	Copied      int64
	CopiedBytes int64
	// Pruned is the stale local objects deleted after the quarantine delay.
	Pruned int64
	// Withheld is the local objects a prune declined to delete because no peer said it removed
	// their part, and Retained the parts kept in an installed index because the peer's index did
	// not account for them at all. Both name a peer missing data it should hold: steady state is
	// zero, and a value that keeps climbing names a damaged owner.
	Withheld int64
	Retained int64
	// Errors is the passes that failed part-way (retried next maintenance tick).
	Errors int64
	// LastSyncUnixNano is when the last mirroring pass completed (zero until one has) — the
	// replication-staleness probe.
	LastSyncUnixNano int64
}

// MemberStats is one cluster member's identity.
type MemberStats struct {
	ID   string
	Zone string
	Addr string
}

// RebalanceMove is one shard's owner-set change at a ring change: the node ids that gained it
// and those that lost it, at the shard's per-tenant replication factor (so it names the
// replicas that must backfill, not just the compaction primary).
type RebalanceMove struct {
	Shard   string
	Added   []string
	Removed []string
}

// CacheStats aggregates the read-path caches.
type CacheStats struct {
	// ObjectRead reports the shared backend cache of whole objects and immutable pages.
	// It is nil when the cache is disabled or the backend is ephemeral.
	ObjectRead *backend.CacheStats
	// RecordDecode reports the record query directory and frame cache, when enabled.
	RecordDecode *backend.CacheStats
	// Postings measures shared exact posting bitmap reuse.
	Postings backend.PostingCacheStats
	// Decode is the decoded-column cache, summed across metric engines (zero when unconfigured).
	Decode engine.DecodeCacheStats
	// ProfileSymbols is the decoded profile symbol cache ([Options.ProfileSymbolCacheBytes]); Items
	// counts cached parts.
	ProfileSymbols profile.CacheStats
}

// Inspect returns an in-memory snapshot of store state for a dashboard/CLI. It does no backend I/O
// and decodes nothing; it takes a brief read lock per engine to copy counters. Poll it at dashboard
// cadence (seconds), not per request.
func (s *Storage) Inspect() StoreStats {
	byTenant := make(map[signal.TenantID]*TenantStats)

	tenantStats := func(tid signal.TenantID) *TenantStats {
		ts, ok := byTenant[tid]
		if !ok {
			ts = &TenantStats{Tenant: tid}
			byTenant[tid] = ts
		}

		return ts
	}

	// Metrics.
	var decode engine.DecodeCacheStats

	for tid, eng := range s.engineSnapshotByTenant() {
		es := eng.Stats()
		segs, walBytes, epoch, hasWAL := eng.WALState()
		size, current := s.sizeCutoffCached(tenantOfShard(tid))
		sh := s.metricShape(tid, eng, size)
		ts := tenantStats(tid)
		ts.Signals = append(ts.Signals, SignalStats{
			Signal: signal.Metric, Series: es.Series, HeadItems: es.HeadSamples, HeadBytes: es.HeadBytes,
			SeriesComplete: es.SeriesComplete,
			HeadAge:        es.HeadAge,
			IdentityBytes:  es.IdentityBytes, Parts: es.Parts, MinTimeUnixNano: es.MinTime, MaxTimeUnixNano: es.MaxTime,
			MergeRunning:  eng.MergeRunning(),
			MergeDeferred: eng.MergeDeferred(),
			SealedParts:   sh.Sealed, MergeBacklog: sh.Backlog, MergeCandidates: sh.Candidates,
			MergeForceCandidates: sh.ForceCandidates, MergeCandidatesStale: !current,
			MergeCapBytes: sh.CapBytes, OutOfSpace: es.OutOfSpace,
			MergePlan:          eng.LastMergePlan(),
			VerifiedIdentities: eng.VerifiedIdentityCacheStats(),
			WAL:                hasWAL, WALSegments: segs, WALBytes: walBytes, WALEpoch: epoch,
			WantedParts: es.WantedParts, Holes: es.Holes, LostParts: es.LostParts,
			IndexFenced: es.IndexFenced, IndexLoadError: errText(es.IndexLoadErr),
			TenureUnestablished: es.TenureUnestablished,
		})
		s.attachReadGap(&ts.Signals[len(ts.Signals)-1], signal.Metric, tid)
		s.attachRetention(&ts.Signals[len(ts.Signals)-1], tid, es.RetainFrom, es.RetentionBoundBy)

		if dc, ok := eng.DecodeCacheStats(); ok {
			decode.Hits += dc.Hits
			decode.Misses += dc.Misses
			decode.Evictions += dc.Evictions
			decode.Bytes += dc.Bytes
			decode.Items += dc.Items
		}
	}

	// Record signals (logs, traces, profiles) share the same shape via recordengine.Stats.
	addRecord := func(sig signal.Signal, engines map[signal.TenantID]*recordengine.Engine) {
		for tid, eng := range engines {
			es := eng.Stats()
			segs, walBytes, epoch, hasWAL := eng.WALState()
			size, current := s.sizeCutoffCached(tenantOfShard(tid))
			sh := s.recordShape(sig, tid, eng, size)
			ts := tenantStats(tid)
			ts.Signals = append(ts.Signals, SignalStats{
				Signal: sig, Series: es.Streams, HeadItems: es.HeadRecords, HeadBytes: es.HeadBytes,
				SeriesComplete: es.WantedParts == 0 && es.Holes == 0 && es.LostParts == 0 && es.IndexLoadErr == nil,
				ReusableBytes:  es.ReusableBytes,
				HeadAge:        es.HeadAge,
				IdentityBytes:  es.IdentityBytes, Parts: es.Parts, MinTimeUnixNano: es.MinTime, MaxTimeUnixNano: es.MaxTime,
				MergeRunning:  eng.MergeRunning(),
				MergeDeferred: eng.MergeDeferred(),
				SealedParts:   sh.Sealed, MergeBacklog: sh.Backlog, MergeCandidates: sh.Candidates,
				MergeForceCandidates: sh.ForceCandidates, MergeCandidatesStale: !current,
				MergeCapBytes: sh.CapBytes, OutOfSpace: es.OutOfSpace,
				WAL: hasWAL, WALSegments: segs, WALBytes: walBytes, WALEpoch: epoch,
				WantedParts: es.WantedParts, Holes: es.Holes, LostParts: es.LostParts,
				IndexFenced: es.IndexFenced, IndexLoadError: errText(es.IndexLoadErr),
				TenureUnestablished: es.TenureUnestablished,
			})
			s.attachReadGap(&ts.Signals[len(ts.Signals)-1], sig, tid)
			s.attachRetention(&ts.Signals[len(ts.Signals)-1], tid, es.RetainFrom, es.RetentionBoundBy)
		}
	}

	addRecord(signal.Log, s.logEngineSnapshotByTenant())
	addRecord(signal.Trace, s.traceEngineSnapshotByTenant())
	addRecord(signal.Profile, s.profileEngineSnapshotByTenant())
	addRecord(signal.Exemplar, s.exemplarEngineSnapshotByTenant())

	// Attach per-tenant admission and order each tenant's signals deterministically.
	out := StoreStats{Caches: CacheStats{Decode: decode, ProfileSymbols: s.profileSymbols.Stats()}}
	if s.recordDecodeCache != nil {
		stats := s.recordDecodeCache.Stats()
		out.Caches.RecordDecode = &stats
	}
	if c, ok := s.backend.(interface {
		Stats() backend.CacheStats
	}); ok {
		stats := c.Stats()
		out.Caches.ObjectRead = &stats
	}
	if p, ok := s.backend.(interface {
		PostingStats() backend.PostingCacheStats
	}); ok {
		out.Caches.Postings = p.PostingStats()
	}

	for tid, ts := range byTenant {
		ts.Admission = s.AdmissionStats(tid)
		sort.Slice(ts.Signals, func(i, j int) bool { return ts.Signals[i].Signal < ts.Signals[j].Signal })
		out.Tenants = append(out.Tenants, *ts)
	}

	sort.Slice(out.Tenants, func(i, j int) bool { return out.Tenants[i].Tenant < out.Tenants[j].Tenant })

	out.Cluster = s.clusterStats(out.Tenants)
	out.Maintenance = MaintenanceStats{
		Cycles:                 s.maintStats.cycles.Load(),
		LastCycleStartUnixNano: s.maintStats.lastStartNano.Load(),
		LastCycleDurationNano:  s.maintStats.lastDurationNano.Load(),
		LastCycleTasks:         s.maintStats.lastTasks.Load(),
		PressureFlushes:        s.maintStats.pressureFlushes.Load(),
	}
	out.WALSync = WALSyncStats{
		Failures: s.walSync.failures.Load(),
		Failing:  s.walSync.failing.Load(),
	}

	return out
}

func errText(err error) string {
	if err == nil {
		return ""
	}

	return err.Error()
}

// clusterStats builds the cluster-mode section of [StoreStats], or nil in single-node mode.
func (s *Storage) clusterStats(tenants []TenantStats) *ClusterStats {
	if s.cluster == nil {
		return nil
	}

	cs := &ClusterStats{
		Self:           s.cluster.self,
		Owned:          s.cluster.ownership.Owned(),
		PrivateBackend: s.cluster.private,
		SelfAbsent:     s.cluster.membership.SelfAbsent(),
		Rejoins:        s.cluster.membership.Rejoins(),
		Fenced:         s.cluster.membership.Fenced(),
	}

	if d := s.cluster.membership.FenceDeadline(); !d.IsZero() {
		cs.FenceDeadlineUnixNano = d.UnixNano()
	}

	for _, m := range s.cluster.membership.Members() {
		cs.Members = append(cs.Members, MemberStats{ID: m.ID, Zone: m.Zone, Addr: m.Addr})
	}

	sort.Slice(cs.Members, func(i, j int) bool { return cs.Members[i].ID < cs.Members[j].ID })

	for _, r := range s.cluster.ownership.LastPlan() {
		cs.LastRebalance = append(cs.LastRebalance, RebalanceMove{Shard: r.Shard, Added: r.Added, Removed: r.Removed})
	}

	shards := make(map[string]struct{}, len(tenants)+len(cs.Owned)+len(cs.LastRebalance))
	for _, tenant := range tenants {
		shards[string(tenant.Tenant)] = struct{}{}
	}
	for _, shard := range cs.Owned {
		shards[shard] = struct{}{}
	}
	for _, move := range cs.LastRebalance {
		shards[move.Shard] = struct{}{}
	}
	for shard := range shards {
		placement := ShardPlacement{Shard: shard, Owners: []string{}}
		for _, owner := range s.ownerLookup(signal.TenantID(shard)) {
			placement.Owners = append(placement.Owners, owner.ID)
		}
		cs.Placements = append(cs.Placements, placement)
	}
	sort.Slice(cs.Placements, func(i, j int) bool { return cs.Placements[i].Shard < cs.Placements[j].Shard })

	if s.cluster.private {
		t := s.cluster.psync.Totals()
		cs.PartSync = &PartSyncStats{
			Passes: t.Passes, Mirrored: t.Mirrored,
			Copied: t.Copied, CopiedBytes: t.CopiedBytes,
			Pruned: t.Pruned, Withheld: t.Withheld, Retained: t.Retained,
			Errors:           t.Errors,
			LastSyncUnixNano: t.LastSyncUnixNano,
		}
		cs.EC = &ECStats{
			Converted:         s.ecStats.converted.Load(),
			ConvertErrors:     s.ecStats.convertErrors.Load(),
			RepairedSlots:     s.ecStats.repairedSlots.Load(),
			RepairErrors:      s.ecStats.repairErrors.Load(),
			PrunedStagedParts: s.ecStats.prunedStaged.Load(),
			Reconstructs:      s.ecStats.reconstructs.Load(),
			ReconstructErrors: s.ecStats.reconstructErr.Load(),
		}
	}

	return cs
}
