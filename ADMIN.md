# Admin & Observability

This is the operator-facing surface of the storage library: how to **observe** a running store
(stats, cardinality, part layout, metrics, traces) and how to **act** on it (flush, compact,
retention, rebalance). It documents what exists today; keep it current with any change to that
surface (see the rule in `CLAUDE.md`).

The library is **embedded, not a server.** It exposes data and control through Go methods on the
`Storage` facade; the embedder (e.g. `go-faster/oteldb`) owns any HTTP/CLI/dashboard UI built on top.
The one exception is the cluster transport (`cluster/replica`), which is node-to-node, not operator-facing.

Everything here keyed by tenant takes the **engine key**: the tenant id in the default layout, or a
metric shard key (`{tenant}/_s{idx}`) when `Options.Cluster` sets `ShardsPerTenant > 1`. An empty
tenant normalizes to `"default"`.

## Observe

### Shutdown logging

`Close` logs phase starts and completions at info level, including elapsed time,
context deadline/remaining budget, and cancellation or operation errors. Engine logs
identify `prefix` and `signal`. Failed phases are warnings. Maintenance drain,
cluster departure, final flush admission/snapshot/build/write/publish/checkpoint,
lock acquisition, WAL close, and reclamation are distinguished. The last phase
start without a completion identifies work still running when the embedder exits.
Normal maintenance flushes do not emit these phase logs. Cancellation-triggered
rollback logs its cleanup phase even when the flush began before shutdown.

Backend read-cache statistics include whole objects and immutable index pages in one byte budget.
`CacheStats.Items` counts cache entries, including pages; `Bytes` counts their retained value bytes.
Page entries also charge an allowance for cache metadata.

### `Storage.Inspect() StoreStats` — store-wide snapshot (`inspect.go`)

A pull-based, **in-memory** snapshot for a dashboard: it does **no backend I/O and decodes nothing**,
taking only a brief per-engine read lock to copy counters — safe to poll at dashboard cadence
(seconds), never on a per-request path.

- `StoreStats.Tenants` — per tenant: cumulative `Admission` tally, and per-signal `SignalStats`.
  Exemplars report as their own signal (`exemplar`), separate from the metrics they hang off: they
  are a separate engine with an independent part lifecycle, so their `Series`/`Parts`/`HeadBytes`
  are counted and compacted on their own. Note their write is best-effort and their accept/reject
  counts stay out of the tenant `Admission` tally, which reports data points.
- `StoreStats.Cluster` — cluster mode only (nil single-node): this node's address, live membership,
  compaction-claim shards (`Owned`), the ring replica/EC owner sets (`Placements`) for locally
  known shard keys, and the last enacted rebalance plan (`LastRebalance`: each changed shard's full
  owner-set diff at its per-tenant replication factor — the replicas that must backfill, not just
  the compaction-primary move). `Placements` covers the union of local engine keys, currently held
  claims and last-plan shard keys; it is not a complete cluster inventory. Owners follow the same
  per-tenant replication factor and EC placement as read/write routing, in slot order. Computing
  this view reads neither etcd nor the backend. `PrivateBackend` echoes the configured
  `cluster.Config.PrivateBackend`. `Fenced` is true while the node is past its membership lease's
  fence deadline (`FenceDeadlineUnixNano`: last keep-alive + TTL − margin, zero with no lease): it
  refuses every primary write with `cluster.ErrNotPrimary` and stops flushing, while still serving
  reads. It is not `SelfAbsent`, which flips only when the keep-alive stream closes: during an etcd
  partition — the case fencing exists for — a node can be fenced for many seconds while `SelfAbsent`
  still reads false, and `Owned` merely reads empty, which looks like owning nothing.
  The mismatch needs no diagnostic: a node-private backend
  (`backend.NodeLocal`) with `PrivateBackend` unset fails `Open` outright, since no flushed part
  would replicate and a shard gained in a rebalance — or a restarted replica — would answer reads
  missing whatever only its peers hold, indistinguishable from real absence. With a private
  (per-node) backend
  (`cluster.Config.PrivateBackend`), `Cluster.PartSync` additionally reports the shared-nothing
  part-mirroring activity (nil otherwise): cumulative `Passes` (every sync attempt — the
  "is the sync loop running?" probe), `Mirrored` (passes that installed a newer peer copy),
  `Copied`/`CopiedBytes` (objects fetched from peers), `Pruned` (stale local objects deleted after
  the quarantine delay), `Withheld`/`Retained` (the two halves of "a peer is missing data it should
  hold" — objects a prune declined to delete because no peer said it removed their part, and parts
  kept in an installed index because the peer's index neither named nor accounted for them; both are
  zero in steady state, and a climbing value names a damaged owner), `Errors` (failed passes, retried
  next tick), and `LastSyncUnixNano` (when the last mirroring pass completed — the
  replication-staleness probe). `Cluster.EC` (same
  gating) reports the erasure-coding activity, cumulative: `Converted`/`ConvertErrors` (cold parts
  coded by this node as compaction owner), `RepairedSlots`/`RepairErrors` (shard slots rebuilt
  after a loss), `PrunedStagedParts` (staged shards dropped after distribution — each one converges
  a part to one shard per node), and `Reconstructs`/`ReconstructErrors` (read-path object
  reconstructions; a high reconstruct rate on cold reads is expected, growing errors are not).
- `StoreStats.Caches` — read-path decode-cache totals (hits/misses/bytes and `Items` = cached
  decoded **blocks**, immutable decoder metadata and handed-off time bounds, all charged to the
  same byte budget; hits/misses cover blocks and directory opens). `Caches.ProfileSymbols` is
  the decoded profile symbol cache behind `ProfileResolver` (`Options.ProfileSymbolCacheBytes`): the
  same four fields, `Items` counting cached **parts** and `Bytes` their estimated decoded size. Misses
  climbing with every flamegraph query mean the queried windows' parts do not fit the budget; it is
  all zeros when the cache is disabled.
  `Caches.Postings` reports exact posting bitmap builds, reuse, skipped entries, posting chunks
  visited and avoided, and current weighted occupancy.
  `Caches.ObjectRead` reports lookups, automatic evictions and residency for the shared backend
  object/page cache. Streaming and explicit uncached reads bypass these lookup counters. A nil
  snapshot means the cache is disabled or the backend is ephemeral.
  `Caches.RecordDecode` reports lookup and residency counters for parsed directories and
  decompressed frames. It is enabled by `Options.RecordDecodeCacheBytes`, with one budget
  shared across record signals and tenants. Query memory admission still accounts for fetch
  workspace and output separately.
- `StoreStats.Maintenance` — the background maintenance loop: cumulative full `Cycles` (the loop-
  liveness probe), `LastCycleStartUnixNano` / `LastCycleDurationNano` (the full cycle's duration,
  excluding merge-only catch-up), `LastCycleTasks` (engine tasks dispatched in the most
  recent cycle), and `PressureFlushes` (engines flushed by the head-size trigger
  `Options.FlushThresholdBytes` rather than by the interval — a rising count means ingestion is
  filling heads faster than the flush cadence drains them).
  Between ticks, successful merges with candidates left rotate through catch-up batches of at most
  `MaintenanceConcurrency` single-group merges; a deferred retry runs alone. Shutdown, periodic
  maintenance and pressure flushes are checked before every batch. Admission stalls and errors
  park that work until a later wake, so a busy budget does not spin. `storage.merge.*` includes
  catch-up work; `Maintenance.Cycles` and its last-cycle fields describe full cycles only.
  A successful no-op is not progress and is not rescheduled. Metric candidates include the policy
  guards from unopened adopted parts' recorded layouts, matching the merge's decision.
- `StoreStats.WALSync` — the background fsync loop (`WALSyncInterval` mode): cumulative `Failures`,
  and `Failing`, true while the latest sync pass had one. While it stands, acknowledged writes sit in
  the page cache rather than on disk, so the interval's power-loss bound does not hold. The error is
  logged once when a failing run starts, and a recovery line once it ends.

Durable metric stores keep historical identities and postings on disk. New standalone catalogs
with native ranged reads use shared descriptor runs. Existing and clustered catalogs use their
respective persisted or part-local layouts.
Descriptor builds use the shared build pool. With a small pool, a flush can wait for workspace
held by a merge. `BuildMemoryBytes` controls the total workspace available for concurrent builds.
The `MetricResidentHeadBytes` pressure target defaults to 128 MiB on a standalone node. A durable
clustered store divides one third of the detected process memory budget by the greater of its
configured shard count and its open disk-backed metric engines. An explicit target remains per
engine. Writes apply pressure maintenance before admission. An atomic append can exceed its
target. `MetricSeriesCacheBytes` separately bounds
the historical ID/watermark cache per engine (512 MiB default, allocated on demand; negative disables).
The `storage_cache_bytes`, `storage_cache_requests_total` and `storage_cache_evictions_total`
instruments expose it as `cache="metric_series_history"`, with the tenant and shard labels.
Standalone assigned-ID engines report exact descriptor binding reuse as
`cache="metric_assigned_binding"` with the same labels. The separate per-engine binding cache is
limited to the smallest of 1 GiB, twice the configured series-cache budget, and one eighth of
the process memory limit when known. A negative series-cache budget disables it. Standalone
assigned-ID engines use half of the usual allowance for verified ID membership. The binding map
shares descriptor templates and interned values.
Lookup and eviction counters survive cache replacement. Catalog invalidation is separate from eviction.
`IdentityBytes` includes its retained bytes and the Bloom filter, but head pressure excludes them
because flushing cannot reclaim them. Ordinary flushes and replica refreshes of an unchanged
catalog with the same healthy local part handles preserve the cache. Other catalog replacements
invalidate it. Flushes cache accepted frozen watermarks in bounded 256-series batches before
catalog publication; delayed lookups preserve newer active/frozen watermarks. Shutdown logs isolate
this pass as `flush_cache_watermarks`.
Active and frozen identity owners are both charged to resident pressure until publication;
retiring the frozen owner preserves the active registry without rebuilding it. A failed flush
reattaches its frozen ownership and keeps the WAL replayable. The optional recent tier is disabled.
`WALNone` disables WAL writes, syncs, and replay on a standalone store. Only flushed parts survive
a restart. Drain any segments in the configured WAL directory through ordinary recovery and flush
before enabling this policy. `WALSyncNone` remains the default and writes the WAL without
per-append fsync.
`MetricAsyncPressureFlush` optionally starts standalone disk-head rotation at half this
target and waits at the full aggregate target. This overlaps ingestion with one frozen builder
without multiplying resident/cache targets. It is off by default; cluster, read-only and ephemeral
modes reject it. Head/flush/queue metrics must qualify the changed batching before capacity claims.
With `MetricPressureGenerations=2`, set `MetricHeadRotationBytes` to rotate the active generation
independently of the aggregate resident limit. An active generation above its target waits for
rotation when both frozen slots are occupied. A fixed per-engine resident target requires a
rotation target at most half its size. With automatic clustered sizing, the engine clips rotation
to half its current resident share.

`MetricSeriesReferences` enables compact metric indexes on separate-series stores.
Upgrade all readers before enabling it. Disabling it stops new compact writes while
existing parts remain readable by the new reader.

`engine.Stats.SeriesComplete` is false while historical metadata is unavailable; `Series` then
preserves the last complete count. All live local admission and head publication wait for repair;
accepted WAL and replica payloads still restore into the head, with checkpoints unchanged.
Historical OOO watermarks are restored before admission resumes. An old WAL exceeding the
resident budget fails replay with its journal and epoch intact; increase the budget to recover.
Replica pressure refresh removes only unambiguous persisted `(timestamp, value bits, weight bits)`
matches. Unsupported or over-budget proofs retain samples and return `ErrReplicaHeadFull` while
pressure remains; replicas never publish or checkpoint without the primary claim.

`SignalStats` (one per `(tenant, signal)`):

| Field | Meaning |
|------|---------|
| `Series` | distinct series/streams ever seen (head ∪ flushed) |
| `HeadAge` | how long the head has been accumulating since its last flush (0 when empty) — the flush lag, in wall clock. Data time cannot express it: a backfilled timestamp says nothing about how long the head has held the row. Store-wide it is `storage.head.age` |
| `HeadItems` / `HeadBytes` | unflushed samples/records and their in-flight bytes. For a record engine `HeadBytes` also counts the buffers an in-flight flush has detached but not yet published — they stay resident, and they are what `MaxInFlightBytes` and `FlushThresholdBytes` meter |
| `ReusableBytes` | idle record-head buffer capacity, capped at 1 MiB per engine. It counts against `MaxInFlightBytes` until reused or evicted; eviction precedes admission rejection. It does not trigger a flush. Metrics report zero |
| `SeriesComplete` | whether the reported distinct count covers all locally required parts; false means historical metadata is unavailable or stale |
| `IdentityBytes` | with disk-series metrics, active/frozen identity state (reclaimed after flush) plus separately bounded historical Bloom and membership/watermark caches (retained across flushes), plus ID Bloom filters owned by indexed metric parts, including retired parts awaiting reclamation. Each part filter is capped at 1 MiB and is excluded from resident-head flush pressure. Otherwise resident identity state: the symbol table, the series/stream index, the postings lists, per-series out-of-order watermarks and cached metric registry ordering. A flush does **not** drain it — identities outlive the data they named and are reclaimed only by `Reset` — so it is reported beside `HeadBytes` rather than folded into it (`MaxInFlightBytes` / `FlushThresholdBytes` would otherwise chase a number a flush cannot lower). It falls when the background maintenance prunes the identities retention left without data — on every node holding metric parts, owner or replica, since a part carries its own identities — so an unbounded rise means churn is outpacing retention |
| `Parts` | flushed immutable part count |
| `MinTimeUnixNano` / `MaxTimeUnixNano` | data time span (min over parts; max includes the head) |
| `RetainFromUnixNano` / `RetentionBoundBy` | last authorized requested cutoff and its winning bound (`none`, `age`, `signal_bytes`, `pooled_bytes`); zero on current replicas, ownership-fenced nodes or a different tenure. A deferred or failed cleanup, including an index-fenced engine that still owns its claim, keeps the request visible: it does not assert rows below the cutoff are gone |
| `MergeRunning` | a compaction is executing on this engine right now |
| `MergeDeferred` | the last merge was deferred by memory admission or, with two pressure generations, sample-precedence protection; compare `merge.deferred` and `merge.order_deferred` |
| `SealedParts` | parts already at the merge cap, excluded from size compaction. Retention and compression rewrites can still take them |
| `MergeBacklog` | unsealed parts (`Parts − SealedParts`); excludes sealed parts that may still need a forced rewrite |
| `MergeCandidates` | parts the **next** maintenance merge would take: retention's whole-part drops, the forced rewrites the tenant's policy selects (retention; for metrics also downsampling, recompression and precision — a metric part counts toward downsampling only while the policy would roll some of its time range wider than the tier layout its manifest records (the policy is resolved against the tiers live parts already record, recorded first, so a raw part in a range already rolled counts too; a policy tier whose interval does not nest with, or whose aggregation differs from, one a readable part records is not applied, and the merge logs one warning; parts whose recorded layouts do not nest (a different aggregation, or intervals that do not divide each other), written by nodes with different policies, form separate cohorts that merge only among themselves, scheduled round-robin, and the count is the cohort the next merge starts at), and a part without that record counts while it is older than a tier's cutoff, until its first rewrite records one), the size-driven group, and straddlers awaiting a split; record signals also count the bounded compression rewrite selected when ordinary compaction has no work. Forced rewrites are capped per merge like the rest, so a forced backlog larger than one merge (after downtime, or a shortened retention window) drains over several cycles: the count is one cycle's share of it, and stays above `0` until the backlog is gone. The policy is resolved as the merge resolves it. The size-retention cutoff needs part sizes from the backend, which `Inspect` never reads: it uses the cutoff the last maintenance cycle measured, re-measured at the end of that cycle for the part set its merges left. `0` with a non-zero `MergeBacklog` is either of the two states below |
| `MergeForceCandidates` | the same count for `Admin.CompactNow`, which also forces a group the size rule declines. Above `0` while `MergeCandidates` is `0`: a tier spread only a forced merge breaks. `0`: `CompactNow` is a no-op |
| `MergeCandidatesStale` | the tenant has a size budget and something flushed or merged since the last maintenance cycle, so the two counts above apply a size cutoff measured for an earlier part set; the next cycle re-measures. Always `false` without a size budget |
| `MergeCapBytes` | the stored-column-byte seal threshold, derived from the configured ceiling and free space independently of resident memory and flush size. It reads `0` before the first merge in either engine |
| `WAL` | the engine has a write-ahead log (false for the ephemeral in-memory engine) |
| `WALSegments` / `WALBytes` | WAL segment files on disk (closed ones not yet checkpointed, plus the open one) and the bytes they hold. Growing without bound means flushes are not retiring segments |
| `WALEpoch` | WAL active flush generation (not the recovery watermark) |
| `OutOfSpace` | this engine is refusing writes because its backend is out of **bytes or inodes**. A flush found the medium short of room (or got `ENOSPC` writing a part), so ingest is rejected with an error wrapping `backend.ErrNoSpace` rather than accepted and lost; reads keep answering from what is on disk. It clears by itself on the next flush that finds room. See "Disk pressure" below |
| `WantedParts` | repair obligations outstanding right now: parts this engine's index names but cannot read, awaiting a copy from a peer. Counted on owner and replica alike — a replica's refresh that finds a part's objects gone counts it here (in memory, since only an owner commits an index) rather than keeping the stale handle. Obligations `cluster/partsync` hands in for a part a peer holds that this index never named (shared-nothing only) are counted here too, from the moment they are adopted rather than from the commit that publishes them. Non-zero means the shard is **not fully repaired**; it clears when the parts come back or the losses are acknowledged. A read overlapping one never answers short: it fails over to a complete owner, or fails (`rpc.read_incomplete`) when there is none. A store without a cluster layer acknowledges the loss itself once three consecutive maintenance passes find the part absent from its backend, so there it clears into `Holes`/`LostParts`; a read-only handle never clears it. Above `bucketindex.MaxWants` (4096) the node is past what part-by-part repair converges on: the engine logs `outstanding repairs exceed the part-by-part repair horizon` on every commit and keeps every want, so the count keeps telling the truth and reads over the lost ranges keep failing over. The horizon counts parts gone from *this* node's disk, not time away — a node that was merely absent has its objects restored wholesale by `cluster/partsync` before either path looks for them — and compaction keeps a shard's live part set to one part per ~1.67 MiB of logical ingest, growing sub-linearly, so a `WantedParts` anywhere near 4096 means catastrophic local loss rather than lag |
| `Holes` | index entries standing for an **acknowledged loss** rather than a part: no owner of the shard had the part or any successor containing it (without a cluster layer: its own backend had neither), so a marker was committed at its identity to stop the obligation blocking. Not counted in `Parts` — a query over a hole's range is short by whatever the lost part held. A hole is revocable: if the part turns up on any owner it replaces the hole and this drops back to `0` |
| `LostParts` | the shard's **monotone** data-loss count as its bucket index records it: every hole its writers have ever committed, revoked ones included. It never decreases and every owner reads the same number, so it is the durable answer to "did this shard ever lose data?" — unlike `Holes`, which is the current state. Alert on any increase |
| `IndexFenced` | this engine's last bucket-index load failed — the index was unreadable, or a part it names could not be opened for a reason other than being gone (a corrupt manifest, a backend error, a format this binary cannot read) — so it **refuses every commit**: flush, merge, retention, repair and `CompactNow` fail with an error wrapping `bucketindex.ErrFenced`. A commit from an engine whose view is not the stored index could drop every entry it never opened. Without a cluster, reads keep answering from the last part set that loaded, and this flag with `IndexLoadError` is the health error to alert on; a cluster node instead disclaims every read of the shard (`rpc.shard_incomplete`), so reads fail over to another owner, and fail when every owner is fenced. Flushes keep their records in the head, which therefore grows until `tenant.Limits.MaxInFlightBytes` sheds writes (without bound when it is zero, the default); the WAL keeps them durable meanwhile. Every maintenance cycle retries the load, and the first that succeeds clears this and lets the held-back flush commit. A part found corrupt by three consecutive loads is handed to repair: the next load records it as a want (`WantedParts`, `corruption.detected{disposition="wanted"}`) and the fence lifts. Any other failure in between starts the count over. Two causes never clear on their own: a backend that keeps failing, and a part in a format newer than this binary (`index.fenced_loads{reason="unsupported_version"}`), which stays fenced until the node runs a release that reads it |
| `IndexLoadError` | the error of the failed load behind `IndexFenced`, naming the index or part and why (`… corrupt metadata …`, `… unsupported version N …`, or the backend's error); empty while not fenced |
| `TenureUnestablished` | this cluster node holds the shard's claim but its tenure's first index commit has not landed. A new owner reloads the index and commits it back under its term before anything else of the tenure may commit, so a displaced owner's held commit cannot land after it (`engine/ARCH.md`, *A clustered commit is fenced by tenure*). Until it lands the engine commits nothing — like `IndexFenced`, flushes keep their records in the head, which grows until `tenant.Limits.MaxInFlightBytes` sheds writes (without bound when it is zero, the default); the WAL keeps them durable — and every flush and merge makes one more attempt, counted in `index.establish_failures`. Set for a moment after every handoff; one that stays set is an index this node cannot load or commit to |
| `HasReadGap` / `ReadGapAfterUnixNano` | this node holds the shard but came back without its unflushed head (a restart, or a rebalance handing it over), so it disclaims reads at or past that timestamp and lets another owner answer. Clears when a flush by the shard's compaction owner puts newer data in this node's parts. `math.MinInt64` means the shard had no parts at all — nothing here is known to be complete |

Part *byte* sizes are intentionally omitted from `Inspect` (they would need backend stat calls) — use
`PartsDetailed` for those.

**Diagnosing a part count that never falls.** `Parts` alone cannot tell a healthy idle engine from
one wedged at a fixed point — a deployment sat at 59 parts for thousands of cycles looking exactly
like an idle one. The three numbers beside it answer it directly:

- `SealedParts == Parts`, `MergeCandidates == 0` — everything is at the cap; the count is the floor.
- `MergeBacklog > 0`, `MergeCandidates > 0` — a merge is due. It arrives on the next cycle unless
  `merge.deferred` is climbing, which says the work is selected and waiting on the memory budget
  rather than on the selector.
- `MergeBacklog > 0`, `MergeCandidates == 0`, `MergeForceCandidates > 0` — **stuck**: parts share a
  time bucket but no size tier or run of them qualifies. Both engines waive their
  write-amplification guard after three idle cycles and retry the best run.
  `Admin.CompactNow` breaks it either way.
- `MergeBacklog > 0`, `MergeCandidates == 0`, `MergeForceCandidates == 0` — **resting**: every
  unsealed part is alone in its eligible time bucket, or fine parts await promotion from the
  still-filling newest larger bucket. Already-wide parts that cannot fit the preceding finer level
  remain eligible there; a large group of them is not a resting state. Neither a cycle nor
  `CompactNow` widens parts across bucket boundaries. A part crossing a day boundary — a straddler, which one late
  sample or record in a flush makes — is never in this state: it is a candidate until a merge splits
  it on day boundaries.

`storage.merge.record.scheduling` counts ordinary record compaction by tenant, signal, time
tier (`1h`, `6h`, `24h`), trigger and outcome. The trigger distinguishes regular selection,
a due promotion and a spare-slot promotion. Outcomes distinguish a tier with no qualifying group,
over-limit plans, pool or disk refusals, admissions, build deferrals, no-gain attempts and
reducing publications.
Build spans carry `storage.merge.tier` and `storage.merge.trigger` to link these outcomes
to a single merge's inputs and workspace.

`storage.merge.record.promotion.wait` records seconds from the first qualifying promotion observed
at a tier until a build in that tier starts. Admission retries keep the original timestamp.
`storage.merge.record.promotion.pending_since` reports the Unix time of that observation while
a promotion is still waiting, or zero when it clears. These are per-tenant, per-signal, per-tier
metrics. The clock starts when the planner first finds work during a probe.

Record candidates also include a compression rewrite when ordinary compaction selects nothing:
the oldest bucket's parts below the configured merge compression profile, bounded by the same
stored-byte cap and at most 16 sources. Sealed parts can need this rewrite too, so
`MergeCandidates` may be non-zero with `MergeBacklog == 0`; sealing only excludes size compaction.
Resting parts have reached their compression fixed point as well. Compression-only work waits
while ordinary compaction remains busy; it never displaces retention, ladder merging or straddler
batching. The rewrite uses the same memory admission and deferral as any other merge.

Each engine's `MergeShape()` exposes `BestMultiplier`, `IdleRounds` and `WaiveAfter`. Both score
stored-byte runs and waive the guards after three idle selections. The record shape retains
`Tiers`/`LargestTierParts`/`MinTierParts` as diagnostics, with a 128 KiB stored-byte tier floor;
sharing a tier is no longer required for selection.
Within a time ladder level, record runs rank by expected parts removed, then by stored bytes per
removed part and oldest input part ID. Resident-limited trials that neither
reduce parts nor perform retention, normalization or a required rewrite are discarded and excluded
for those exact inputs and resource settings. `recordengine.MergeShape.NonReducingMerges` counts
these trials; `Force` also respects their feedback. Changed inputs or memory/writer settings permit
another trial, and increasing the disk cap does so when the previous write sealed on that cap.
After four failed attempts or 256 MiB of discarded column bytes, an aligned bucket parks
its current inputs while comparable writer limits apply. New inputs can form runs and can
take parked parts when at least half the run's stored bytes are new. Ordinary background
merges abort before finalizing an output that cannot reduce part count. Retention, required
rewrites and explicit merges can still run. `recordengine.MergeShape.RewriteBackoff` reports
whether any bucket is parked under the current limits with background options.
Feedback resets on process restart and does not change the storage format.

### Drill-down per `(tenant, signal)` (`introspect.go`)

- **`Parts(tenant, signal) []PartInfo`** — one entry per flushed part the engine can **serve**: its
  own, plus the ones it adopted from a rival writer's index over a shared store (`engine/ARCH.md`,
  "Adopted parts"). `ID` (key prefix), time bounds, `Series`, `Rows`. In-memory, no backend I/O —
  safe to poll. The engines' `StoreStats.Parts` counter is the narrower quantity — parts this writer
  owns, the ones its merge can act on — so the two differ by the adopted set on a shared store.
  The engine-specific record `PartStat.SizeBytes` remains decoded bytes for compatibility and
  compression ratios; its new `DiskBytes` is the stored column size used for selection and sealing.
  Metric `PartStat.SizeBytes` already uses stored bytes. The cross-signal `PartInfo` omits these
  engine-specific fields.
- **`PartsDetailed(ctx, tenant, signal) ([]PartDetail, error)`** — augments each part with `Bytes`
  (summed backend object sizes), `Chunks` (sparse-index granules), `Columns` (`Name`, `Kind`,
  `Codec`, `Compress`, `Level` — the compression level, which for merged metric parts climbs a
  size-graduated ladder — and `Bytes`, the column object's size, 0 for a constant-collapsed column),
  and `OtherBytes` (every non-column object by name: `manifest`, `marks`, and the engine's indexes).
  Column `Bytes` plus `OtherBytes` sum to the part's `Bytes`, so a single column's share of a store —
  the metric timestamp column's, say — is measurable without shell access to a node. Reads object
  sizes from the backend, so call it for a drill-down view, not a
  high-frequency poll; each part is ref-held for the read so a concurrent merge cannot reclaim it.
  Returns `nil` (no error) when the tenant has no engine for the signal.
- **`Cardinality(tenant, signal, topN) CardinalityStats`** — the first stop for a
  cardinality-explosion incident. `TotalSeries`, `DistinctLabelNames`, `SymbolCount` (interned
  symbols), and `TopLabelNames` (the top-N label names by series count, each with `Series` and
  `DistinctValues`). `topN ≤ 0` returns every resident indexed label name; no backend I/O.
  Metrics with `DiskSeries` report a global `TotalSeries`. `TotalSeriesComplete=false` marks
  missing historical parts or a failed recount; the last count is then incomplete. `IndexScope=resident_head`
  marks label and symbol counts and `TopLabelNames` as resident active/frozen head metadata. The default
  `resident_all_series` scope includes the historical registry. This polling call performs no I/O.

- **`StreamCosts(ctx, tenant, signal, StreamCostOptions) ([]StreamCost, error)`** (`introspect.go`,
  record signals only) — the "**which service is costing me, and why**" drill-down: the flushed
  parts attributed to streams, or (with `GroupBy`, e.g. `service.name`) to a label's values.
  `Cardinality` reports *label* cardinality and `PartsDetailed` reports *per-part* layout; neither
  attributes bytes to a stream, nor says anything about the cardinality of the values inside
  `body`/`attrs`, which is what drives the cost. Per group: `Streams`, `Rows`, `RawBytes`,
  `DiskBytes`, and per column `RawBytes` / `DiskBytes` / `Distinct` / `DistinctNormalized`. Sorted
  by `RawBytes` descending; `TopN` truncates. Errors for `signal.Metric` (no per-record columns);
  returns nil for a tenant with no engine.

  - **`DistinctNormalized` is the field to read first.** It is `Distinct` over values with every run
    of ASCII digits collapsed to `#`. A group whose `Distinct` is large and whose
    `DistinctNormalized` is tiny is *mis-parsed at the source*, not expensive by nature — one
    templated line with an embedded timestamp or id, never turned into fields. On a real corpus one
    service read as 4,564,470 distinct bodies and 184 normalized templates: nothing to fix in
    storage, everything to fix in the pipeline. Both are HyperLogLog estimates from the same sketch
    the bloom builder uses to size its filters; measured against exact counts on that service's
    4,513,535 distinct bodies the estimate was **−2.4%**, and on its 184 templates **−0.5%**.
    `RawBytes` is not an estimate — it matched the exact byte count to the byte.
  - **`DiskBytes` is APPROXIMATE, by construction.** Compression is per column per frame and a frame
    spans whatever streams its rows fall in, so a stream's compressed footprint is not directly
    measurable — an exact number would mean compressing each stream separately, which would cost
    most of the ratio. Each frame's compressed size is apportioned across the groups holding its
    rows by their raw-byte share. Rows are `(stream, ts)`-ordered, so most frames hold one stream
    and the estimate is close; a group narrower than one frame is where it is not. `RawBytes` (the
    decoded footprint) is exact.
  - **Cost.** This is the heaviest introspection call in the library: every accounted byte column of
    every live part is read and decoded once (int columns and the timestamp are accounted
    arithmetically — a row is a fixed width there — so they cost nothing). It runs on operator
    demand, never on a schedule, and `Columns` narrows the decode to the columns in question.
    Nothing is accumulated on the ingest or merge path, deliberately: measured on real log bodies
    the per-row sketch work costs 350 ns against a 2288 ns/row record merge — **+15% on the merge,
    for one column**, on top of the ~21% bloom construction already takes. The trade is that the report costs a
    scan, and that it covers **flushed parts only** — the head holds no compressed bytes to
    attribute. Measured on a real 303M-row / 135 GiB-decoded log store (665 parts, 2256 services):
    **2m58s single-threaded**, ~8 GiB resident.
  - **Distinct estimates are budgeted.** `MaxSketchGroups` (default 4096, 8 KiB of sketch per group)
    bounds how many groups carry them; the budget goes to the groups with the most rows, which is
    free to rank because row counts come from the parts' in-memory row-range index. A group outside
    it reports `DistinctEstimated == false` and full byte attribution — the counts are absent, not
    zero. The cap is there for the pathological case (grouping a million-stream store by raw stream
    id), not to ration memory: a real corpus grouped by a pod-suffixed `service.name` yielded 2256
    groups, 18 MiB of sketch, against the ~8 GiB the decode itself holds.
  - Grouping by label rather than by stream id is the intended use: what an operator can act on is a
    service, and stream identity is a field policy that can change under them. An empty `GroupBy`
    groups by stream id (32 hex digits); a stream lacking the label lands in the empty key.
- **`EfficiencyStats(ctx) ([]TenantEfficiency, error)`** (`efficiency.go`) — the capacity/
  efficiency view: per `(tenant, signal)`, `Series`, `Parts`, `Points` (samples/records),
  `StoredBytes` (this node's on-disk footprint — under erasure coding with slot filtering that is
  the local shard, not the cluster-wide total), `BytesPerPoint` (the per-sample storage cost), and
  for metrics `LogicalBytes` (`Points × 16`) with `CompressionRatio` (logical/stored; 0 for the
  record signals, whose per-record logical size is not recorded). Reads object sizes from the
  backend like `PartsDetailed` — dashboard cadence, not per request.

### `Storage.AdmissionStats(tenant) AdmissionStats` (`admission.go`)

Per-tenant cumulative admission tally (shared across signals — the valves are keyed by tenant):
`Accepted`, `RejectedOOO`, `RejectedRate`, `RejectedCardinality`, `RejectedInFlight`, `RejectedRetention`,
`SampledDropped`, `Overflowed`, plus the `Rejected()` total. Drives "why is this tenant being shed?".
Records routed to a reserved tenant id (`reserved_tenant`) appear only in `ingest.rejected`.

### Injected metrics / traces / logs (`internal/obs`)

Observability is **injected, never owned**: pass `Logger`, `TracerProvider`, `MeterProvider` via
`Options`; each defaults to a no-op, so an unconfigured store emits nothing at zero overhead. The
library imports only the OTel **API** — the embedder owns the SDK and exporters.

Retention instruments are tagged by `signal` only. `storage.retention.dropped_parts` counts
whole live parts retired after confirmed catalog publication; `dropped_bytes` uses their recorded
stored-byte estimate, matching merge byte units and excluding sidecars not included in those
sizes. They are not an exact freed-space counter: query pins can delay object deletion. Failed or
unconfirmed publication does not advance them. `storage.retention.rewrites` counts published
merges that rewrite at least one retention straddler, not ordinary ladder-only compaction.
`storage.retention.lag_seconds` is the maximum live-part lag behind the last requested cutoff among
locally owned engines, floored at zero; no parts means zero, while a part at timestamp zero remains
real data. It is refreshed with the part-shape gauges, including zeroes for empty signals.

Cutoff and winning bound are one snapshot, scoped to the ownership term. Equal cutoffs prefer age,
then a signal byte budget, then the pooled budget. A policy change is reflected on the next authorized
merge request, including explicit admin compaction. `Inspect` does not resolve new size budgets or
perform backend I/O merely to display retention. Compare a live part's minimum with the requested
cutoff to diagnose cleanup lag; query age filtering is a separate read-path policy.

Metric instruments (all prefixed `storage.`):

| Instrument | Tags | Notes |
|-----------|------|-------|
| `ingest.accepted` / `ingest.rejected` | `signal`(, `reason`) | reasons: `out_of_retention`, `out_of_order`, `rate_limit`, `max_series`, `max_in_flight_bytes`, `reserved_tenant` (the `Tenant` callback derived an id in the reserved `wal` namespace; not counted in `AdmissionStats`, since no such tenant exists) |
| `ingest.sampled_dropped` / `ingest.overflowed` | `signal` | budgeted sampling / overflow routing |
| `flush.total` / `flush.duration` / `flush.rows` / `flush.bytes` | `signal` | head flushes; `flush.bytes` is stored part-column bytes for records (decoded bytes in older versions), the denominator of write amplification |
| `memory.admission.waiters` / `memory.admission.waiting_bytes` | `pool`, `operation` | live contended admissions and their effective reservation bytes, including requests that have not returned; raw requests above a build/merge pool's total are clamped for accounting |
| `memory.admission.slow_waiters` / `memory.admission.slow_waits` | `pool`, `operation` | live admissions older than one second, and cumulative threshold crossings, respectively |
| `memory.admission.wait.duration` | `pool`, `operation`, `outcome` | seconds for completed contended acquisitions, including canceled/failed waits and forced decode admissions; uncontended acquisitions are excluded |
| `merge.total` / `merge.duration` / `merge.parts_in` / `merge.bytes_in` / `merge.bytes_out` | `signal` | background merges; record byte counters sum stored column bytes, matching the selection unit (older versions counted decoded bytes). `bytes_out` against `flush.bytes` is how many times the engine rewrites what it ingests, `bytes_out`/`bytes_in` what one cycle gains |
| `merge.deferred` | `signal` | merges that selected parts and could not claim the process merge memory budget, so compacted nothing and left the work for the next cycle. Any sustained rate says compaction is bounded by `MergeMemoryBytes` — raise `MergeMemoryBytes` if part counts climb with it. Raising `MaintenanceConcurrency` does not help: a deferral only happens when the budget already admits fewer merges than the fan-out |
| `merge.order_deferred` | `signal` | two-generation merges deferred to preserve newer samples in excluded parts or frozen inputs; includes candidates rejected after concurrent changes. This is an ordering constraint, not a memory refusal; increasing the memory pool alone does not remove it |
| `merge.non_reducing` | `signal` | record compaction trials discarded because they neither reduced part count nor applied a required transformation |
| `merge.discarded_bytes` | `signal` | discarded stored column bytes and staged bytes accepted by streaming column writers before an early abort |
| `merge.early_stop` | `signal`, `limit` | ordinary record or metric descriptor compaction stopped before finalizing a non-reducing output |
| `merge.rewrite_backoff` | `signal` | record merge buckets parked after exhausting their speculative attempt or discarded-byte budget |
| `merge.over_budget_bytes` | `signal` | bytes a merge held beyond what it could reserve. Either it needed more than the whole `MergeMemoryBytes` budget, so it reserved all of it and ran alone (logged as `merge needs more than the whole merge memory budget`); or opening the parts it wrote took more than its grant and the rest was not free (logged as `merge opens its written parts past its grant`). A sustained rate says the budget is smaller than one merge of the store's parts — raise `MergeMemoryBytes` |
| `fetch.total` / `fetch.duration` / `fetch.series_matched` / `fetch.rows_returned` / `fetch.parts_scanned` | `signal` | reads; the metric engine's reads are streaming, so these are recorded when the iterator is **closed** — `duration` covers the whole iteration (the consumer's own per-batch work included) and `rows_returned` counts what was actually consumed |
| `fetch.decode_budget_forced_admissions` | `signal` | queries admitted **over** the decode-memory ceiling after their wait stalled (see below); a non-zero rate means the ceiling is not holding |
| `fetch.rollup_ambiguous_ties` | `signal` | timestamps where a read met downsample representatives rolled up with different aggregations, returned one aggregation's and left the others out (the batch carries `fetch.Batch.AmbiguousRollup`, and PromQL adds a warning). Any non-zero rate means nodes run different downsampling aggregations for one tenant, which must not happen; the engine logs the first once |
| `backend.ops` / `backend.bytes` / `backend.latency` | `op`(, `result`) | ops: read/write/list/delete/cas/size; results: ok/not_found/error |
| `rpc.attempts` | `op`, `result` | cluster RPC attempts, counted **on completion** so the result is known: `ok` / `timeout` (the per-attempt deadline fired) / `canceled` (the caller went away) / `error`. The error rate is `result!="ok"` over the total — a launch-time count could not express it |
| `rpc.retries` / `rpc.hedges` | `op` | sequential retries and hedged (concurrent) attempts |
| `rpc.shard_absent` | `op` | shard reads that failed over because an owner holds no data for the shard (a rebalance backfill that has not caught up, or a lagging membership view); a sustained rate means the ring and the data disagree |
| `rpc.shard_incomplete` | `op` | shard reads that failed over because this node holds the shard but is missing data for the window: the head it held unflushed (see `HasReadGap` above), or a part its index names that it cannot read (`WantedParts`). Expected briefly after a restart or a rebalance; sustained means no owner is flushing the shard, or repair is stuck. A store without a cluster layer has nothing to fail over to, so each such read also counts in `rpc.read_incomplete` |
| `rpc.read_incomplete` | `op` | reads that **failed** because no owner could answer the window completely — every owner disclaimed and at least one held the shard and knew it was short. Unlike `rpc.shard_incomplete`, which the query survives by failing over, any non-zero rate here is user-visible unavailability and the direct measure of what repair owes |
| `repair.attempts` | `result` | cross-node part repair attempts: `local` (a want this engine's own index already covered, or whose part still opened from this node's own backend — no network call), `fetched`, `absent` (every expected owner answered and none had it), `incomplete` (the peers reachable were a strict subset of the shard's owners, so nothing was concluded), `failed` (a peer could not be reached, a copy did not finish, or a part arrived but was not committed). Counts are per part: a want answered by a split group also counts one attempt per member it asks for; `fetched` counts each part published once, however many wants it answered, and nothing for a part already live or superseded by another in the same commit; a group that must be committed whole is committed whole or not at all, so every member of one the pass could not complete counts as `failed` — a sustained `failed` rate with `WantedParts` flat can be one such group, and a member no owner holds shows as `absent` beside it until the want becomes a hole. A sustained `incomplete` rate means the ring cannot fill the shard's owner set. One repair pass runs at a time per engine, so `Admin.MaintainNow` racing the maintenance loop neither copies a part twice nor counts it twice: `fetched` is parts actually published, and the same holds for `RepairStats` |
| `repair.lost_parts` | — | parts **acknowledged as lost**: a hole committed at their identity because no owner held the part or any successor of it. A monotone counter on purpose — data loss is a fact, not a level, and a gauge that a restart or a later repair clears erases the only record that the shard lost data (ClickHouse's `/lost_part_count` is the same choice). Any increase is alertable, and it is corroborated per shard by `SignalStats.LostParts` |
| `repair.revoked_holes` | — | holes replaced by the part turning up after all. It does not lower `repair.lost_parts` |
| `disk.out_of_space` | `signal` | gauge: 1 while an engine refuses writes for want of bytes or inodes. Alertable on its own — the node looks healthy while it is happening, and nothing else distinguishes it from a slow backend |
| `disk.rejected_writes` | `signal` | writes refused because the medium cannot store them, published with the gauge on each flush attempt (the ingest path that counts them carries no context of its own). Rises only while the gauge stands |
| `wal.appends` / `wal.fsyncs` / `wal.rotations` | — | WAL activity |
| `wal.written` | By | Cumulative bytes written to WAL files before checkpointing |
| `wal.descriptor_references` | — | First-sample series references to published metric descriptors, including references in packed blocks |
| `wal.descriptors_omitted` | — | Primary WAL registrations omitted through a local WAL or confirmed catalog binding |
| `wal.packed_blocks` | — | WAL frames carrying multiple singleton references |
| `wal.sync_failures` / `wal.sync_failing` | — | background fsyncs that failed, and a gauge: 1 while the latest sync pass had a failure (`StoreStats.WALSync`). A non-zero gauge means `WALSyncInterval`'s power-loss bound is not holding; the sync retries every tick, so it clears on its own once the disk recovers |
| `corruption.detected` | `component`, `disposition` | on-disk artifacts that failed an integrity check. `disposition=fatal` is an operation that failed on one: a corrupt manifest or bucket index (`part`, `bucket_index`) fails the load. These count only errors carrying a corruption sentinel, never a backend that failed to answer. `disposition=wanted` is a part that stayed corrupt over three consecutive loads and was handed to repair as a want (`part`), one count when it is handed over. `disposition=tolerated` is corruption the engine fell back from and served on: a bloom sidecar (`bloom` — the part stops pruning on that column), a part's identity object (`part_identity` — its rows stay unresolvable until a merge rewrites the part), the paged series index or series-stats sidecar (`series_index`, `series_stats` — slower opens and aggregates), marks (`marks` — no granule pruning), an adopted part (`part` — left out of the read set), a record part whose rows are not timestamp-ordered within a stream, or whose stream column is not grouped in stream order (`stream_order` — merged without losing a row from a whole decode, once per merge that reads it, but its windowed reads are already unreliable), a damaged WAL region (`wal` — one count per region replay skipped at `Open`; its records are lost, a Warn log names the segment, offset and bytes, and the segment is copied aside as `{segment}.damaged`, the newest four kept). A tolerated artifact counts at every open or first read that meets it, so a steady rate is one damaged part read repeatedly, not new damage |
| `index.fenced_loads` | `signal`, `reason` | bucket-index loads that failed and left the engine refusing commits (`SignalStats.IndexFenced`). `reason` is `corrupt` (a damaged index or part; a part that stays so is handed to repair after three loads), `unsupported_version` (a part written by a newer release; never clears until this node is upgraded) or `unavailable` (the backend failed to answer). A fenced engine retries once per maintenance cycle and each failure counts again, so a steady rate is one engine that stays fenced; a single count that stops is a transient failure the next retry cleared. A corrupt artifact behind it also counts in `corruption.detected` with `disposition=fatal` |
| `index.establish_failures` | `signal`, `reason` | attempts to make a new tenure's first index commit that did not land (`SignalStats.TenureUnestablished`). `reason` is `conflict` (the commit lost the index CAS to another writer — a predecessor still committing, or another node that believes it owns the shard) or `unavailable` (the backend failed the load or the commit). Each flush and each merge makes one attempt, so a steady rate is one engine whose tenure never establishes and whose head is growing; a few counts right after a handoff are the predecessor's last commits |
| `parts.orphans_swept` | `signal` | part objects no index entry names, deleted by the sweep at open: what failed flushes and merges of the previous process left behind. It moves only at `Open` (and a cluster owner's backfill reload) — a flush that fails at runtime leaves its objects until the next restart — so a flat line says nothing about orphans accumulating now |
| `tenant.reserved_skipped` | `source` | a tenant whose id is reserved (`wal`, any case, or containing `\`) was found and left untouched, each also logged at Error with the tenant and prefix. `source` is `recovery` (a bucket index in the backend), `wal_replay` (a WAL directory), `bootstrap` (an etcd shard claim) or `partsync` (a peer's prefix). Only a release predating the reservation writes such a tenant; its data stays on disk, unserved, until an operator moves it |
| `parts.orphans_deferred` | `signal` | unnamed part objects the same sweep **kept** because their part id is younger than `Options.OrphanGrace`: over a shared store such a part may be another node's flush or merge that has not committed yet. Counted by every load that defers them, so it is a rate of deferrals rather than a count of distinct objects. A steady rate on a store only this node writes means failed flushes whose leftovers wait for a load after they age; it only matters if it keeps growing, which is disk or inodes held by debris |
| `cluster.self_absent` / `cluster.fenced` | — | gauges, published once per maintenance cycle: 1 while this node is missing from the member set, and 1 while it is past its lease's fence deadline (`ClusterStats.Fenced`). Alert on `fenced` for a partition: it turns on at the deadline, while `self_absent` waits for the keep-alive stream to close. Sampled per cycle, it can miss a fence shorter than one |
| `cluster.primary_refusals` | `signal` | writes this node refused as a shard primary because it could not prove its claim (`cluster.ErrNotPrimary`). Counted on the refusing node — the only one that knows why — on every refusal, so a fence shorter than a maintenance cycle still shows here |
| `wal.segments` / `wal.bytes` | `signal` | gauges: the durability backlog on disk, published with the head gauges below. Segments accumulate exactly while flushes are not retiring them, so a rising count is `head.age` seen from the disk. Zero (not absent) for an engine with no WAL — the ephemeral in-memory one |
| `head.bytes` / `head.items` / `head.series` / `head.identity_bytes` / `head.age` | `signal` | gauges: the unflushed side, which no `parts.*` gauge reaches. Published **before** the cycle's flushes, so they report the cycle's high-water mark rather than the empty head a healthy flush leaves behind. `age` is seconds since the head took its first bytes after the last flush (0 means an empty head, and only that — a live head is floored above 0, since a coarse clock would otherwise report a freshly filled one as empty) — the flush lag, and the oldest of this node's tenants rather than an average that a freshly drained one would hide. `series` / `identity_bytes` span the all-time identity set, which a flush does not drain (see `IdentityBytes` above) |
| `head.reusable_bytes` | `signal` | idle record-head buffer capacity, summed over tenants. Separate from flushable `head.bytes`; metrics report zero |
| `parts.total` / `parts.sealed` / `parts.merge_backlog` / `parts.merge_candidates` / `parts.merge_force_candidates` / `parts.merge_candidates_stale` / `parts.bytes` / `merge.cap_bytes` | `signal` | gauges: the merge selector's view of the parts, published after a full maintenance cycle and when catch-up drains, summed over this node's tenants (`cap_bytes` is the largest threshold in effect, not a sum — it is a threshold, not a quantity). `merge_candidates` and `merge_force_candidates` are `SignalStats.MergeCandidates` / `MergeForceCandidates`, with the size cutoff re-measured after the cycle's merges. When that re-measure cannot read part sizes the two keep the values they last had and `merge_candidates_stale` reads 1 until a cycle measures again; otherwise it reads 0. `merge_backlog` flat with `merge_candidates` pinned at 0 is stuck work while `merge_force_candidates` is above 0, and an engine at rest while it is 0. `parts.bytes` over `parts.total` is the average part size, which says whether a rising count is parts that grew or a merge that stopped. Per-tenant detail is `Inspect`, which needs no meter |

Tracing emits coarse spans (`engine.flush`, `engine.merge`, `engine.fetch`, backend ops, cluster
RPCs) with W3C trace-context propagation across the cluster transport. Logs are context-plumbed via
`go-faster/sdk/zctx` (trace-correlated); admission shed events log at Warn only when rejections occur.

**Fetch timing.** Recording `recordengine.fetch` and `engine.fetch` spans report aggregate
`storage.fetch.*_ns` attributes. Both include planning and active scan time. Record fetches also
report part selection, granule Bloom pruning, predicate evaluation, ranged projection, and final
sorting and batch construction. Raw metric fetches separate on-disk series selection, decode
estimation and admission, prefetch, active iterator work, and sample merging. Active iterator time
excludes time between calls to `Next`. A timed phase can report zero at the clock's resolution.
Phases without a measurement omit their timing attribute.

Column-open, whole-column read, frame-read and frame-decompression times describe work within these
phases. Frame counts and bytes cover ranged column data, including read-ahead, and describe calls
to the storage backend, which may serve them from cache. Timings can overlap or exceed elapsed time
when workers run concurrently. The engines report one set of attributes per fetch.

Record fetches report `storage.parts_read_parallel` for parts assembled from parallel scans,
`storage.read_parallel_workers` for the widest group including the caller, and
`storage.read_parallel_fallbacks` for retries after memory admission fails.

**Long memory waits.** Pools are `build`, `merge` and `decode`; operations are `flush`, `merge`
and `query`. These labels contain no tenant, series, object key or request ID. A wait older than
one second emits `memory admission wait is slow` while still blocked. The warning includes raw
requested and effective reserved bytes, pool limit/usage/free bytes, queue depth and head size, elapsed time and
any context deadline. Completion or cancellation emits `memory admission wait finished` with its
outcome. Each message is limited to one per 30 seconds per pool/operation; metrics and spans still
record every wait. Values describe reservation accounting, not measured process RSS. Wait gauges
count budget reservations, not other requests queued behind an engine's flush or writer locks.

`storage.memory.wait` OTel child spans carry pool, operation, requested/reserved bytes, initial
pool state, a slow event and final outcome (`admitted`, `canceled`, `forced`, `failed`). Go execution
traces contain a region of the same name and a pool/operation annotation. Goroutine profiles carry
`storage.memory.pool` and `storage.memory.operation` pprof labels during the wait. CPU profiles do
not sample parked time; use a goroutine profile or execution trace to see an ongoing wait. Block
profiles depend on embedder configuration and completed blocking intervals. The library does not
enable global CPU/block profiling or change admission deadlines, FIFO order or decode force policy.
Regions require tracing to be active when the wait begins; labeled goroutine snapshots also expose
waits that started before a trace window.

For Prometheus, `sum by (pool, operation) (storage_memory_admission_slow_waiters) > 0` detects
currently long waits; `storage_memory_admission_waiters` and
`storage_memory_admission_waiting_bytes` show their live backlog. Duration histograms alone cannot
reveal a request that never returns. Missing series mean no observed contention; use `or vector(0)`
when a dashboard needs an explicit zero. Per-query hard memory limits reject instead of queueing,
so they do not produce wait diagnostics.

**Disk pressure (a full disk or an exhausted inode table).** Before each flush an engine asks its
backend for free bytes *and* free inodes and compares them against the pending part plus
`Options.MinFreeBytes` / `Options.MinFreeInodes` (`WithDiskReserve`). A flush that cannot fit never
starts — the samples stay in the head, no part sequence is burned — and the verdict latches: ingest
rejects with an error wrapping `backend.ErrNoSpace`, `SignalStats.OutOfSpace` and
`storage.disk.out_of_space` go up, and reads keep serving. It clears on the next flush that finds
room, so a node that was freed up recovers without operator action, and process readiness is
deliberately untouched (a restart would trade a storage problem for the loss of every unflushed
sample).

Three things an operator should know:

- **Inodes are their own axis.** A volume with terabytes free still fails every create once its
  inode table is exhausted, and a part is many small objects. Only a unix `statfs` reports it: on
  Windows, and on a filesystem that allocates inodes dynamically (btrfs), the count is unknown and
  only the byte axis binds.
- **The reserve exists so compaction can still run.** A merge must write its output before it can
  retire the inputs that would free the space, so a disk at 100% cannot compact its way out. The
  default is small; a negative value waives that axis entirely.
- **A backend wrapper that hides `backend.SpaceReporter` / `backend.InodeReporter` disables all of
  this**, exactly as it disables the merge cap — the capability is a type assertion, and an
  unforwarded one reads as an unbounded disk. The in-tree wrappers (read cache, metering, the EC
  read wrapper) forward both.

**Record query refusals.** `Options.MaxQueryBytes` rejects with `readbudget.ErrExceeded` before a
record fetch allocates past its structural allowance. The charge follows selected-column decode
scratch and actual in-window result accumulation; it is not the full logical size of overlapping
parts. Whole timestamp/int arrays and dictionary metadata still cost memory even for a narrow
window, and unsized legacy columns use conservative whole-part bounds. Refusal reports the new
reservation, current holding and limit; a zero holding does not imply contention. Decode scratch
returns between parts and result reservations return on iterator Close. Raising the limit changes
the query guard for every record read, not just a metadata endpoint.

**Shared record query limit.** `Options.MaxRecordReadBytes` caps simultaneous record-engine
reservations across tenants and signals on one Storage instance. The default is half the detected
memory limit, or 512 MiB when detection finds no limit. A negative value disables the shared cap.
An error labeled `shared record read memory` means that the process-level allowance was full.
The per-query cap still applies independently.

**Decode-budget forced admissions.** `Options.DecodeMemoryBytes` caps in-flight decoded bytes; a
query reserves its estimate before reading parts and blocks while it does not fit. That wait is
bounded on purpose: it ends on the query's context, and a waiter that is the queue head for
`engine.DefaultDecodeBudgetForceAfter` without the budget draining is admitted anyway — logged at
Warn (with the estimate, the in-flight bytes and whether the read carried a `fetch.Scope`) and
counted here. A steady rate means either the budget is undersized for the query mix, or an embedder
holds several iterators open per query without passing a `fetch.Scope` — the latter shows up as
`scoped=false` in the log line.

#### Key enumeration spans

`LogKeys` and `TraceKeys` emit `storage.keys`; peer-side enumeration emits `storage.keys.local`.
Their `storage.keys.lookup` and `storage.keys.gapCheck` children separate engine lookup from
completeness checks. Both propagate context into `recordengine.Engine.KeysContext`.

`recordengine.keys` has fixed children `recordengine.keys.lock`, `.streams`, `.records`, `.parts`,
and `.sort`. A long `.lock` means state-lock contention; a long `.streams` with many
`storage.part_lookups` means membership resolution work. `storage.parts_scanned` and
`storage.parts_live` describe footer enumeration, while `storage.keys` counts distinct results.
`storage.streams` and `storage.streams_matched` bound identity work. Spans contain counts, not log
values or attribute keys; EXPLAIN profile nodes remain separate from these OpenTelemetry spans.

#### Aggregate read spans

`engine.countGrid` reports `storage.series_matched`, `storage.parts_scanned` and
`storage.grid_steps` for timestamp-only range counts. A common-window existence proof avoids
numeric decoding; this span does not carry value-aggregate pushdown reasons.

`engine.aggregateRange` / `engine.aggregateStep` / `engine.aggregateStepNamed` /
`engine.aggregateWindow` carry the attributes that say **why** an aggregate read was slow, not only
how long it took:

| Attribute | Meaning |
|-----------|---------|
| `storage.series_matched` / `storage.parts_scanned` | plan size |
| `storage.stats_pushdown_reason` | `ok`, `grid_unusable`, `partial_coverage`, `overlapping_parts` |
| `storage.stats_pushdown_parts` | how many sources tripped the reason (0 for `ok`/`grid_unusable`) |
| `storage.samples_decoded` | samples decoded **and** folded — the input quantity that explains the duration |
| `storage.step` / `storage.window` | the requested grid (window form only) |
| `storage.window_grid` | whether the fine-bucket grid was usable (window form only) |
| `storage.series_emitted` / `storage.windows_emitted` / `storage.stopped_early` | outputs, recorded when the iteration ends (window form only) |
| `storage.decode_duration_ms` / `storage.fold_duration_ms` | coarse phase split of the per-series work (window form only) |

`engine.aggregateWindow` also emits one child span, `engine.aggregateWindow.plan`, around matcher
resolution and plan construction. Decode and fold get accumulated durations instead of spans: they
interleave once per series in a streaming, series-major iteration, so neither is a contiguous
interval, and a span per series or per part would put thousands of spans in one query's trace. Both
the clock reads and the child span are skipped entirely when the parent span is not recording.

**Reading `stats_pushdown_reason`.** Anything but `ok` means every matched series decoded its value
column rather than folding the parts' precomputed stats:

- `grid_unusable` — the requested window is not a whole multiple of the step, so a window edge can
  fall inside a fine bucket and no bucket-level shortcut is exact. A query-shape problem: round the
  range to a multiple of the step.
- `partial_coverage` — `storage.stats_pushdown_parts` parts reach outside the query range, so their
  whole-part stats would count out-of-range samples. **This is the one compaction makes worse** — see
  the trade-off note in `engine/ARCH.md` ("Aggregate pushdown"): fewer, larger parts are less likely
  to be contained in a dashboard's window, so a store compacted from 71 parts to 3 can lose pushdown
  eligibility entirely for a 6h query.
- `overlapping_parts` — `storage.stats_pushdown_parts` sources overlap a predecessor in time, so a
  timestamp could be double-counted. Each in-memory tier — recent tier, mid-flush buffers, head — is
  one such source alongside the parts. A layout property, not a query one; backfill and out-of-order
  ingest produce it, and `Config.RecentWindow` does whenever a query reaches back past the tier
  (the tier mirrors samples that also live in a part).

**EXPLAIN ANALYZE** (`query/profile`): `profile.WithCollector(ctx)` opts a single query into a
per-operator timing tree; distributed reads graft each peer's subtree under a `remote {addr}` node.
Record fetches expose `parts_pruned_range` separately from `parts_pruned_bloom`; the corresponding
trace attribute is `storage.parts_pruned_range`. It counts parts rejected by persisted physical
int64 column extrema before any condition-column decode.
The `parts_read_ahead` counter counts parts consumed from an admitted read-ahead.

## Act

### `Storage.Admin() Admin` (`admin.go`)

Imperative operator control, complementing the background maintenance loop (it holds no state):

- `Flush(ctx, key, signal)` — drain a head to an immutable part now (no-op if nothing ingested).
- `Compact(ctx, key, signal)` — merge a signal's parts now, applying the tenant's resolved policy
  (retention cutoff, plus downsampling/recompression/precision for metrics). The same merge engine
  the loop runs — no parallel path.
- `CompactNow(ctx, key, signal)` — compact even when the selector would decline: the escape from the
  stuck state above (`MergeCandidates == 0`, `MergeForceCandidates > 0`), which `Compact`/`MaintainNow`
  cannot break because a cycle that selects nothing is a no-op. It overrides the **selection
  heuristic only** — the seal threshold, the run's cumulative-bytes cap and the merge memory bound
  still apply, so a forced merge reads, writes and holds no more than a background one. Sealed
  parts remain excluded from size compaction; retention and compression rewrites can take them.
  One call compacts one group; call it again to make further progress.
- `Retention(ctx, key)` — compact every signal for a tenant (drops parts past the policy cutoff).
- `PruneIdentities(ctx, key) (int, error)` — drop the identities retention left without data across
  **every** of a tenant/shard's signals and report how many went in total. The background loop does
  this after anything that changed the part set, but only past its thresholds (a minimum index size,
  and a quarter of it dead), so this forces a sweep now — after a cardinality incident, say — and
  returns the count rather than a silent no-op. Watch `SignalStats.IdentityBytes` for the effect;
  signals with no engine on this node contribute `0`.
- `Rebalance(ctx)` — reconcile cluster ownership immediately (no-op single-node).
- `MaintainNow(ctx)` — run one full maintenance cycle (flush + merge + retention across owned engines);
  merge-only catch-up between ticks belongs to the background loop.

Every one of these mutates the backend, so on a store opened with `WithReadOnly()` they all return an
error wrapping `ErrReadOnly` (as do the `Write*` methods and `Reset`); the read side — `Inspect`,
`Parts`/`PartsDetailed`/`Cardinality`/`StreamCosts`, `AdmissionStats` and the fetchers — is
unaffected, which is what makes a read-only handle the right shape for an offline inspector.

The retention cutoff both paths pass to the merge is `max(age cutoff, size cutoff)`. The age cutoff
uses `tenant.Retention.AgeFor`: a positive `PerSignal[signal].MaxAge` overrides the default `MaxAge`,
whether longer or shorter. Zero per-signal fields inherit; a zero default age retains forever.
`Retention.Validate` lets embedders reject negative bounds, unknown signals and per-signal byte
budgets above a configured pooled ceiling before publishing a policy. Runtime lookups ignore
unknown signal keys and treat nonpositive overrides as unset.

Write admission can also enforce the age cutoff with `WithRejectOutOfRetention()` (or
`Options.RejectOutOfRetention`). It is disabled by default for backfill. A row strictly below the
signal's age cutoff is rejected as `out_of_retention`, included in `AdmissionStats.RejectedRetention`
and `storage.ingest.rejected{reason="out_of_retention"}`. The exact boundary is retained. A zero
age disables this valve. Coarse rate admission retains precedence; timestamp admission then runs
before lossy sampling, identity admission and WAL staging, with each rejected row counted once.
Exemplars use their own timestamps and signal policy, remain best effort,
and do not change the producer's metric-point rejection count. Byte-budget retention stays eventual.

The size cutoff comes from the tenant's byte budgets, and there are two, both enforced (`retention.go`):

- `tenant.Retention.MaxBytes` is **pooled**: the tenant's parts across all signals/shards on this
  node are summed and dropped oldest-first until the total fits. It is the tenant-wide outer bound.
- `tenant.Retention.PerSignal[signal].MaxBytes` bounds **one signal at a time**, from that signal's parts
  alone. It exists because a pooled budget has no isolation: on a tenant whose metrics dwarf its
  logs, metric growth alone moves the shared cutoff and evicts log history that never grew.

A signal's cutoff is the later of whichever budgets cover it, so setting both gives per-signal
isolation under a total ceiling. Only the newest part of each budgeted *signal* is exempt from the
drop, so the floor is one part per signal rather than one per tenant — pair a budget with
`Limits.MaxPartSize` to make that granularity small.

Byte retention caches the total size of each part's stored objects on its reader. A change to the
tenant's part set or budget recomputes the cutoff using retained sizes for unchanged parts. The
cutoff is memoized between changes. Erasure-code conversion changes stored bytes under the same
part identity, so it invalidates both the tenant's cutoffs and its readers' size measurements.
`PartsDetailed` reads the current per-object breakdown for display.

In **cluster mode**, `Flush`/`Compact`/`CompactNow`/`PruneIdentities` act only on shards this node holds the etcd
compaction claim on, returning `ErrNotOwner` otherwise — so a shard's parts are still written by exactly one node,
the invariant the maintenance loop preserves. The claim rather than ring primacy: a node whose lease has lapsed is
fenced and holds nothing, and a node whose ring view is stale still resolves itself as primary. A node that has not
reconciled yet (opened moments ago) reconciles once before refusing, so an operator never waits out a maintenance
interval for a shard that is plainly its own. Single-node owns everything.

## Upgrading to part manifest version 3

**Every node must run a release that reads manifest version 3 before any node writes one. A rolling
update across it is unsupported: stop all nodes, upgrade, start.**

Record-engine flushes and merges write version-3 parts (trailer dictionaries and merge-sizing
stats); metric parts stay version 2. A node on an older release cannot read them:

- a release with the fenced index load refuses the part with `unsupported version 3`, reports
  `IndexFenced` with `index.fenced_loads{reason="unsupported_version"}` and
  `corruption.detected{component="part",disposition="fatal"}`, disclaims its reads in a cluster, and
  stays fenced until upgraded — it never hands the part to repair;
- a release from before that fence can commit a bucket index without the parts it could not open,
  and so drop them.

Parts written by earlier releases (versions 1 and 2) stay readable; nothing is rewritten.

## Upgrading to the downsample rollup marker

**Every node must run a release that writes the rollup marker before any node runs maintenance on it;
a rolling update across it is unsupported.** An older node ignores and drops the marker, putting the
parts it rewrites back on age-only forcing, and the next rollup of such a part counts each of its
`Count` representatives as one sample.

## Ranged column reads (`backend.ReaderAt`)

A part stores one object per column. Without ranged reads, touching any block of a column transfers
the whole column, so **read cost is independent of selectivity** and part size bounds process memory
rather than disk: a selector matching 16 of 210k series pays for all 210k.

`file` and `s3` read ranges natively (`pread`, the `Range` header); `Memory` copies the range. The
block-sliced query path opens a column with `PartReader.ColumnBlocks`, which reads the column's
directory and then only the compression frames holding the matched rows.

Two things an operator should know:

- **The compression frame is the read floor** (`WithCompressBlockBytes`, 64 KiB uncompressed by
  default). A single-series fetch pays one frame per column however few rows it wants, so on a part
  small enough to fit in a frame there is nothing to save.
- **A backend wrapper that hides `backend.Sizer` or `backend.ReaderAt` silently reverts this.**
  `backend.ReadAt` falls back to a whole-object read, and `backend.SizeOf` to reading the object to
  measure it. Both are correct and both are the cost this avoids. The in-tree wrappers (read cache,
  metering) forward them.

## Backend object sizing (`backend.Sizer`)

`PartsDetailed` needs per-object byte sizes. The `backend.Backend` seam exposes none directly; the
optional `Sizer` capability (`Size(ctx, key) (int64, error)`) does. Use `backend.SizeOf(ctx, b, key)`:
it takes the `Sizer` fast path when available and falls back to a full `Read` otherwise. Memory and
file backends implement `Size` cheaply (in-RAM length / `os.Stat`); the cache and instrumentation
wrappers delegate; s3 uses the `Read` fallback.

## Streamed writes over S3 (`backend.ObjectCreator`)

A part's large columns can be handed to the backend as they are produced instead of held whole, so
a writer's resident set is a frame rather than an object. `file` does this with a temp file;
`s3` does it with a multipart upload, available when the `ObjectStore` implements
`s3.MultipartObjectStore` (the `NewAWS` adapter does). `backend.StreamsWrites(b)` answers whether a
given backend actually streams — a wrapper answers for the backend beneath it, because a merge
sizes its output part against that answer.

Objects below `8 MiB` never start an upload: they accumulate and commit as one `PutObject`, so
marks, manifests, watermarks and small columns cost the same requests they did before.

**The bucket needs an `AbortIncompleteMultipartUpload` lifecycle rule (1 day is enough). This is a
precondition, not a recommendation.** A crashed writer leaves an incomplete upload, and an
incomplete upload is *not an object*: it appears in no `ListObjects`, so the orphan sweep that
reclaims a crashed writer's committed objects cannot see it. The lifecycle rule is the only
mechanism that ever reclaims one, and until it runs the uploaded parts are billed storage. The
writer aborts its own upload on a clean failure path — on a context detached from the cancelled
one, precisely so a cancelled merge still cleans up — but a killed process cannot.

The conditional put is never a multipart upload. `PutIfAbsent` and `CompareAndSwap` are the
bucket-index and manifest commit points and stay single conditional requests, whatever their size;
a multipart complete carries no precondition, so routing one through it would turn a CAS into an
unconditional overwrite.

## Merge memory admission (`MergeMemoryBytes`)

`BuildMemoryBytes` overrides shared build admission capacity while keeping the existing merge
allowance. `MetricFlushMemoryBytes` independently sets the metric flush workspace target. Increasing
capacity alone admits more overlap without enlarging jobs or output parts. A configured build pool
must fit the bounded merge allowance and flush target. These are workspace estimates, not RSS caps.

Every engine in the process draws its merge memory from one budget. How many merges run at once is
derived from that budget — enough that each gets a usable allowance — capped by the maintenance
fan-out, so lowering `MergeMemoryBytes` buys **fewer, better-fed merges** rather than the same
number of starved ones. A 16-core node with a 2 GiB limit runs 4 concurrent merges, not 16: the same
total resident bytes, a longer compaction cycle in wall-clock.

A background merge that finds the budget committed is **deferred**, not queued: it compacts nothing,
increments `storage.merge.deferred`, sets `MergeDeferred` on that engine's `SignalStats`, and the
next cycle retries previously deferred engines **one at a time**, before starting the remaining
pressure-ordered parallel tasks. Each gets a turn without another task from that cycle holding the pool,
even when its request exceeds one share; operator merges retain priority and can still defer it.
Serial retries also serialize those engines' flush and cluster work. `runMaintenance` cannot service a
size-triggered flush until a whole cycle's fan-out returns, so parking a merge on a busy budget
would hold back the memory relief the budget exists to bound.

Two-generation metric heads report sample-order deferrals separately through
`storage.merge.order_deferred`. They also set `MergeDeferred` for scheduling fairness. Disjoint
time windows or validated canonical-ID ranges retain merge/flush overlap; a sustained rate with
rising parts requires checking compaction convergence, rather than assuming a larger pool helps.
Manual merges surface the ordering refusal as an error; background maintenance retries.

`Options.MetricCompactionDuplicatePolicy` defaults to `any` for ordinary background
compaction of known-raw metrics on standalone file stores. A conflicting duplicate
can return a different value after compaction. Set `last_write_wins` to preserve
the newest value across future compactions. A later policy change cannot restore
discarded values.

Numeric `storage.merge.plans` reports `search_paused` when a bounded candidate search has
more work and `waiver_retry` while checking or advancing the size waiver. Both leave
catch-up runnable without requiring another flush. Ordinary numeric jobs with independent
time or series ranges can consume spare worker slots if their separate grants fit the
existing pool. The `parallel_*` outcomes identify which check stopped another numeric job.
An ordering rejection records the omitted part or pending generation in a debug log, with
its time and series bounds. Active builders appear in `storage.merge.builds_active`.

A record merge reserves **its share, or what it needs if that is more**: its sources as their
manifests bound them (read-ahead windows, frame buffers, dictionaries), its encoders and room
for its writers. A merge over parts the manifest cannot size (written before sizing stats) reserves
its share and tops it up once it has opened them — never waiting while it holds — or, when it would
have to wait, hands its grant back and queues for the whole; a background merge that finds the
difference taken is deferred like any other. A request above the whole budget is clamped to it: a
waiting merge queues for the whole pool and runs alone once it drains, a background one takes it only
when it is all free (at the start of a cycle, where deferred engines go first), and either counts what
it holds past the budget in `merge.over_budget_bytes`. The need can be several shares: a flushed log part whose body column was
written unframed is read whole, and a merge of four such parts (154 MiB decoded) reserves 237.3 MiB,
of which it holds 159 MiB, whatever a smaller share says. The reservation leaves the writers room
for one part at the cap and its finish, so a merge seals parts at the cap, not below it.

`Admin.Compact`, `Admin.CompactNow` and `Admin.Retention` **wait** for the budget instead of
deferring, so an operator command never silently does nothing. `Admin.MaintainNow` runs the
background cycle and therefore defers like it.

For metric chunks, `PartsDetailed.Chunks` reports the recorded chunk count;
`GranuleSize` is their maximum row count. Decode-cache bytes include retained numeric capacity
and entry overhead for these chunks, rather than only the number of decoded sample bytes.

Flush workspace metrics distinguish the configured output target from the admitted reservation:
`storage.flush.reservation.bytes` labels `component=reserved|target` and a bounded `phase`;
`storage.flush.reservation.wait` records admission wait by phase. `storage.flush.output.series`
counts distinct identities per completed candidate, including candidates not yet catalog-published.
`storage.flush.head_phase` records seconds per event for rotation waits, resident head waits,
admission waits, publication, and successful frozen-to-published lifetimes.
`resident_budget_wait`, `frozen_slots_wait`, and `active_limit_wait` split `resident_wait` by the
reason observed before a writer parks. The aggregate byte limit takes priority when both apply.
`rotation_engine_pressure`, `rotation_size`, `rotation_periodic`, and `rotation_explicit` record
successful two-generation rotations by request trigger. Their time includes build dispatch.
`generation_build_dispatch` and `generation_build` measure freeze-to-builder start and the builder
lifetime. `build_descriptor_preflight` measures descriptor work and `build_descriptor_join`
measures how long the numeric builder waits for it after completing its own work.
`replica_coverage_check` measures coverage validation. `replica_coverage_write` and
`replica_coverage_write_failed` measure coverage publication attempts before the catalog commit.
`storage.flush.replica_covered_rows` counts rows retired through locally readable batch coverage.
`retained_registry_generation` counts successful builds from sample-only rotations, with zero
duration. Standalone assigned-ID engines with fixed two-generation rotation retain the registry
by default within the resident head limit after reserving two rotation targets.
`MetricRetainedHeadIdentityBytes` can lower that allowance or enable retention for canonical IDs.
`publication_fifo_wait` measures ready output waiting for an earlier generation.
`publication_warmer_wait` measures the time the oldest ready result waits for the previous
watermark handoff. `publication_dispatch_wait` covers the coordinator delay after these waits.
`publication_watermarks`, `publication_lock_wait`, and `publication_catalog` measure synchronous
watermark work, publication lock acquisition, and the catalog commit respectively.
`catalog_to_retired` measures from successful catalog publication to frozen-slot release.
`coalesce_frozen` measures a successful build from two already-frozen metric generations.
`watermark_refresh` measures the subsequent shard-local cache warming pass.
`storage.backend.object_write_bytes` counts payload bytes by object kind, operation phase, and
outcome (`ok`, `aborted`, `error`, or `conflict`). Streamed bytes are attributed at commit or
abort. Whole-object writes count attempted payload bytes. These counters describe backend
operations and omit filesystem metadata and writeback.
`storage.flush.generation_starts{signal,concurrency=single|overlapping}` records two-generation
stream builders starting while zero or one other builder is executing. Finished-but-uncollected
results are excluded. These are overlapping build lifetimes, including admission waits, not CPU
utilization; completed output overlap and runtime traces establish useful parallel work.
`storage.flush.build.workers` and `.jobs` record admitted concurrency and planned jobs per attempt;
zero jobs identifies legacy sequential planning. `.fallbacks{reason=plan|workspace}` counts retries
through that planner. Two workers reuse the planner grant and request only a nonblocking aggregate shortfall;
one admitted worker with several jobs means those jobs run sequentially. These count admission,
not active CPU utilization or successful publication; failed attempts remain observable.
`storage.flush.build.memory.bytes{component}` records shared-plan, retained-output, per-job, held
and additional claims, plus checked-private and structurally tracked-private high-water estimates.
Held bytes include unused planner credit until the stage ends; job claims exclude discarded planner
buffers. Tracked values exclude allocator/GC overhead and transient codec allocations. These are
not heap/RSS measurements. The total pool, merge allowance and part targets are independent of
this accounting experiment and remain configured as before.

`storage.series.verification_cache.requests` records shared-series ID membership cache hits and
misses. A hit confirms that the full series ID is present in an immutable descriptor root in the
flush snapshot. The `confirmed_head` result counts IDs verified using the frozen head's catalog
lineage. `storage.series.descriptor_plan_retries` counts plans invalidated by a newer descriptor
snapshot. Postings spill bytes use the `descriptor_delta` phase for initial files and
`descriptor_spill_reduce` for intermediate files.

The assigned-ID metric WAL publishes `storage.wal.assigned.bytes{component}` after a
successful local append. Registration bytes include the canonical `series_identity`,
assigned ID `binding` and `registration_framing`. Sample frames contribute `series_ref`,
`timestamp`, `value`, optional `weight` and `sample_framing`, which includes the run count.
`storage.wal.assigned.registrations`, `.samples` and `.series_runs` count written records,
points and runs. A run counts its series once within the append. These counters cover the
local WAL frames after same-segment omission. The replication envelope, WALs for other
formats or signals, and failed or torn appends use separate accounting.

`storage.ingest.prepared.attempts{outcome=done|pressure|snapshot|work_limit|error}` counts
parallel preparation attempts. `storage.ingest.prepared.batches{path,reason}` counts completed
prepared calls, including failures; `.samples{path,reason}` counts only their accepted points.
The path is `parallel` or `ordered`; reasons distinguish initial success, transient misses,
work-limit/policy fallback and errors. `retry_pressure`/`retry_snapshot` identify successful
second attempts; `exhausted_pressure`/`exhausted_snapshot` identify ordered fallback after the
single retry. These cover the prepared-batch API, not every ingestion
entry point. They do not alter the existing admission totals. The ingestion contention benchmark
reports these paths and misses per operation alongside samples, flushes and output parts.
