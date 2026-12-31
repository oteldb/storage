# `engine/` — the metrics vertical

One `Engine` per tenant (or metric shard) ties index, parts and WAL into an ingest+query path. Its
twin for logs/traces/profiles is [`../recordengine/ARCH.md`](../recordengine/ARCH.md), which shares
the locking discipline below.

Embedders can use `storage.WithMetricIngestionDefaults` to select metric chunks for durable
backends and overlapping flushes for eligible standalone disk-index engines. Eligible engines
default to two generations and rotate the active head at half its resident budget. Packed WAL needs
a shared-series catalog, two generations, and a local WAL. Catalog layout selection preserves
legacy per-part metadata during reopen.

Cumulative counter ingestion can supply a start timestamp. When it proves a restart by falling
strictly between the series watermark and the next sample, admission writes a zero and the sample
together. Both rows use normal durability, compaction, retention and query paths. Admission counts
only the supplied point in its result, while head memory accounts for both. Raw reads see the zero.

## Locking discipline (shared with `recordengine`)

`internal/engineguard` separates catalog ownership, writer ordering and reader-visible state.
The order is catalog → writer → state. Append, replica apply and WAL operations join writer
ordering; catalog/reload/repair operations take all three. Queries take the state read lock;
lazy postings sorting takes only state exclusion. None of these locks is reentrant.

Replica binding misses probe the immutable series snapshot outside the writer gate. They retry
after a snapshot or term change. Apply checks the live and staged bindings under the gate before
publishing any samples.

`ReadRevision` pairs engine identity with the guard's monotone publication version. Append, replay,
reset, reload, repair, flush and merge advance it through exclusive writer unlock or batch
publication; derived postings sorts
do not. Tokens are process-local, never reset or reused, and become noncacheable on saturation.

### Independent known-series preparation

`Config.SeriesContexts` optionally shares bounded immutable resource/scope payloads across engine
registries. Reset and disk-head compaction preserve the configured pool. It owns no membership,
watermark or acceptance state; cache hits cannot revive removed series. The embedder budgets its
retained memory separately from engine-local identity state. Nil retains existing local ownership.

`Config.SeriesTemplates` optionally shares fixed point attributes through a separately budgeted
pool. Reset, resident-head rotation and identity pruning preserve both configured pools. Template
references remain local; WAL and part identities keep their canonical bytes. The storage facade
does not enable this experimental policy by default.

Anonymous standalone WAL engines prepare 1–4,096-point batches independently when soft-overflow
routing is inactive. Canonical 128-bit IDs have bounded striped ownership; conflicting requests
wait on ownership changes without joining the exclusive writer gate. A lifecycle read lease pins
head/part generations while unrelated requests register and publish under the short state barrier.
Captured series views are immutable across additions. Cluster-owned and overflow writes retain the
ordered path; this does not add distributed lane routing or new WAL/catalog formats.

Disk-series lookup captures cache/Bloom state and pinned parts under state ownership, then resolves
historical watermarks into private maps off state. Publication temporarily supplies the batch's
historical membership to registration, including when the advisory cache is disabled, so a known
disk identity does not consume cardinality twice. Snapshot and catalog replacement drain shared
writer leases before invalidating this state.
Transient resident pressure and invalidated lookup snapshots receive one fresh parallel attempt
before ordered fallback. Each miss releases series/lifecycle ownership and drops captured state;
pressure waits run outside ownership. Retries precede materialization and WAL submission. Work
exceeding the private preparation bound stays ordered immediately; retry exhaustion uses the same
ordered progress path. Preparation-pool and pending admission bounds are unchanged.

Prepared appends without cardinality or in-flight byte limits stage rows from their pinned
series snapshots in private scratch. Admission rechecks head pressure and descriptor lineage
before reserving the accepted bytes and series. An explicit capacity limit keeps the per-row
decision under admission so every rejection accounts for published and outstanding reservations.
Identity materialization, numeric copying and WAL framing use request-owned scratch. Queries see
only the old slice headers until the journal succeeds. WAL ownership spans grouped
atomic header/metadata publication. Failed writes return their reservations and publish no staged
identities or rows. Scoped limits preserve pointwise partial rejections, including pending writes.
Prepared scratch and 32-MiB private-work estimates use the process-wide eight-slot pool; oversized
work falls back with memoized lazy identities. Pool exhaustion waits without taking writer ownership.
The estimate charges materialized identities and canonical WAL bytes, including payload/frame
buffer growth. WAL framing does not construct the part encoder's symbol dictionaries; charging
that workspace here would send ordinary full node-exporter batches back to exclusive ingestion.

`Config.AsyncPressureFlush` / `Options.MetricAsyncPressureFlush` opt in to standalone
disk-head pipelining. When WAL logging is disabled, pressure generations still advance the
catalog epoch in order, including while earlier generations are building. Rotation starts at half the resident target; the other half permits active
progress while one frozen generation builds. Active/frozen state and pending sample bytes trigger
backpressure at the original full target, with bounded overshoot from already admitted atomic batches and
separately bounded preparation scratch. The target is not multiplied per worker. One worker and one
frozen slot preserve publication/checkpoint order. A queued job rechecks pressure after acquiring
the flush slot, avoiding empty/tiny work after a manual flush wins. Close drains the owned job;
CloseWAL cancels/drains it without checkpointing failed work. This mode changes part granularity
and needs workload qualification; it is off by default and rejects cluster/read-only/ephemeral use.

Full-target writers subscribe to memory progress, recheck aggregate pressure and retry admission
after a wake. Input retirement and failed pending reservations notify waiters; retained allocations
remain charged. Job completion still owns shutdown joining, while unrelated retired-part deletion
does not extend a writer's memory wait after frozen inputs are released. WAL checkpoint ordering
is unchanged.

`Options.MetricPressureGenerations=2` / `Config.PressureGenerations=2` opt in to two frozen
owners under the same aggregate resident target. At half the target, admission waits for the
initial detach/seal event, not its build, so scheduling delay cannot consume the next owner's
allowance. Already-admitted batch overshoot retains its existing bound. With one
unfinished frozen owner, aggregate usage reaching seven eighths can rotate an active owner of at
least one quarter, leaving room for pending/metadata overhead without tiny generations. The default
remains one. Each owner retains its arena, identity index, WAL epoch and sealed sequence; builders use a
private dense ordering workspace. Finished outputs remain charged while waiting behind an earlier
generation. Queries copy both frozen windows under the state lock; labels/counts inspect both.

Generation outputs publish in WAL order. Failed builds retain immutable input and retry in place;
completed later outputs are reused. Ambiguous catalog candidates remain locally readable while WAL
is retained. Only confirmed prefix publication permits checkpointing its sealed sequence. Identity
watermarks transfer in bounded state windows, and retired arenas return to their bounded pools after
state exclusion ends. Close joins workers before closing WAL or private output readers.

Part names use a generation-local ULID sequence with a reserved logical millisecond, preserving
creation order across independently scheduled builders and retries without changing the part format.
Each sequence keeps the full random entropy; exhaustion fails instead of reusing names. Reservations
can advance the logical clock beyond wall time, conservatively delaying orphan eligibility.
Each frozen generation also reserves an earlier merge namespace. A merge leases that predecessor
or reserves its own namespace with the source snapshot, before future freezes. Its fresh attempt
floor follows earlier outputs from a reused namespace; all outputs precede its timestamp ceiling.
The lease retains only names and bounds, so generation retirement releases its head normally.
Overlapping pending raw rows still block rollup publication: representatives combine values rather
than using prefix precedence, so their closure cannot be replaced by an older output namespace.
In this opt-in mode, merge admission and catalog guards defer outputs that would override newer
excluded or frozen data. Disjoint timestamp windows or validated canonical-ID ranges still overlap.
Manual merges report an overlap error; background merges record deferral. Completed outputs are
revalidated after off-lock work and catalog rebases, with rejected readers retired. Live/candidate
part ordering matches the prefix order reconstructed at reopen. Conservative bounds can postpone
compaction, so workload qualification must check sustained merge debt as well as ingestion rate.

An ordering-vetoed size-tier seed triggers a bounded search of newest-ended chronological tails
within compatible ladder buckets. Memory and watermark repricing retain the newest anchor while
removing older inputs. Disk caps, rollup closure and pending-generation/catalog guards still apply;
a genuinely blocked generation reports deferral rather than hiding it as an empty selection.

Disk-series flush detach transfers symbols, registry, postings and watermark slots to one frozen
identity owner and installs an empty active owner. New registrations use only the active registry;
queries resolve both owners and deduplicate canonical IDs. Registry pointer changes invalidate
in-flight lookup snapshots. Frozen descriptors supply flush encoding without active-index growth.
Combined resident pressure charges both identity owners plus active/frozen samples and pending
preparations. A clustered facade can provide a changing share of its node budget. Historical
caches retain their independent budget. Before catalog publication, accepted frozen watermarks populate the historical cache in
256-series state-lock windows, allowing unrelated writers between batches. Delayed historical reads
cannot replace a newer active/frozen watermark. No per-sample cache write or active-registry rebuild
is required; disabled caches skip this pass.

Installing candidate parts retires the frozen registry and preserves the active registry's
references. Failure before candidate installation merges active identities/watermarks into the
frozen owner and reattaches samples, preserving original WAL ownership. This exceptional rollback may rebuild
index entries under writer ownership; successful publication does not. Catalog adoption counts
both owners and hydrates their watermarks under state exclusion. Non-disk mode retains its shared
historical registry. No WAL or part format changes are required.

Prepared commits combine ready independent batches in a bounded caller-owned queue, without a timer
or background worker. Page-cache and per-write-sync policies share the same single-owner WAL then
atomic-publication sequence. Combined frames use at most eight reusable 4 MiB buffers globally.
WAL failure publishes none of the grouped batches; sync policy and mandatory torn-write repair
synchronization are unchanged.

Metrics `HasWants` first tries catalog ownership to read all three obligation sets; ingestion
never mutates them. A busy catalog falls back to the state read lock, preserving reader progress
during catalog I/O. Windowed repair checks, read gaps, fences, and acknowledged holes are unchanged.

| operation | ordering |
|---|---|
| append | bounded private grouping before writer ownership; metrics staged admission, encoding and WAL I/O admit readers; apply after success |
| flush detach | seal WAL and detach under one writer barrier; frozen buffers remain readable |
| identity capture | dense detached maps scan immutable arenas off-lock; sparse/ordered callers resolve at most 256 references per read-lock section |
| part build | immutable inputs off state; one flush slot and one merge slot when budgeted |
| catalog commit | candidate parts/epoch stay private; CAS and conflict reads admit writers/readers |
| publication | install parts and remove frozen buffers together under state exclusion |
| checkpoint | only the captured sealed prefix, after confirmed catalog commit; readers proceed |
| reclamation | retired parts wait for query and builder references, then are deleted |

Metric merge cursors retain each contributing source's ordinal and series position. Row ranges
come directly from the captured index entries; encoding does not binary-search each part again.
The 256-series identity batch retains the corresponding range matrix, charged to output scratch,
so identity lookahead cannot move the range used for decoding. Sources are consumed oldest first.

Independent raw metric chunks can concatenate encoded payloads in canonical-series/time order.
Timestamp preflight checks alignment, strict ordering and non-overlap before writing a series.
The value codec is walked without sample arrays to retain corruption checks and fold aggregates in
their original timestamp order; the destination reapplies its outer compression profile.

Partial retention/day cuts, overlapping timestamps, incompatible chunk caps/codecs, sampling and
rollups use the decoded merge. Whole excluded chunks still validate their value payloads. Copied
rows advance the same numeric cursors before later decoded series resume. Encoded reads retain a
separate bounded frame workspace, included in merge input admission.

Each indexed merge source reuses independent resource, scope and point attribute headers. The next
identity releases borrowed references after the previous output registry has consumed them. Arrays
larger than 16 KiB are dropped; the 48 KiB per-source retained limit is charged to merge input
admission. Nested values retain the ordinary decoder's allocation behavior.

Merge sources and rollup probes own `OpenColumnScan` handles for their scoped walks. Completion
and failure close every opened source before its part can retire; file windows return to their
bounded pool after writer finalization. Source admission includes the handle's retained-state hint.

Each compaction/probe reuses its run descriptors and gathered timestamp/value columns across series.
Gathered columns remain separate from immutable source windows; output writers consume them before
the next series overwrites them. Scratch admission includes old and replacement arrays during growth.

Reset, repair and pruning take the build barrier exclusively. Pruning also excludes public
reloads through an identity lifecycle gate; a newly adopted part cannot revive an identity
between prune planning and installation. Full recovery/reload retains writer ordering while
it discovers a WAL epoch. Conflict rebase preserves this writer's epoch and admits ingestion.
A reload during a flush never moves the active WAL back into the sealed generation. A retry
commits the highest WAL epoch captured at detach, rather than counting successful flushes: a
failed build may have reattached records alongside writes from the newer sealed generation.
Owner orphan sweeps are skipped while a local build is active.

Canceled maintenance stops before starting another stage. Flush checks cancellation before and
after queued ownership, retaining an empty-head no-op; a canceled queued flush leaves new head
data untouched. Metric head encoding checks cancellation at part finalization rather than per
series or chunk. Existing encoding/rollback phases can still outlive cancellation, so Close is
not a hard deadline on CPU work already in flight.

A read plan sees each stored record in head, frozen buffers, or parts exactly once. Published
part data is immutable. A merge pins committed sources, revalidates their handles at commit,
and preserves all unselected parts, including a concurrent flush's additions.

A flush failing during seal/build/read-back reattaches its frozen buffers, preserving age and
memory accounting. Completed outputs whose catalog commit remains unconfirmed stay locally
queryable and keep their WAL; later commits carry those same outputs instead of rewriting rows.
A merge failure leaves its inputs visible and retains any output the backend may have committed.

A lost CAS response is reconciled by reading the exact candidate bytes with a bounded context
that survives caller cancellation. A confirmed success installs state despite cancellation.
An unconfirmed result is an error, never proof of rollback: outputs and WAL remain protected.
Foreign identities are loaded before their part handles become readable. Recovery identity and
legacy-object operations may still hold state across I/O; the progress guarantee covers WAL,
live catalog CAS/rebase and immutable part building, not every recovery operation.

### Identity capture under write pressure

A frozen map covering at least one quarter of the captured registry scans the immutable view
and tests membership in that existing map. It takes one read lock per pass, allocates no ID set,
and scans at most four times the selected cardinality. Smaller selections retain bounded lookup;
ordered column callers use the original ordered capture. Registry replacement stays excluded by
the maintenance barrier. Budget estimation still precedes allocating output references.

`BenchmarkIdentityCaptureContended` uses four 4,096-point appenders with a disk-backed WAL.
Six paired repetitions at GOMAXPROCS=8 on Ryzen 9950X3D2, with a warmed 1,048,576-series head,
measure two dense passes at 319 ms versus 5.834 s for 256-ID reacquisition (-94.53%, p=0.002).
Writer throughput is statistically unchanged; observed writer p99 rises from 12.00 to 12.64 ms.
The fixture excludes cold identity logging and preallocates active sample capacity; these are
capture scheduling measurements, not a production throughput or memory-capacity prediction.
At quarter density (262,144 selected IDs in that registry), six paired repetitions measure
1.448 s versus 125 ms (-91.37%, p=0.002), writer p99 11.81 versus 6.48 ms, and no significant
writer-throughput change. This shape motivates the quarter-density threshold: a 4M-series
frozen head in a fully registered 14.5M-series tenant should use the off-lock path.

### Build memory and scheduling

The facade's shared build pool uses `MergeMemoryBytes` (default: one eighth of the process
limit). A separate merge limiter allows at most three quarters of that allowance, leaving a
flush reserve. Every merge holds both reservations; flushes acquire the shared build pool.
Queued work prevents newer merges from consuming its allowance. An oversized flush owns the
whole build pool and runs alone; nil `FlushAdmission` retains serialized per-engine builds.

Streamed metric flushes can plan up to 64 ordered run jobs against one frozen view. If the embedder
also supplies `TryFlushAdmission` from that pool, at most two builders own independent writers,
codec/index scratch and result lists. The facade supplies this callback automatically. Shared plan
storage is charged once. At build time, each job is priced without discarded planner buffers;
worker scratch/reference retention and completed-output state remain charged. The existing planner
grant supplies aggregate credit, and a nonblocking request covers only any shortfall. Its unused
credit stays reserved through the stage. The largest job runs on the larger worker allowance;
the second worker consumes only remaining jobs that fit its bound. Otherwise jobs run sequentially
at the same part target. Jobs cannot queue for more bytes held by their siblings.
Oversized plans or changed working-set estimates retry through the sequential planner.

Two-job plans can rebalance their contiguous canonical ranges without adding jobs or output parts.
A compact scheduling score uses row, encoding, materialization, identity-workspace and sorting costs
already collected during planning; the score fits unused entry padding. Only materially skewed
plans reprice the two candidate identity dictionaries with the original planner accumulator,
retaining its conservative capacity charge across resets. Each candidate stays below the original
largest private claim, the workspace target and existing reservation. Row-part limits, oversized
indivisible work and unknown scores retain the original plan. Publication rejects unexpected extra
outputs and retries through the original bounded serial path. Other job counts keep their existing
scheduler; the two-worker ceiling and shared/frozen ownership are unchanged.

Any job failure cancels siblings and joins all builders before closing candidate readers or
releasing grants. Outputs are collected in planned order; the whole stage keeps one catalog
publication and WAL checkpoint. Separate-series and nonstreaming modes retain the sequential path.
Private working-set checks and output-retention checks fail back to that path if the structural
model is exceeded; they are estimated capacity checks, not allocator/RSS accounting. The encoded
part target and numerical output-sealing threshold are independent of worker-private claims.

Metric flushes reserve additional workspace against `FlushMemoryBytes` (64 MiB when unset):
bounded identity runs, codec buffers, sidecars, serialized identities and selected symbol workspace.
The selected-symbol estimator charges shared payloads once and includes its retained maps. A huge
unordered series still needs its existing complete sorting scratch; a single oversized identity
or unordered series takes a larger reservation and can run exclusively. Whole-object backends
also seal output parts on a workspace-derived row limit because encoded columns remain resident.
These estimates are not a hard RSS or allocator bound. Record flushes retain their own estimate.

Metric merge writers also price finishing before sealing an output part: the selected identity
references at their retained capacity, shared symbol/context encoding workspace, the largest
reusable attribute materialization, identity body/destination growth, encoded sidecars, reopening
and the block writer's finish buffers. Identity references are resolved in 256-entry lock sections
and reused when writing the identity object; there is no tenant-wide reference cache. Flushes keep
their separate estimator. One merge shares its frame/object compressors across output writers and
charges their encoder workspace once, independently of each writer's growing state.
The existing build barrier prevents registry replacement while the references are held.
Output writers retain references and scalar estimates, not registry views: finishing captures one
fresh view, so several day writers cannot each pin a different generation of growing arenas.

Part writers with a known `backend.WriterMemory` bound stream identity records and symbols into
an incremental writer. Its captured workspace is charged at merge finishing. Head flushes prepare
the named writer before run sizing and include the larger identity/sidecar finishing workspace
inside the run target. Candidate symbols enter the estimator only after the sealing decision;
finishing charges the selected entry count without a prospective extra entry. Normal runs can
finish within the protected flush share while a merge owns the rest. Oversized identities retain
their larger admission. Unpriced or buffered writers retain the whole-object encoder.
The identity body/output allowance remains conservative for both paths. The existing v1 TOC
supports the streamed series-first and legacy symbols-first section order.

Frozen metric sample bytes remain in `HeadBytes` and `MaxInFlightBytes` until publication. They are
existing input, not additional build workspace; the build pool does not reserve those same bytes
again. Completed output handles grow with the number of output parts until atomic publication.
Two consecutive, unbuilt frozen generations can share one serial build on a streaming backend
with separate descriptors. The newer head must have later timestamps and only reuse series in
the older head. Per-series buffers stream in order under one workspace grant. A single fenced
catalog publication retires both heads and checkpoints through the newer seal.

The periodic/catch-up worker and a separate pressure-flush worker have bounded fan-out. A paused
merge does not stop pressure wakes. Completed pressure passes wake merge catch-up. Close cancels
queued maintenance admission, drains both workers, then performs the final engine flush. There is
one frozen generation per engine by default; the explicit two-generation mode bounds its extra
frozen owner within the same resident target.

Single-node background metrics maintenance uses `Engine.FlushPeriodic`: atomic try-locks skip a
flush already owned by the pressure worker, so compaction can proceed over immutable parts.
An old enough below-threshold head still flushes on the regular ticker. Explicit `Flush`,
`Admin.MaintainNow`, final close and clustered maintenance retain their blocking flush ordering.
Skipped background work does not detach a head, change a WAL epoch or checkpoint data.
Identity pruning made necessary by removed rows still joins the existing build barrier.

## Head

The index (`symbols`+`series`+`postings`) plus per-series `(ts, value)` buffers.

Admission resolves a canonical SeriesID once to a registry reference, then reads buffer and
out-of-order watermark state through a stable uint32 head slot. Buffer pointer pages belong to
one flush generation and drop at detach; watermark pages persist and track presence separately
from timestamp zero. The canonical-ID buffer map remains the source for enumeration and frozen
flush/query snapshots. Failed-flush reattachment rebuilds the active pointer pages.

Small sample columns and buffer headers share pages owned by one head generation. A frozen
flush retains its pages until publication removes the frozen map under state exclusion; query
plans already own window copies. Failed flushes return both active and frozen ownership to the
head. Rollback copies active-only buffers out of their pages, clears discarded overlapping headers,
and severs page ownership links. Surviving frozen buffers keep their addresses; GC reclaims the
unused pages instead of retaining a sparsely occupied page for each failed generation.
Parallel preparers own private pages until successful WAL publication transfers them to
that generation. Larger tails grow independently, allowing superseded large arrays to be collected;
their initial small columns remain in their generation page until publication. This trades a small
amount of retained tail capacity for far fewer allocator and GC objects.
A process-wide bounded recycler retains at most 512 numeric pages and 128 cleared header pages
(about 11.4 MiB); excess pages are released rather than retaining per-series capacity indefinitely.

Exact replica trim captures bounded batches of sample proofs under the writer gate and decodes
immutable parts with the gate released. Catalog ownership keeps those parts pinned. Publication
rechecks the ownership term and skips buffers changed by concurrent writes. Disk replica refresh
reuses the historical cache after verifying the same catalog and readable part handles. Exact
trim keeps the membership union because each removed series already has durable coverage.
Private assigned replicas can own the initial numeric buffers of a batch in one slab. A lossless
pressure flush records the exact accepted sequence range and batch digests beside its output.
Replica retirement requires the adopted catalog and all bound output parts locally. A whole slab
can be freed while a newer batch stays buffered. Missing or potentially conflicting coverage
uses exact verification.
An exhaustive pass stamps its surviving samples against the catalog and exact local part handles.
An unchanged refresh can skip sample proof and still run identity cleanup. Writes, incomplete
proofs, and replaced part handles require a new pass.
When the time-overlapping SIDX entries are fewer than the active head series, a bounded
part-led scan chooses candidate series. The existing all-parts comparison still proves sample
coverage. A write during candidate discovery invalidates the head's time bound and restores
head-led selection.
Ordinary refreshes of separate-series replicas adjust the distinct count from added and removed part IDs.
Existing part indexes are probed for overlap only when a changed ID cannot be accounted for by the head.
Resident watermarks advance from new parts, and an unchanged catalog reuses the existing state.
History cache entries are reset when parts change. Missing old metadata, identity-only cleanup, or a stale
membership Bloom falls back to recounting the new readable catalog. Explicit read-only loads use a full recount.
Disk replica refresh releases an empty sample arena immediately. Once cumulative trimmed bytes
reach half the remaining head bytes, survivors move into a fresh arena and buffer map before old
pages return to the recycler. This also runs after partial proof errors, so one retained OOO row
cannot pin every past generation. Writer/state ownership protects the swap; read plans own copies.

Followers retain covered identities across partial trims, hiding the retired ordinals from head
postings and reusing a descriptor if its series resumes. Cleanup runs when the head drains, half
the registry is retired, estimated dead metadata reaches the smaller of 32 MiB and one-sixteenth
of the resident head target, or the head hits pressure. Promotion and loss or replacement of
readable parts discard retired entries before recounting membership. Admission includes retained metadata.

A private follower with an automatic head share of at least 1 GiB can keep its registry after the
sample head drains. Retention stops at 1 GiB of owned identity metadata or at head pressure,
whichever comes first. The retained metadata uses the existing head share. A smaller share
uses the ordinary cleanup policy.

Pruning builds the surviving registry-to-slot mapping off-lock. Tail registrations and revived
series retain their slots at installation; only dead slots are cleared and recycled. Updates
made while rebuilding therefore keep their watermarks, and a reused slot inherits no old bound.
`IdentityBytes` includes persistent slot references, watermark pages and reusable slot IDs.

Exact matcher specs and finite string hints seek symbol IDs and postings directly for string
labels. The head intersects eligible exact postings with the shortest list first, then seeks
residual string predicates against the intersection. Admission charges the candidate bound and
the temporary posting unions separately. A residual that accepts a missing label also checks
the label's presence postings at each candidate.

The head keeps the full estimate for queries without an exact anchor or with mixed label types.
Necessary hints still run the original predicate. Identity rebuilds replace the tracked set of
mixed label names.

Metric flushes emit identities in canonical SeriesID order across the whole frozen generation,
then split that stream by the existing encoding/workspace limits. Parts from one generation have
non-overlapping ID ranges, except where one oversized series spans several parts. First/last IDs
from the validated sidecar prune out-of-range probes without a leaf read; planning also slices its
sorted selected IDs to each part's range before looking up individual rows. Older, overlapping
parts remain readable.

Dense flushes cache sorted runs of uint32 registry references: four bytes per known identity,
reported in `IdentityBytes`. Registration remains append-only. Newly registered references are
sorted in batches of at most 65,536 and size-tiered merges keep the run count logarithmic; a small
heap merges the runs during flush. Snapshot capture holds the state lock briefly; sorting, merging
and encoding admit writers. The serialized flush owns this cache, and the exclusive build barrier
protects reset/prune, which discard it when registry references change. Sparse flushes sort only
their selected references and charge that temporary array to their encoding workspace. Temporary
cache-merge arrays reserve build memory before allocation; sample columns remain bounded by the
existing streaming builder.

The sorted-run/heap merge and part-bound seeking follow
[VictoriaMetrics mergeset](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/cd2026e4308c253f3ba7fce4b9fa225d779d8f6e/lib/mergeset/merge.go)
and [VictoriaLogs stream merging](https://github.com/VictoriaMetrics/VictoriaLogs/blob/a408207c2242326e270eb6965d662498b0762321/lib/logstorage/block_stream_merger.go).

**`OOOWindow` is per-series** (`head.seriesNewest`): a sample more than `OOOWindow` behind *that
series'* newest admitted sample is rejected, so a fast or clock-skewed series cannot shed the slower
ones sharing the head, and a first sample is never late. Watermarks outlive a flush.

**The series index outlives a flush** — only sample buffers drain, so flushed series stay queryable
and re-appends do not re-index.

With `Config.DiskSeries`, immutable parts own historical identities and postings. Flush publication
rebuilds resident metadata around active samples. A bounded scalable bloom filter rejects definitely
new IDs. A separate byte-budgeted cache retains only full 128-bit IDs and newest timestamps across
flushes: pointer-free, 16-way buckets grow in 256 hash shards and evict within a full bucket.
`SeriesCacheBytes` defaults to 512 MiB per engine, allocated as the working set grows; negative disables
it. The limit covers retained arrays and their headers; shard growth also temporarily owns its old
array until collection. Warm probes allocate nothing and retain no attributes or head references.
Immutable indexed parts build a four-hash ID Bloom filter during the existing verified
series-index/SIDX ID scan. Fresh outputs seed it from the ordered writer IDs after checking the
output descriptor IDs; this does not mark a future on-disk validation as complete. Only a successful
complete scan or output check publishes it; absent or unfinished
filters always fall back to lookup, and legacy parts keep their on-demand path. Filters target
at least ten bits per ID up to 1 MiB per part; larger parts can become less selective without
introducing false negatives. They retire with their part handle. Negative probes skip metadata
page reads and decompression before reader setup. `IdentityBytes` includes these filters,
including retired pinned parts, while resident-head flush pressure excludes them.
Historical cache misses probe parts before admission; a complete successful scan can cache positive
membership, while unaccepted writes never advance watermarks. Load, adoption, repair, pruning and
reset invalidate this advisory cache. Recounts hydrate active watermarks from the resulting catalog,
including higher timestamps introduced by another writer. Distinct-series counts come from a
streaming union after load, repair and retention, rather than sums of overlapping parts.
Head-to-part metadata copies and both streaming identity outputs consume immutable compact views.
They reuse established IDs and typed point-value bytes without materializing point attributes;
the output registry and its symbol table own their copies. Merge input descriptor decoding remains
validated before the materialized compatibility `Builder.Add` boundary.

`ResidentHeadBytes` defaults to 128 MiB and applies synchronous flush backpressure before the next
write. It counts active/frozen identities and samples, excluding the separately bounded historical
cache and Bloom filter; flushing cannot reclaim those. `IdentityBytes` still reports all identity
memory. One atomic caller batch may exceed the target. This mode disables the optional recent tier.
An oversized old WAL fails recovery without advancing epochs or changing journal bytes; increase
this budget to recover it. All local admission and head publication wait while historical state is
incomplete. Accepted WAL and primary replica payloads still restore into the head, preserving
journals and checkpoints until repair. A successful recount restores historical watermarks for
these active identities before lifting admission's fence.
A replica without a cluster claim refreshes published primary parts under pressure; if its head
stays full, `ErrReplicaHeadFull` asks replication to retry without publishing or checkpointing.
Disk-mode refresh trims only samples whose timestamp, value bits and scale-factor bits match
unambiguous persisted rows. Conflicting same-timestamp updates, rolled/unsupported layouts,
series above 65,536 active samples and scans above 16 MiB retain their head data. Scoped immutable
part pins and bounded block decoders protect this proof; legacy trimming is unchanged.
`Stats.SeriesComplete=false` marks the preserved count as unavailable until recount succeeds.

**`AppendBatch`** takes a precomputed `SeriesID`, columns, and a `materialize` callback used only on
first sight. `appendByID` does one map probe: a present buffer means the series is
known, so no `signal.Series` is built or hashed. WAL frames group by series, one write a batch.

Contended durable batches of 1,024–4,096 points without active overflow routing group IDs and reserve
private numeric staging before writer ownership. Uncontended writes keep engine-owned scratch.
Admission visits the original input order through
precomputed group positions, preserving OOO, byte/cardinality limits and lazy callback order.
Numeric columns use bounded contiguous scratch instead of growing a slice for each series.
Eight preparation slots are shared across engines; saturation, overflow, small/oversized batches
and ephemeral writes use the engine-owned staging path. There is no preparation wait queue.
Scratch returns after writer release; borrowed identities, buffers and decoded attribute values
are cleared, including accumulator tails after smaller batches. Cached frames above 4 MiB are
discarded. WAL encoding materializes identities into one reused attribute vector per batch,
shared across sequential series records; vectors above 4,096 entries are discarded at reset.
This keeps post-flush relogging independent of the batch's distinct-series count. Encoded frames
own their bytes, while newly registered identities retain their separate input until publication.
Input remains borrowed until synchronous return. Preparation neither snapshots nor mutates the
head; admission, WAL encoding/I/O and head publication still share writer ordering. Staged
admission reads head state while retaining writer ownership, so readers proceed; query-only
sorting changes postings without touching the admission maps. No-WAL appends remain exclusive.
The prepared admission loop mirrors the serial path and is pinned by differential fuzzing;
keeping separate loops avoids per-point preparation dispatch in uncontended writes.

`Stats.HeadSamples` derives from active sample-byte accounting, so polling never enumerates
millions of buffered series while holding the read lock. Frozen samples retain separate accounting.

**A logged write decides, logs, then applies.** With a WAL, `Append` and `AppendBatch` —
and `ApplyPrimary` always — stage every sample in `walBatch` — admitted exactly as `appendByID` would admit it had
the samples before it been applied — log the staged batch as a single WAL write, and only then apply
it. Applying first left a failed log write's samples in the head, and worse for a series seen for the
first time: its buffer already existed, so the retry skipped the identity record and logged samples
that replay drops, losing an acknowledged write at the next crash. One write per batch is what makes
the log side all-or-nothing: a failed write lands nothing a retry would log again (a part-way failure
is healed by the WAL itself, `../wal/ARCH.md`). An engine with no WAL keeps the one-pass `appendByID`,
which nothing can interrupt; `FuzzStagedAdmissionMatchesDirect` pins the two to the same outcome and
the same head. The head's age starts at the first staged sample, not when the log write returns, so a
slow disk does not delay an age-triggered flush.

The staged batch captures each existing sample buffer and original watermark once. Writer
ownership pins both through WAL I/O; repeated points reuse that admission state and publication
appends through the captured buffer, avoiding repeated canonical-ID map lookups. Reset drops
borrowed identities and buffer references while preserving owned numeric scratch capacity.
No head buffer or watermark changes until the complete WAL write succeeds.

Metrics WAL encoding uses an immutable registry view and local references captured under
state exclusion. New identities borrow caller payloads until the synchronous append returns;
known identities materialize from that view, never from a mutable registry map off-lock.
Reader exclusion covers admission/publication; the writer gate still orders the complete
encode/write/apply operation against append, replica, seal, checkpoint and Close. The
record engine still encodes under state. This permits readers during metric encoding;
it does not parallelize writers or change WAL batching/durability.

## Flush

Drains the head into one flat part, one row per sample:

```
{tenant}/metrics/{partid}/
  columns    [series:int128, ts:int64, value:float64]   sorted by (series, ts)
  sidx       series index sidecar
  stats      aggregate stats sidecar        (optional, Config.AggregateStats)
  identity   this part's series identities  (format in index/identity)
bucket index (part list + time bounds)      ← written last: the commit point
```

Merge writes the same shape, committing the new part set before deleting sources.

The sealed head is an immutable run source for the shared streaming part encoder. It collects
bounded local identity references, sorts only that run and feeds ordered sample slices directly
into the encoder in block-sized chunks. Each output part is internally sorted; separate parts
need no shared global series order. No complete head-wide ID array, identity-reference map or flat
sample columns are built. Captured identities go directly to the current part's identity writer,
avoiding a second registry lookup while ingestion continues.

Consecutive chunks of a series share one series-index run, watermark and aggregate entry. The
stream writer drops the weight column when every weight is one; sampled parts retain their
weights and omit the unweighted aggregate sidecar. Unordered buffers keep the existing sorting
and duplicate-row order, with scratch charged before sorting. Detached buffers stay immutable,
so readers and failed-flush rollback retain their source data. A missing identity aborts instead
of publishing only a generation's resolvable prefix.

Every output stays private until the complete generation is built. One catalog operation swaps
the frozen source for all output parts, and only its confirmed commit permits the captured WAL
prefix to be checkpointed. This preserves the durable part and WAL formats; there is no separate
encoded memory tier or delayed read-after-write visibility.

### Identity is part-scoped

Each part carries its own series' identities, written and deleted with its other objects. Three
properties follow, and they are what a whole-set identity object cannot give:

| property | consequence |
|---|---|
| retention self-cleans | dropping a part drops the identities naming its rows |
| a flush persists only what it wrote | 88 B to add one series to a 20k-series tenant |
| every node derives its own live set | a replica prunes its own parts, no ownership rule |

A whole-set object has to be re-serialized in full on any change, and costs ~218 B/series by repeating
the label bytes, against ~40 B/series interned here. A prefix carrying one (`series.bin`) is read at
open and deleted once every live part carries its own identities, so recovery cannot resurrect
identities whose data is gone. Identity is read on recovery and by a replica adopting a part, never by
a query.

**The WAL carries its own identities.** A flush checkpoints it, discarding the series records written
when identities were first seen, so a record is logged whenever a series starts a **new sample
buffer** — once per actively-appending series per flush window, not only when its identity is new.
Otherwise a sample logged after a checkpoint names a series the log no longer describes, and identity
now lives in parts retention can drop at any time.

**Metered apart.** The resident half — symbol table, series index, postings, OOO watermarks — is
`Stats.IdentityBytes`, not `HeadBytes`: a flush drains samples, not identities, so folding them would
have the size-triggered flush chase a number it cannot lower.

**One wall clock.** `head.since` is stamped when the head takes its first bytes after a flush and
cleared by `head.detach`, giving `Stats.HeadAge` — how long the buffered data has been waiting. It
is wall time and not the timestamps in the buffers: backfill puts arbitrarily old data in a
brand-new head, so data time cannot say how long a flush has been stalled.
Periodic metric flushes skip a new head younger than half a maintenance interval. This avoids
splitting fresh data into tiny parts when pressure just rotated the head. Maintenance still runs
merges, and pressure, explicit flushes and shutdown can drain the head at any age.

### Publish order: the part's objects first, the bucket index last

The bucket index makes a part durably visible, so writing it is the commit point and a readable part
always carries the identities its rows resolve through. Every part object, sidecars included, is
written deferred and the part is made durable by one `backend.SyncPrefix` after its last sidecar
(`backend/ARCH.md`, `DeferredSyncer`), so the index never names a part a power cut could still take. A crash in between leaves an orphan — objects
and identity together — swept by a later open, stranding nothing.

`CheckpointThrough` runs last and is the WAL's commit point, so replay recovers a part that failed
to publish. It discards only through the sequence the flush sealed at detach, leaving the segments
that hold samples appended during the part write (`wal/ARCH.md`, "Epochs"). The index also carries the flush watermark (as `recordengine` does) and replay skips
segments at or below it: a checkpoint only reaches segments this node wrote, and it can miss them —
a node that stops being the shard's compaction owner stops checkpointing while its parts keep
arriving — so the watermark is what keeps recovery exactly-once.

**The watermark is per writer.** It counts *this* node's flushes and indexes *this* node's WAL
segments, while the index holding it is shared by every replica of the shard, so it is stored in a
slot keyed by `Config.WriterID` and each node recovers only its own. A commit that rebases onto a
rival's index carries the rival's slots through untouched and stamps only its own; stamping one
number over another node's is data loss in one direction and duplicate replay in the other
(`wal/ARCH.md`, "Epochs").

### Adopted parts

**Invariant: the index an engine commits and the part set it serves are the same set.** A commit
that loses the conditional write rebases — it carries the winner's entries forward so its retry
does not drop them — and it opens them, identities included, in the same step. Publishing an index
that names a part this engine will not answer for is a query silently missing rows until the next
`LoadParts`.

They are held apart from `parts`, in `foreignParts`, because the two sets differ in *ownership*, not
in readability: an adopted part is not this engine's to merge, remove or delete, and counting it as
its own would let the next commit's diff read the rival's later removal as a part this engine lost —
or resurrect one it had removed. So `parts` is what flush/merge/retention operate on, `foreignParts`
is added to it for reads (`Parts`, fetch, the identity prune's live set), and `LoadParts` collapses
the two: everything the index names is opened as this engine's view of the prefix.

The opens sit on the commit path, which is where the cost is. It is bounded: handles are reused
across the retry loop, and an entry that cannot be opened — a rival merged it away in between — is
left out of the readable set but kept in the index, since only its writer knows whether it is live.


### Block identity is allocated by the commit that publishes the part

A flush output commits `{b}` at level 0, `b` from `bucketindex.Index.NextBlock` under the term the
commit writes as, so every block is scoped to its tenure (`backend/ARCH.md`, "Part identity"). The
planning and allocation (`bucketindex.Plan`, `PlanMerge`, `Allocator`) are shared with
`recordengine`; each engine keeps only the per-attempt bookkeeping over its own parts. A merge that writes
**one** part commits the union of the block sets its inputs covered, at `max(input level) + 1`, and
allocates nothing: the merged part covers exactly the blocks its inputs covered — a set, so a run
that straddles a gap claims no block inside it — and that is what makes `Entry.Supersedes`, and so a
repair that terminates on a successor, decidable from identity alone (`backend/ARCH.md`, "Part
identity is a block *set* plus a level").

A merge that **splits** its output allocates a fresh contiguous run instead, one block per fragment,
and hands every fragment the same `bucketindex.Claim`: the consumed set as `Blocks`, the run as
`Group`. No fragment supersedes an input on its own — it holds a fraction of one — but the group
jointly covers what the inputs did, and a later merge that consumes the whole group folds the claim
back into an ordinary interval, which every merge after that inherits. Nothing is severed. The run is
allocated **as a whole, before any fragment is numbered**, so each fragment can name its siblings;
that is what lets a repair fetch a group member by member.

One limit is deliberate: an output carries **at most one unrealized claim**, the widest. A merge
consuming fragments of two groups without completing either keeps the lineage of one, and the other
falls back to exact-prefix matching — where every split left it before claims existed, so never
worse than the status quo, and rare enough not to justify a list per entry.

Inputs that all predate format v5 carry no interval to inherit; a fresh `{n}` is how such a part
migrates, a merge being the only thing that rewrites it, and that output supersedes nothing. A
**mixed** merge inherits the union of the inputs that do carry an interval and allocates nothing on
top: a want naming a pre-v5 part records that part's unset interval, so no claim the output could
make would contain it, and a fresh block would name blocks the output does not cover.

**Allocation runs once per CAS attempt, inside `nextIndexLocked`, and is applied only after the
commit lands.** `NextBlock` is taken over the state that attempt publishes — the persisted
high-water mark, the entries a rebase adopted from a rival writer included (its blocks are real
claims), this engine's own parts, its holes, and every want outstanding or pending, whose part may
yet be repaired back in. The attempt's own allocations raise the mark it commits, so the mark only
ever rises and the commit that retires the top-numbered parts cannot renumber over them. A number
written onto the part before its CAS succeeds survives the rebase, so the retry would keep a block
the winner just took and never re-allocate; the assignments are therefore held in `pendingBlocks`
and written through in the `err == nil` branch, the same discipline `pendingWants` and
`pendingHoles` follow, and for the same reason.

## Identity prune

`PruneIdentities` drops the identities retention leaves behind, which otherwise accumulate for the
process' lifetime under series churn.

| | |
|---|---|
| live set | the live parts' id sets ∪ head ∪ mid-flush detachment ∪ recent |
| when | after a merge, or a replica's refresh — and only if parts went away |
| ownership | none needed: the live set is what this node can still serve |

Each `sidx` already lists its part's ids, so no new on-disk format. Identities die no other way, so an
engine whose data only grew skips even the live-set walk.

Symbol ids are dense and referenced by the postings, so nothing is removed in place. Survivors are
**rebuilt** off-lock against `series.Index.View()` — the append-only entry log, immutable without
the lock because registration only extends it — then swapped in under the lock.

| step | 200k identities | 1M |
|---|---|---|
| rebuild, off-lock, far too long to hold `e.mu` | ~0.6 s | ~3.4 s |
| swap, under lock, allocation-free | ~5 ms per 200k pruned | ~40 ms |

**Two sets must survive a rebuild that decided without them:** entries registered past the snapshot's
end, and dead-found series that **regained samples** — not re-registered on a new sample, so leaving no
log entry, and dropping them would strand samples the next flush writes into a part with no identity
naming them. A dead series' OOO watermark is deleted by key, so cost tracks what died, not cardinality;
a live one keeps its own, or a late sample would be re-admitted.

The WAL needs no `walExpiries` equivalent: checkpointed every flush and re-logging a series record when
a series starts a buffer, its live records name only series it describes. The prune writes nothing
durable. `recordengine/prune.go` is the same prune over resident `part.ranges`; **known gap there:**
merged symbol sidecars stay unbounded.

## Lifecycle and part identity

The periodic maintenance worker seeds a FIFO queue of selectable merges; the independent
pressure worker flushes over-threshold engines and wakes that queue when idle. Work drains between ticks. One turn runs at most the maintenance fan-out of
single-group merges, or one deferred retry alone. Successful work with candidates left rejoins the tail;
deferrals retry only while the batch made progress, and errors leave the queue until a later wake.
`MergeStep` reports actual completed work from the merge result; a successful no-op is not progress.
Whole-part retention drops count even when compaction then defers. `MergeWith` keeps its error-only
contract over the same step. Candidate planning uses unopened adopted layouts as the merge does,
so an unreadable part's recorded aggregation still prevents an incompatible policy rewrite.
This keeps a busy engine from owning every turn and a busy operator budget from causing a spin.
Shutdown preempts the next catch-up batch. A timed cycle or pressure wake is followed by one bounded
catch-up turn before another ready tick can run. Refreshing candidates preserves the FIFO rotation,
removes completed engines and appends newly eligible ones. Long cycles therefore cannot keep
restarting the queue at its first engine. Pressure flushes run independently. Every attempt rechecks compaction ownership and resolves retention again,
including byte budgets against the current part set. Peers are notified after a merge; peer sync
and EC conversion remain part of the timed cycle. Each merge retains its normal repair pass.
`Admin.MaintainNow` runs one cycle. Per-engine slots enforce one flush and one merge, with
budgeted overlap; reset drains both through the exclusive build barrier and retires live parts
rather than deleting objects a reader still holds.

`BenchmarkMaintenanceDrain` compares equal work over eight daily buckets, two flush parts per bucket,
for metrics and logs on the memory backend; setup and the timer's idle time are excluded. Six
single-CPU samples on Linux/amd64, Ryzen 5950X, Go 1.27.3 (`nodwarf5`) take eight full cycles without
catch-up and one with it. Compute time is 16.76 vs 15.48 ms (-7.63%, p=0.002); catch-up adds 0.01%
allocated bytes and 0.84% allocations. The scheduler also removes seven timer waits, which the
compute benchmark does not charge. Run `go test -run '^$' -bench '^BenchmarkMaintenanceDrain$' -benchmem
-cpu=1 -count=6 -benchtime=300ms .` from the repository root.

**Invariant: a part id is globally unique, and names one part's content forever.** `{partid}`
(`internal/partid`) is a ULID-shaped 128-bit id — 48-bit unix-millisecond timestamp, 80 random bits,
Crockford base32 — minted per part, never derived from what the node holds. A counter would be unique
only under a single-writer-per-prefix discipline that nothing enforces: over a shared object store
(`cluster.Config.PrivateBackend` false) every replica of a shard writes one bucket under one prefix,
so an ownership handoff, a restore from a stale index, or a rejoin after a lease loss would have two
writers minting the same key for different content — a silent overwrite there, and a permanently
diverged part under `cluster/partsync`, which treats the key as the part's identity.

The id's textual form sorts in creation order (the timestamp leads, and the entropy is incremented
rather than redrawn within a millisecond), so part prefixes still order lexicographically the way the
old zero-padded counter did — `cluster/partsync` ranks pre-generation indexes by their highest part
prefix on that basis.

Uniqueness also makes part prefixes append-only for free: a failed attempt burns its id rather than
handing it to the retry, which matters because a rewrite replaces only the objects it produces, so a
part reusing a prefix would inherit leftovers it never wrote.

`LoadParts` sweeps that residue — a failed attempt's objects, or a retired part whose reclaim delete
failed. It lists the prefix and deletes every object under a part directory the bucket index does not
name; a directory is a part's when its name parses as a part id. A replica's `RefreshReplica` skips
it: the owner's in-flight part is not in the index yet.

**An unnamed part is not yet an orphan.** A flush or merge writes the part's objects before the
commit that names them, so over a shared store another writer's in-flight part looks exactly like
residue — and `LoadPartsUnclaimed`, which every clustered node runs at startup before it holds any
claim, would delete it, leaving that writer to commit an index naming a part with no objects. The
sweep therefore deletes a part only once its id is older than `Config.OrphanGrace`
(`partid.ID.Settled`): the id carries its mint time, so no writer-side bookkeeping is needed. A part
dated after this node's clock was minted by a writer running ahead and is never swept. The grace has
to outlast the longest write-to-commit window plus the clock skew between writers. The long window is
a merge: a streaming merge mints its first output id while it is still reading its inputs and commits
after its last output, so it spans up to 16 GiB read and 16 GiB written at the default
`MergeCeilingBytes`. The
one-hour default covers that above ~10 MiB/s of sustained throughput. What it costs is reclamation
latency: a younger orphan survives the load, is counted in `storage.parts.orphans_deferred`, and
goes at the first load after it ages. The guard applies to private backends too. There only this
node writes the prefix, but a sweep that behaved differently by backend kind would be one more mode
to get wrong, and on a single node the cost is only that latency. It does not cover a part
`cluster/partsync` is copying in: the copy keeps the peer's id, which may be old. A sweep that races
such a copy leaves an index naming a part this node cannot open, which is the want path's to repair
from the peer that still holds it rather than a silent loss.

`LoadPartsReadOnly` is that same sweep-nothing load reached deliberately rather than through the
replica path. It exists because the sweep is the one backend mutation an open performs before the
caller has any say, so without it a store could not be opened for reading only — a backup or a
verifier reclaimed objects from the directory it was pointed at. It backs `storage.WithReadOnly`,
which then keeps the guarantee at the facade for the life of the handle.


## A clustered commit is fenced by tenure

Before every CAS attempt, `commitIndexLocked` runs `bucketindex.CheckTenure` (`tenureLocked`) over
the term the operation began with, the term the engine holds now, and the term of the index it
builds on (`generation.Term`, which a load or a rebase raises). A writer with no `Config.Term` is
not fenced. A merge stamps its term when it picks its inputs: one whose tenure ended and restarted
while it ran chose them from a view the intervening tenure may have merged differently. A flush,
a retention drop and a repair commit take the term at commit instead, since what they publish is
this node's own head or a part it fetched, valid under any tenure the node holds. A flush checks
before it writes anything, so a refused one folds its rows back into the head (and its WAL); one
refused only at the commit keeps its part as a carried, uncommitted part, like any failed commit. A
refused merge rolls back and leaves its output to the sweep. `Close` treats the refusal as nothing to
flush: the head stays in the WAL for the next start.

**Nothing of a tenure commits before the tenure is established** (`establishTenureLocked`). Flush,
merge and `MergeWith` (ahead of repair) first make the tenure's own commit: a fresh load of the
index (`loadReplica`: no sweep, lost parts become pending wants), committed back under the new term,
which also publishes those wants and any carried part. Until it lands, `tenureLocked` refuses every
commit of the term, so a flush keeps its rows in the head and the WAL and a merge does nothing; the
next flush or merge tries again — one load and one CAS each, never a loop holding the locks. An
unestablished tenure therefore drains nothing, exactly like a flush that keeps failing: the head and
the WAL hold the rows and grow, and the only bound on that is the optional per-tenant in-flight limit
(mandatory lossless backpressure is #146). A load-time want commit skips an unestablished
tenure and leaves the wants pending.

It is a load and not a rebase because of what a predecessor may have committed after the claim moved
and before this tenure's first write. A rebase carries this engine's own parts forward, so a merge
the predecessor landed in that window would be kept beside the inputs it consumed; a fresh load
makes it this tenure's starting point instead. Once the commit lands, the index version has moved
and a predecessor's held CAS can only fail, rebase and be refused (`backend/ARCH.md`, "A clustered
writer commits only as the shard's current tenure"). That ordering holds per index: over private
backends the successor's commit orders nothing on the predecessor's disk, and identity is the
protection there.

## A failed load changes nothing, and fences every commit

A load is all-or-nothing. `readIndexLocked` reads the index and opens every part it names into
locals, touching nothing on the engine, and `adoptLoadLocked` — which cannot fail — installs the
whole set at once: the CAS token, the parts, `foreign`, holes, wants, epochs, generation, removals,
`indexed`. Adopting any of them early is the failure this orders against: a load that takes the new
index version and then fails on a part leaves the engine with the new token and the old part set,
and its next commit passes the compare-and-swap and drops every entry it never opened.

A load that fails before adopting also **fences** the engine (`loadErr`): `updateIndexLocked`, the
single commit path, refuses with `bucketindex.ErrFenced`, so flush, merge, retention drops, repair,
the owner-load want commit, a rebase and `CompactNow` are all covered by one check. Keeping the old
state is not enough on its own: committing on a view that is known to be stale can still race a
peer's backfill. Flush and merge also check before doing their I/O, and flush checks again under
the lock that publishes its part, so a flush fenced mid-write folds its records back into the head
rather than publishing a part the next reload would not keep. Without a cluster, reads keep serving
the old part set, the best answer with no owner to fail over to; a cluster node disclaims the whole
shard instead (`cluster/ARCH.md`), since what its stale set lacks is unknown.

The fence lifts only when a load succeeds. An owner reloads only after a backfill, so the facade's
maintenance calls `ReloadFenced` every cycle, before the flush; a replica's `RefreshReplica` is
already a load each cycle. `ReloadFenced` loads without the replica's head trim, since an owner's
head holds records no part has. Until then the fence is surfaced as `Stats.IndexFenced`, the failing
load's error as `Stats.IndexLoadErr`, and every attempt in `index.fenced_loads` by reason
(`ADMIN.md`). A part that stays corrupt is the one failure a load may stop failing on
(below): left fenced, one damaged object would stop flush, merge and retention for good.

A reload keeps a flushed part whose commit failed (identity still pending, named by no index):
its records already left the head, so dropping the handle would make them unreadable until a
restart replays the WAL. The next commit publishes it, and the flush watermark does not fall below
the flush that wrote it.


## A part the owner cannot read becomes a want, not a removal

A part `LoadParts` cannot open must not fail the whole engine — that turns one lost part into a node
that will not start. It drops the part from `Entries` and records a
`bucketindex.Want` naming it (`backend/ARCH.md`, "`Entries → Removed | Wanted`"), in **one**
compare-and-swap: the drop and the obligation are the same commit, so no crash can land the drop
without the want and a lost race leaves neither — the retry re-reads and re-derives both from the
same evidence.

**A want can also arrive from outside.** `AdoptWants` takes obligations the engine cannot derive
from its own index — parts a peer holds that this index never named, which it therefore could never
report losing (`cluster/ARCH.md`, partsync). They behave like a discovered want from there on, with
one difference: they survive a load, since nothing in the index implies them and a reload would drop
them before any commit could publish them. They are stated at this engine's generation, not the
discovering peer's, and one naming a part already indexed is dropped.

Two things consume them. Repair fetches the missing part back (or acknowledges the loss as a hole),
and the **read policy** refuses to answer over one: `WantOverlaps` reports whether an outstanding
want covers a query window, which is what the read seam disclaims on — a cluster node's and a
single-node store's alike (`cluster/ARCH.md`).
Pending wants count — a want a load discovered but no commit has published yet still names data that
is already unreadable — while a hole does not, since acknowledging a loss discharges its want and
lets reads resume.

**Only `backend.ErrNotExist` becomes a want at once.** Every other failure — a timeout, a canceled
context, a full disk, a denied request, a throttled bucket — leaves the part's existence unknown,
and a want is a statement that it is gone. Recording one on an unknown would drop a live part from
the index and start a repair for data that was never missing; over a shared backend a single
transient fault touches every part at once, so the index would be stripped wholesale. So a
non-absence error fails the load exactly as it did before (`partGone`, the counterpart of
ClickHouse's `isRetryableException` rethrow in `checkDataPart`).

The trigger stays narrow in the other direction too: a part whose objects are **present but
unreadable** — a corrupt manifest, a truncated column — is not a want on the load that meets it.
That load fails and fences the engine: one bad read of an intact object must not start a repair,
and widening the trigger is how a repair path turns into a data-destruction path.

**Corruption that persists is a want.** After `corruptLoadsBeforeWant` (3) consecutive loads that
each found a part corrupt, the next load records it as a want exactly as a gone part, and the
fence lifts. Three is the bar repair sets for absence (`repair.HoleConfirmations`): a manifest is written
once, whole, as the part's commit point, so damage repeating over three maintenance cycles is the
object, not the read. The runs are per part and in memory (`corruptLoads`): a load failing for any
other reason clears them all, a part the failing load did not find corrupt starts over, and a
restart forgets. A failing load still opens every entry, so each corrupt part advances its own run;
stopping at the first would let two corrupt parts reset each other forever. Two failures never
exit. A backend error says nothing about the part. `block.ErrUnsupportedVersion` is an intact part
from a newer release: repair would replace a readable part with a hole, when the remedy is a binary
that reads it, so it stays fenced. Without a cluster the want cannot resolve on its own — the sole
owner's repair seam refuses to call a present part absent — so reads over its range fail until an
operator removes the objects or restores the part; the fence it replaces stopped the whole engine.

Two consequences fall out of the entry no longer being there:

- The gone part is absent from `indexed`, so the next commit's diff does not also call it a
  *removal*. A loss restated as a deliberate deletion is exactly the ambiguity wants exist to
  remove.
- `foreignEntries` refuses to adopt it back from a rival's index, and the orphan sweep spares its
  surviving objects. They are the remains of a part repair is owed, not the residue of a failed
  flush, and deleting them destroys the evidence before repair can see it.

Only an owner commits it, because recording a want is committing an index, which is the owner's to
write. Every other load still drops the gone part and keeps it as a *pending* want — counted,
disclaimed over, protected from the sweep — that the engine's first commit as a writer records, which
only an owner ever makes. A cluster node recovering holds no claim yet, so it loads through
`LoadPartsUnclaimed`: the sweep runs, the want stays pending. A replica's `RefreshReplica` does the
same without the sweep; failing the refresh instead would leave the engine serving the handles of the
previous load, a part set that says a part is present while nothing under its prefix can be read, and
the object-level mirror (`cluster/ARCH.md`) is what brings the objects back so the next refresh
clears the want. Committing at recovery or on a replica would let a non-owner publish a want at a
generation above the owner's; a strict backfill then installs that index on the owner and a part the
owner holds intact reads as lost.

## Disk pressure closes the ingest path

A flush that cannot fit is not a retryable failure. It detaches the head, fails part-way, burns a
part sequence, and leaves the head to grow behind it — so a node with a full disk manufactures its
own damage continuously while still acking every write, until it OOMs with everything unflushed in
it. `internal/diskguard` (shared with `recordengine`) closes the loop:

- **Before** the head is detached, a flush asks the backend for free bytes and free inodes and
  compares them against the pending part plus `Config.MinFreeBytes` / `Config.MinFreeInodes`. A
  flush that cannot land never starts, so the samples stay where a later flush can still write them.
- Either verdict **latches**. While it stands, `Append`/`AppendBatch`/`ApplyPrimary` reject with an
  error wrapping `backend.ErrNoSpace`, reads keep answering from what is on disk, and
  `Stats.OutOfSpace` (surfaced as `SignalStats.OutOfSpace` and the `storage.disk.out_of_space`
  gauge) says so.
- An ENOSPC from the write itself latches the same way — the disk can fill between the check and
  the write — while any other backend error does not: a transient fault must not make a node
  read-only.
- The latch clears on the next flush that finds room, which the maintenance loop runs on its own
  cadence. Recovery needs no operator action. On a backend that reports **neither** axis (an object
  store), a latch set by an ENOSPC clears at the next flush attempt and re-latches if that write
  fails too: nothing can say when such a medium has room again except writing to it, so the flush
  cadence is the retry.

**Reject, not block.** A full disk is not a queue that drains: a writer parked waiting for one would
only convert an unbounded head into unbounded blocked callers, and still lose the data. The error is
retryable, so an embedder can shed or throttle at the protocol edge, where it has a client to tell.
The opt-in *blocking* backpressure for a head that cannot drain fast enough is a different valve for
a different, transient condition; it must treat `ErrNoSpace` as a reason to stop waiting, not to
wait longer.

**The reserve is for compaction.** A merge writes its output before it can retire the inputs that
would free the space, so a disk at 100% cannot compact its way out. The headroom is deliberately
small — the guard catches a medium that is actually out, and is not a capacity policy — and both
axes can be waived with a negative value.

**The wrapper hazard is the whole guard's weak point.** `FreeSpace`/`FreeInodes` are type
assertions, so a `Backend` decorator that does not forward them silently turns a bounded disk into
"unbounded" and the guard never fires.

## Flush and merge are bounded separately

| phase | splits at | measured in | why |
|---|---|---|---|
| flush | `MaxPartBytes` | approximate uncompressed bytes | it sizes rows already in the head |
| merge | `mergeCapBytes` (`mergecap.go`) | bytes on disk | what the writer actually encoded |

The merge's two seal numbers — that disk cap and `mergeMemoryBudgetBytes` — are paired as
`mergestream.Budget` (`mergeBudget`), so the record engine cannot invent a second unit for the same
pair; `internal/mergestream/ARCH.md` says why they are separate. The series union a merge walks is
`mergestream.Keys` over each part's index (`mergeKeys`), a k-way heap rather than a set of every
distinct series — a paged index feeds it straight out of the sidecar entries.

Splitting at row boundaries is safe: parts are independent, and a series spanning two is merged back
by the read seam.

Input residency is priced before `mergeKeys` maps whole SIDX objects or watermark reads allocate.
It includes the 20-byte SIDX entries, decoded watermark capacities (24 bytes per entry), decoder
windows and maximum-series range/fold scratch. Maximum series length is recorded during the existing
SIDX validation or resident-index build, without another read or an on-disk format change.

The selected set reserves the sum of those resident terms plus the largest sidecar-read or decoder
opening transient. Under that captured grant, watermark preflight validates sidecars into local
arrays. Valid sidecars need no whole-timestamp contingency. Missing/corrupt sidecars trigger
repricing and full reselection before fallback decoding. Rejected arrays are released; only the
finally accepted set populates part caches. Local arrays and concurrent cache fills are both priced.
Unbounded legacy columns fail before decoding. Whole-column singleton rewrites additionally price
their columns, identity capture/encoding and codec workspace. Arithmetic saturates rather than wrapping.

Range scratch uses the validated per-source series maxima. Possible rollup-map work prices actual
bucket/key/representative types, conservative map capacity and backing-array growth, including
recorded representatives when the current policy has no tiers. Raw untagged series keep the small
gather-only bound. The allowance is captured once and carried through selection, admission,
watermark validation and output routing; a new engine changes future shares, not an existing grant.

A merge reruns the complete cohort/time-bucket/rollup-policy selector with a smaller private input
limit until the inputs leave room for output staging and codec state. It never truncates an already
resolved run. More than two inputs normally use at most half the share; the minimum pair may use
the remaining total after the output floor. An unaffordable minimum fails explicitly, not as a busy
admission deferral, so catch-up ends its turn and a later maintenance tick can retry.

Explicit NativeSizer backends stat actual sidecar sizes without reading them. Opaque backends
retain the immutable format's canonical-size assumption; the Backend.Read interface cannot bound an
arbitrarily oversized corrupt object before receiving it. NativeSizeOf never falls through to SizeOf
or Read; Sizer or native ranges alone do not establish that guarantee. The output-router residency test uses a test-only seam to isolate its
256 KiB writer target from these separate input terms; normal Engine.Merge has no bypass.

```
concurrency   = clamp( mergeMemory / 64 MiB, 1, MergeConcurrency )   ← memory decides, cores cap
mergeCapBytes = min( MergeCeilingBytes,
                     max(free / MergeConcurrency / 2, 8 MiB) )
resident share = mergeMemory / concurrency
```

**Why not a constant:** cardinality spends the budget in *breadth*, so a fixed cap shrinks a part's
time span as active series grow, and a fixed-range query opens proportionally more parts. Both
references size against storage instead (VictoriaMetrics `getMaxOutBytes`, ClickHouse
`max_bytes_to_merge_at_max_space_in_pool` lowered by free space).

**Why divided:** by the concurrency, so concurrent merges cannot collectively fill the disk; halved
again to let a merge's output coexist with inputs it has not yet retired. `MergeConcurrency` is a
**callback**, since fan-out is bounded by the node's engine count as much as by the worker limit and
engines appear lazily; fixed at engine creation it would divide a single-tenant node's disk by its core
count, leaving a 32-core box a thirty-second of it.

**The divisor is a memory quantity, not a core count.** `MergeConcurrency` is the *ceiling*;
`memlimit.MergeConcurrency` lowers it to however many merges the budget can give a usable allowance,
64 MiB each — the read side of a streaming merge (k sources × columns × the read-ahead window).
Dividing by the core count instead prices memory in CPUs: a 16-core pod with a 4 GiB limit would hand
each merge 32 MiB and produce a great many merges too small to keep up with ingest. VictoriaMetrics
makes the same split from the other side — its merge workers are CPU-bound and CPU-counted, while
`memory.Allowed()` sizes the *parts* (`getMaxInmemoryPartSize`, `getMaxSmallPartSize`).

**The two divisors differ on purpose.** Free space is divided by `MergeConcurrency` — the merges
that can *run* — because without an admission pool that is how many may be writing at once. Memory
is divided by the smaller, budget-derived number, which is how many are admitted. Dividing the disk
by the memory-derived count would size each output against a share more merges than that could be
producing.

**Memory division is enforced by shared admission.** Every engine reserves its resident merge
allowance from the merge limiter and shared build pool described above. The pool bounds admission
requests, not actual allocations: an indivisible input may exceed its nominal share and runs alone.
Disk floors do not set resident allowances.

Merge writers reserve run, watermark, aggregate and Int128-run capacity from the largest input's
series count as a sizing hint. One operation-local reservation spends at most 32 MiB or one eighth
of the allowance left after input/codec charges, whichever is smaller, across all output writers.
Allocator rounding is included conservatively; capacities remain charged by normal residency and
writer-open run accounting. New/disjoint series still grow normally; small outputs cannot retain
an input-sized reservation without this bound. No extra ID traversal or disk read is needed.

A background merge defers when its allowance is unavailable; operator-requested work waits.
The independent pressure worker does not wait for the merge scheduler. It can still wait for memory
when overlap would exceed the shared allowance. Queued requests prevent later work from starving them.

**A deferral is visible.** It increments `storage.merge.deferred` (`ADMIN.md`), sets
`Engine.MergeDeferred`, and does *not* log "nothing to compact" — which is what it would otherwise
look like. The facade runs previously deferred engines one at a time before starting the remaining
pressure-ordered parallel work. A merge may need several shares or the whole pool, so sorting or
limiting concurrent retries by the nominal share cannot guarantee it admission. Each retry has no
other task from that cycle holding the pool; an operator merge can still defer it. Serializing these
tasks also serializes their flush and cluster work, trading recovery throughput for progress without
parking on admission. The idle-waiver counter is zeroed only once a merge is admitted: a
deferral has not broken the fixed point the waiver exists to escape.

**The trade is throughput.** A 16-core node with a 2 GiB limit runs 4 concurrent merges rather than
16 — the same total resident bytes, a longer compaction cycle in wall-clock.

**The pool is sized once, at `Open`; a merge's request is computed per merge.** Both read the same
`MergeMemoryBytes`, and a configured value cannot drift. A *derived* one re-reads `GOMEMLIMIT` per
request (`internal/memlimit.Bytes`), so an embedder that changes the limit at runtime moves the
requests without moving the pool: lowering it under-uses the pool, raising it makes each request
larger than the pool, which clamps to the total and serializes merges.

**Degenerate cases.** Backends that cannot report free space (`Memory`, object stores) keep the
ceiling. A nearly full disk falls to `minMergeCapBytes` rather than sealing everything, since stranding
the part count high is worst when compaction matters most; that floor binds derived bounds only, so a
configured ceiling below it is honored.

**Resident state bounds memory directly on every backend.** A streaming backend retains windows,
frames and per-series state; a whole-object backend also retains encoded output until serialization.
`partStreamWriter.residentBytes` charges that output and its copy explicitly rather than deriving a
disk cap from an amplification factor. `mergestream.PartCap` sizes disk output identically for both
engines; `mergeMemoryBudgetBytes` and admission remain separate resident quantities.

## Merge — one pass, five modes

```go
MergeWith(MergeOptions{RetainFrom, Downsample, Recompress, Precision})
```

Compacts a bounded, size-tiered group of parts, never the whole set. All five modes are the one merge
engine; no parallel subsystem.

Within one time bucket, selection also examines windows ordered by series-ID bounds. A local window
must retain at least 90% of the size-only run's byte-balance multiplier and double its range density
(at least two), while preserving byte caps, spread guards and the 16-input limit. Repeated hash ranges
across flushes can then share per-series sidecars instead of rewriting disjoint identities together.
Bounds are an overlap estimate, never evidence for dropping samples; unknown bounds keep size-only
selection. Selected inputs return to source order so duplicate-timestamp precedence is unchanged.

| mode | effect |
|---|---|
| compact | merge per series by timestamp: freshest wins, representatives fold |
| retention | drop samples past `RetainFrom` |
| downsample | roll up by tier |
| recompress | size-graduated level; the age tier only on a fully cold part |
| precision | re-encode at a lossy budget, fully cold parts only |

**Determinism:** absolute timestamps, never clock reads — the caller resolves policy against one `now`
per pass — and grid-aligned downsample buckets, so a rollup does not depend on when the merge runs.

**Stable cutoffs:** the caller floors each tier's `Before` to whole buckets of at least an hour, so a
cutoff never splits a bucket (a split bucket is rolled once per side and folded again later, one
more rounding for Sum and Avg) and moves once per quantum rather than once per tick. Quantized cutoffs tie, so a
sample goes to the widest tier it qualifies for rather than the one with the earliest cutoff.
Exactness also needs tier Intervals to nest, each dividing the next: a coarse cutoff then lies on every
finer grid, so a fine bucket is never split across tiers and its representative, once coarsened, lands
in the coarse bucket its samples belong to. Under 7m + 1h a 7m bucket at 119m straddles a 120m cutoff
and drags 121m samples into the previous hour; the facade rejects such a policy
(`tenant.Downsample.Validate`) rather than downsample it inexactly.

**Representatives compose.** A policy uses one Agg across its tiers (`tenant.Downsample.Validate`), and
each representative carries what a coarser tier needs to re-aggregate it:

- Last/First/Min/Max emit the chosen sample itself, at its own timestamp. A representative is then a
  real sample, so a re-roll, a coarser tier, a late sample and a same-timestamp duplicate all see raw
  data and coarsen exactly, and a Last-rolled counter is not shifted back to the bucket start under
  `rate`.
- Sum emits the bucket total at the bucket start, weight 1.
- Avg emits the mean at the bucket start with the bucket's population as its scale factor, the weight
  a sampled row carries, so a coarser Avg is the weighted mean and `SeriesAgg` and a weight-aware query
  read it unchanged. A part holding Avg representatives therefore has the sf column and no stats
  sidecar. Its points are bucket means, not counter values, so `rate`/`increase` over an Avg-rolled
  counter are approximate.
- Count emits the bucket's count at the bucket start, weight 1. The count lives in the value, so only
  a merge that knows the sample is a representative can combine it; re-rolled as a raw sample it
  would count as one.

A coarser Sum or Avg equals the one-pass rollup up to floating-point grouping: each representative is
rounded once when stored, so coarsening adds the same values in a different order. Within a bucket the
total is compensated (Neumaier), so one bucket rounds once however many samples it holds; across
buckets the error stays within the recursive-summation bound, and cancellation shows it (fine buckets
[1e16] and [−1e16, 1] coarsen to 0, one pass gives 1).

NaN composes too. Min and Max skip NaN while a bucket holds any other value and emit the first NaN
only when it holds nothing else; seeding from the first sample and comparing with `<` would let a
leading NaN win a fine bucket and hide a smaller value from the coarse one. First and Last take the
sample whatever it is, and a NaN or opposing infinities make a Sum or Avg NaN in either grouping.

**Combining, not re-rolling.** A merge knows which samples are representatives from the markers:
a sample of a part whose recorded layout assigns its timestamp a tier is that tier's representative
(`sampleMerge.layouts`, tagged per sample by `sampleMerge.collectTagged`). A representative rolls into the
wider of its own tier and the one the merge applies, and combines by its **recorded** Agg
(`bucketAcc.addRep`): Sum totals, Avg weights and anchored samples fold as ordinary samples already, and
a Count representative adds its value to the count. A raw sample in its bucket folds by that Agg too.
So repeated merges, coarsening, a bucket split across parts and a late sample all equal one rollup of
the raw data, Count included; `FuzzRollupCombine` checks it on the fold, `FuzzRerollOracle` through
real flushes and merges.

Count keeps value = count, weight 1: no format change. The alternatives cost a meaning. Weight = count
with value = count makes a weight-aware sum count², since a weight is the rows a point stands for, each
carrying the value; value 1 with weight = count reads as 1 to anything unweighted.

**Same timestamp.** Several sources holding one timestamp collapse to one sample (`foldTie`). Raw
samples keep freshest-wins, so a re-appended duplicate and the recent tier's copy of a flushed sample
dedup as before. Where a representative takes part, the representatives combine by their recorded
Agg and the freshest raw sample folds in as one more sample: two parts can each hold a representative
of one bucket start (a bucket split into outputs, or separately rolled by an older writer), and
a late sample can land on one. Freshest-wins would drop the other's data. Runs fold
newest first, so a First or Last tie goes to the freshest sample. The read path folds through the same
`collectMany`, so a query over unmerged parts returns what the merge that joins them stores. Only
equal timestamps fold on read: anchored representatives of one bucket split across parts are real
samples and read as two until a merge joins them.

Folding has no per-sample provenance, so it cannot tell two copies of one sample from two samples.
- Raw copies deduplicate before a bucket rolls. A rollup selection expands through overlapping
  rollup buckets, including sealed parts and straddlers, rather than stopping at a ladder boundary.
  It retains the input-count and resident-memory limits but relaxes the disk-byte cap for this
  bounded streamed work. Each tier's cutoff stops at its first bucket with an unselected input.
  Markers exclude source tiers inactive over that source, so a raw fragment cannot relabel another
  source. Partial raw selections compact without rolling; already rolled inputs can compact unchanged at
  their recorded layout. Both reduce the input count until the bucket can close, instead of
  repeatedly rewriting a blocked singleton. Numeric sources keep source order for freshest-wins.
- Closure includes adopted and unreadable entries, unresolved repair obligations, and admitted
  active/frozen-head bounds. An unflushed copy cannot be excluded merely because its part is not
  published yet. Buffered minima track successful admission and survive detach/rollback; trimming
  recomputes them, while the recent mirror is already covered by its parts. A want with
  unknown bounds blocks every rollup range until repaired or acknowledged lost. A merge commits
  only while its selected inputs remain live and no new local/rival part or admitted head range
  overlaps a bucket it planned to roll. Learning an adopted entry's layout also reruns the compatibility check.
  Rollup CAS retains the writer gate after validation, while admitting readers; ordinary raw
  compaction and flush still admit ingestion during catalog I/O. This narrow serialization prevents
  a durable append between closure validation and publication.
  This is a planning/publication snapshot, not a permanent bucket seal: late raw copies arriving
  after a bucket rolled still lack provenance and can double-count, as can duplicates already
  rolled separately by older writers. The lateness policy and planned ingestion dedup govern
  those cases; compaction cannot reconstruct their erased raw identities.
- A part holding the same rolled data as another would add Sum and Count twice; repair never commits
  a part beside ancestors it duplicates.
- The recent tier mirrors raw samples that may since have been rolled up. A merge that publishes
  representatives trims the tier below the latest cutoff it applied (`trimRecentBelow`), so a read
  never returns the mirror beside, or folded into, the representative accounting for it.

**The policy is resolved against the history.** `Validate` checks a policy only against itself.
Every merge also checks it against the tiers the live parts record (`resolvePolicy`,
`compatibleTiers`):
- Recorded tiers keep applying with their recorded Agg. Data landing later in a range already
  rolled is rolled like the rest of it, even in a late part rolled on its own before it meets the
  part that recorded the range.
- A policy tier is not applied at all while a live part records a tier it conflicts with, and the
  engine warns once. Data it would roll stays raw until retention drops the last conflicting part.
  A tier conflicts in two ways:
  - Its Interval does not nest (5m data, then a 7m tier): coarsening a representative into a bucket
    that does not hold its whole bucket cannot be exact.
  - Its Agg differs, whatever its width: re-aggregating representatives by an Agg they were not
    rolled with is wrong. A 1h Count over 1m Sum representatives counts minutes, not samples.
- A marker cannot confine a tier to part of its range, so there is no partial application.

**One nesting layout on disk.** Two layouts are compatible when every pair of their tiers rolls up by
one Agg and one Interval divides the other (`tiersNest`). That one predicate decides three things:
the policy against the history (`compatibleTiers`), the merge cohorts (`mergeCohorts`), and a
commit's rebase guard (`rollupGuard`). One writer never records a layout incompatible with a
readable part's:
- The history the policy is checked against is every readable part, including the parts adopted
  from a rival writer's index.
- A rival can still commit an incompatible part after this writer planned its merge: another Agg, or
  a grid that does not nest (7m beside 1h). That part only appears when the commit loses the CAS and
  rebases onto the rival's index. After every rebase the commit re-checks the parts it adopted that
  the planning never saw. If one does not nest with the output, the output is dropped, its objects
  are reclaimed like any uncommitted part, and the next merge replans with the adopted part in its
  history.
- An adopted part that does not open is checked by the layout its index entry records
  (`bucketindex.Entry.Rollup`): the guard reads it from the entry (`foreignLayoutLocked`), and
  planning sees it through a reader-less stand-in carrying only prefix, time range and layout
  (`unopenedLayoutsLocked`), which only the layout checks ever read. Every commit writes its own
  parts' layouts from their manifests, and fills in an adopted entry's once its part opens
  (`fillRollup`), so an entry written before the index carried layouts is completed by the first
  writer that reads the part. An entry whose layout is still unknown and whose part does not open is
  legacy and counts as raw, like a part without a marker: it constrains nothing, and never aborts a
  commit. Aborting would stall that merge until the part became readable, since nothing else can
  fill the layout in; the cost is the check against a part only a pre-v8 index can leave unknown.
- Whichever writer commits second backs off, so a merge never adds an incompatible layout to the
  index.

Parts can still disagree when independent writers run different policies for one tenant, for
example nodes during a policy rollout, in a split brain, or under releases without the guard. Merging
them would be wrong either way. A second Agg re-aggregates one side by the other's. A grid that does
not nest coarsens a 7m bucket straddling an hour wholly into one hour, moving minutes of data. So
merges keep them apart:
- Marked readable parts are assigned oldest first (by `minTime`, then prefix), each to the first
  cohort whose layout it nests with (`mergeCohorts`), so the assignment depends on the parts alone.
  A cohort merges only with itself, so every output records one nesting layout.
- Cohorts are scheduled round-robin, background, idle-waiver and `Force` alike, so every cohort is
  still compacted (`cohortRun`).
- The ladder's still-filling bucket is the one holding the newest readable sample: of all the
  parts, not one cohort's, and of adopted parts too. A cohort that stops receiving data, or a writer
  that stops ingesting while a rival goes on, would otherwise keep its own newest bucket open for
  ever.
- Raw and unmarked parts join the primary cohort, the oldest marked part's, and roll by its layout.
  A late raw sample then rolls like the data that was rolled first, whichever node wrote it.

A read over disagreeing parts can meet representatives of two Aggs at one timestamp. They cannot be
combined, so the read folds only those of the smallest Agg (by the `signal.Aggregation` value). That
choice depends on the samples alone, so a read returns the same whichever parts merges combine
meanwhile. It is not silent:
- the batch carries `fetch.Batch.AmbiguousRollup`, and PromQL adds `AmbiguousRollupWarning` beside
  `SampledWarning`;
- `fetch.rollup_ambiguous_ties` counts the ties;
- the first is logged once.

The flag does not cross the cluster fan-out frame; the owner's counter and log record it. Operators
must not run nodes with different downsampling policies for one tenant, and the counter shows when
the Aggs differ.

Representatives of one Agg on grids that do not nest also meet on reads, wherever their bucket starts
coincide (every 7h for 7m and 1h). That tie folds and is not flagged, because folding one Agg loses
nothing:
- Sum and Count add, and Avg weights by population, so every total and weight is kept.
- First, Last, Min and Max representatives are real samples, which tie only as copies of one sample.

The read point then stands for both buckets. A merge never persists that fold, since the cohorts
keep the parts apart.

Anchoring is paid in the ts column, measured on a 1m rollup of 15s scrapes: +0.01 B/row with no scrape
jitter, +1.1 at ±5ms, +2.0 at ±50ms, against 1.1–6.8 B/row for the value column. The sf column of an
Avg rollup costs 0.025 B/row. Mixed Aggs would need full per-bucket state (count, sum, min, max,
first, last), 5–7× a Last-only part. A late sample in a rolled bucket combines as new data; a late
write reusing the timestamp of a raw sample already rolled up cannot replace it, since that value is
gone.

**Fixed points:** repeated merges are stable for every Agg. Recompression checks the part's
recorded algorithm *and* level, precision the manifest's recorded budget; only an upgrade rewrites,
and a part denser than the target is left alone.

Downsampling checks the tier layout recorded in the manifest's rollup marker: per timestamp, the widest
(Interval, Agg) the part's data there has had applied. A flush records raw. A merge records the union
of what it applied and every source's recorded layout, the widest per range, because rolled data stays
rolled whatever the policy says next: recording a loosened policy, or raw after a merge with no tiers,
would let a later policy re-roll the representatives by the wrong Agg or width. A merge rolls every
sample up to the layout it records: the union of what its sources record and what it applies
(`mergeLayout`). Raw samples that fall in a range another source records as rolled are rolled by that
layout, even when the policy no longer has a tier there. Removing or narrowing a policy therefore
un-rolls nothing, and a late raw sample in a recorded-rolled range is still rolled by the recorded
layout. The marker then describes the output exactly, so a merge of marked parts is always marked.

Only a writer predating the marker leaves a part unknown. Its samples are raw, to the fold and to the
lone-part check below alike, so a legacy Count representative counts as one sample. Taking values on
bucket starts for representatives instead would stamp raw samples with a count they never had (a raw
100 becoming a count of 100), and a raw part on scrape-aligned bucket starts is the common case. A
merge with an unknown source the layout does not wholly cover records unknown, since past the layout
nothing checked its samples.

A part is forced only while the current tiers assign some timestamp in `[minTime, maxTime]` a wider
Interval than the recorded layout; a recorded layout wider than the policy is not pending, since rolled
data cannot be un-rolled. Nor is an Agg change at the same Interval: it does not apply to data already
rolled at that Interval, which keeps its recorded Agg. The assignment is piecewise constant and changes only at a `Before`, so
comparing at `minTime` and at each recorded or current `Before` inside the span is exact, including for
a multi-tier part straddling a cutoff; with stable cutoffs the part at the frontier is forced once per
quantum. A part without a marker (written before it existed, or an unknown union) falls back to the age
test, `minTime` older than some `Before`. Age alone cannot be the test for every part: a rolled part
stays old, so it would be forced every cycle, and forced work winning selection would then starve every
other bucket's rollup, the ladder and straddler splits.

A merge with no pending source applies no tiers when every source already holds the merge layout
over its span. That is the ladder merge of rolled parts: it only folds representatives sharing a
bucket, and a series with none takes the pass-through path after one linear scan
(`repBucketShared`). A lone pending part
is first streamed once, one series range at a time, stopping at the first series the rollup would
change; if none changes, it is rewritten verbatim and records the union with the current tiers. The
rollup must be a no-op on timestamps, values *and* weights: a raw sample on a bucket start is still a
raw value, which a count tier turns into 1 and a weighted sum into value·weight, and copying it
verbatim would record a layout it never had. A raw sample alone in its bucket compares equal under
Last/First/Min/Max and Avg, and there the copy is exactly the rollup. An unmarked part is not left
unknown after a verbatim copy: it would stay forced by age, and be rewritten every cycle.

**Weight-aware:** compaction and rollup honor the lossy-sampling scale factor, keeping a sampled series
unbiased.

### Graduated compression (`recompress.go`)

| tier | level |
|---|---|
| row-count ladder, every merge output | zstd 1 ≤ 64k rows, 2 ≤ 1M, else 3 |
| age tier `RecompressSpec` | at most one, above the ladder, fully cold only |
| flush | codec-only framing; a hot flush is unaffected |

The ladder is VictoriaMetrics', capped the same way. A merge rewrites the data regardless, so the only
cost is the level's CPU, and a bigger part — older, read less per byte, merged less often — earns a
denser level. **Recompression is decode-transparent:** the reader keys off the manifest's per-column
algorithm, a pure ratio/CPU trade with no format change. The level is recorded only so a merge can tell
a part at the target from one below it.

### Retention drops whole parts first

A part whose `maxTime` is past the cutoff holds no row retention would keep, so `dropExpired` retires
it on the manifest alone: no decode, no output part, only a straddler rewritten. Retention is then O(1)
in the expired data rather than O(bytes), as in Prometheus (whole blocks) and VictoriaMetrics (whole
partitions). The drop publishes like any merge, so a failed commit rolls back and the parts stay live.
Disk-pressure eviction shares `RetainFrom`, so it drops whole parts too.

`internal/retention` coalesces forced partial-retention rewrites for one hour in background merges.
Only outputs receive timestamps, before publication; ordinary merges carry forward the latest
input stamp, or restart it when they trim expired rows. Failed publication leaves the live inputs'
stamps unchanged. Foreground merges and `Force` bypass the interval. The stamp is process-local,
so reopening may cause one extra rewrite without changing the part/index format. Whole-part
expiry and dropping expired rows during ordinary merges remain immediate. Reads have no age
clamp, so expired rows may remain queryable during the interval. Background retention forces only
due parts; unexpired/protected neighbors join through ordinary balanced compaction instead.

### Selection is confined to an aligned time bucket (`timebucket.go`)

The ladder, the bucket arithmetic and the straddler batch live in `internal/timebucket`, shared with
the record engine; each engine keeps its own walk over the ladder, since the selectors inside a bucket
differ.

Selection is bucketed by time, not by size alone: size tiers have no notion of time, so an unbucketed
selector folds an hour-wide part into a day-wide one until every part overlaps every query window.

```
mergeLadder:  1h  →  6h  →  24h      each level divides the next, so buckets nest
              ↑ flushes land here    ↑ widest part built; the coarsest locality a query can rely on
```

Parts are grouped by aligned bucket, and the size-tiered selector runs unchanged inside one group — as
in ClickHouse, where the size selector is only ever fed one partition. The ladder is walked
narrowest-first, so each part is rewritten once per level rather than repeatedly at the widest.

**The still-filling newest bucket defers promotion of finer parts.** At the finest level all
fitting parts remain eligible. Above it, the current bucket admits only parts already spanning
more than the preceding finer bucket (`timebucket.CanCompact`, shared by both engines). Late data
can make a flush or day split arrive this wide; withholding it would strand every such part until
newer-bucket data arrives. Merging those parts preserves their existing time locality, while fine
parts still wait rather than being promoted repeatedly with every flush. Scoring, input count,
disk sealing and memory admission keep the work bounded. The newest bucket follows data timestamps,
not wall clock, including when selecting one metric layout cohort from a larger readable set.

**Forced rewrites are confined too, capped, and win the cycle.** The oldest forced part picks the
bucket and the size-tiered run waits — unioning the two would merge parts from opposite ends of the
store into one spanning both. Inside the bucket the forced parts are taken oldest first up to the cap
and `maxMergeParts`, then the bucket's unsealed parts ride along in what remains; merging inside a
bucket cannot widen. The first forced part is always taken, so one over the cap is rewritten alone
rather than stalling retention. Uncapped, a bucket's forced set — every part of it after downtime or
a shortened retention window — would be one merge of unbounded input, while the merge's admitted
memory share assumes a capped one. A backlog larger than one merge drains over cycles, and
`Candidates` counts one cycle's share of it, so it stays above zero until the backlog is gone. The
selection is `timebucket.Forced`, shared with the record engine; only the forcing predicate differs.

**A straddler is split, never grouped.** Flush does not cut by time, so one late sample makes a part
that crosses a day boundary — a straddler, which fits no ladder level and joins no group. Such parts
cannot merge through the ladder at any count or size: a live stand held 12,735 exemplar parts spanning
290–334h each (a producer re-exporting week-old exemplars every minute) and merged none of them in days.
The selector therefore takes straddlers as a third kind of work, after forced rewrites and the ladder
(`selectStraddlers`): oldest first, batched up to the cap and `maxMergeParts`. Every merge routes each
output sample to a writer for its day (`timebucket.Router`), so **every merge output fits a level**,
which is the
invariant the shared suite's `StraddlingPartsCompact` and `MergeConvergesWithStraddlers` pin against
both engines. A straddler's samples land in the buckets
they belong to and the ladder folds them into their neighbours; no part a merge writes is a straddler,
so each straddler is rewritten once.

| alternative | cost |
|---|---|
| overflow group merging straddlers with each other | its output still spans every input's range, so every query window opens it and the ladder never reaches it — the defect with fewer parts |
| split at flush | prevents new straddlers but heals no existing one, and still needs a split merge for a retention rewrite |
| cut at the finest level (1h) | up to 24× the output parts per day the ladder then has to fold back up |

Batching is what converges a backlog: straddlers sharing their stale end write that end into one
bucket, so one merge of N straddlers leaves roughly one part for the stale day plus one per fresh day
it covers, not 2N. Straddlers go after the ladder because a split leaves fragments the ladder must
absorb; a straddler that waits a cycle only joins the next batch.

**One pass, routed on output timestamps.** The merge decodes each source once, merges and downsamples
every series whole, and hands each day's run of the result to that day's writer. Routing on the
*output* is what keeps a rollup whole and in its own day: intervals are unrestricted and aligned to
absolute multiples, so a 7h bucket starting 21:00 aggregates samples from both sides of midnight and
lands on the earlier day. Cutting the input by day would emit two partial aggregates at 21:00 in
parts of different days, joined only by the read's fold; keeping a rollup in a part with younger raw
samples of the next day would leave a straddler to split again.

At most `timebucket.MaxOpenWriters` (32) writers are open, and after every day run lands the open
ones hold less than the merge's resident budget together; past either bound the largest is finished
early, so a day may get several parts, each still day-aligned, which the ladder folds together later.
Checking per run rather than per series is the difference between one run of overshoot and a writer's
worth per day: one series spanning 32 days would otherwise leave every writer just under the budget
(`TestStraddlerMergeHoldsResidentShare` holds the peak to budget + one run). A metric run needs no
further split: a writer seals its column frames to the backend as they fill, so a run grows it by a
frame per column and its per-series state, not by the run's samples. A per-day pass structure
costs a full decode per day written instead. Measured on a 17-day batch (16 parts × 64 series, hourly;
`BenchmarkMergeStraddlers17Days`, in memory, default merge share): per-day passes read 13.1 MB from the
backend, allocated 232 MB and took 628 ms; the single pass reads 0.79 MB, allocates 86 MB and takes
65 ms, its writers peaking at 1.3 MB together against a 1 GiB share, at a 42 MB peak live heap.

The fragments of one split live in different day buckets and never merge together again, so their
joint `bucketindex.Claim` is never folded back into an interval: a removed straddler is accounted for
by `Index.Covered` over its fragments' successors, not by any single `Supersedes`, subject to the
one-claim-per-output limit every split has.

### Run selection (`compact.go`)

Picks only what is worth merging: a capped share of the parts a forced rewrite must touch, so
age-driven work is never starved, or else the best run of *unsealed* parts.

| rule | effect |
|---|---|
| a part at the merge cap is sealed | part count ≈ dataset / cap, not growing per flush |
| runs score `m = output / largest input` | the inverse of write amplification |
| escape: total under `smallRunBytes` | skips both guards |
| escape: `mergeIdleRounds` fruitless merges | best run taken regardless of score |
| `MergeOptions.Force` | the operator's version of the idle escape |

Re-merging a sealed part would only re-split it. Sealing and the run budget are in on-disk bytes
(`part.sizeBytes`), and `maxMergeParts` bounds a run too, so a large disk-derived budget cannot make
one merge unbounded. Scoring follows VictoriaMetrics' `appendPartsToMerge`.

**Ordered by size, not bucketed into size tiers:** a tier scheme strands a part alone in its
power-of-two tier, where it never reaches the two-per-tier threshold and is carried by every query for
the engine's lifetime. Ordering alone is not enough, because such strays sit geometrically apart and
every run over them fails the balance test or scores under `minMergeMultiplier` — hence the two
escapes. The guards reason about the proportion of bytes rewritten, which is meaningless when the whole
rewrite is cheap, and rewriting a large part once to absorb a stray beats carrying it forever. `Force`
supplies an idle count already at `mergeIdleRounds`, so it is the same selection the engine reaches on
its own — bypassing the heuristic, never the memory bound.

The selector works in size order but returns the run in engine part order, so the merge visits sources
oldest → newest and a later part's value wins a duplicate timestamp.

### Merge shape (`mergeshape.go`)

`Engine.MergeShape` reports the selector's inputs off the merge path (fields in `ADMIN.md`). A no-op
merge is otherwise indistinguishable from an idle engine, and a store can sit at a part count it will
never reduce for thousands of cycles with nothing saying so. The cap comes from the last merge rather
than being derived on demand: deriving it reads free space, and introspection does no I/O.
`MergeShape.Bytes` sums the parts' manifest sizes (no backend stat calls), so the same snapshot says
whether a rising part count is parts that grew or a merge that stopped taking them. `Candidates` and
`ForceCandidates` run the real merge (retention's whole-part drops, then the selector under the
policy passed to `MergeShapeWith`, at the current and at the waived idle
count), so a zero means the merge would select nothing rather than that no run exists somewhere in
the store regardless of buckets.

### Streaming both ways (`compactStream`)

```
source part ─ ColumnScan cursors ┐
source part ─ ColumnScan cursors ┼→ merge per series → partStreamWriter → block.StreamWriter
source part ─ ColumnScan cursors ┘  (one series range   (streampart.go)    encodes a full granule
 (one read-ahead window per column)   at a time)
```

Long raw series use a heap over 512 decoded rows per input and emit bounded output batches,
including for weighted samples. A rollup over known raw inputs can use the same windows and one
bucket accumulator when cutoffs are aligned and tier intervals nest. Already-rolled inputs and
other layouts use the per-series fallback, whose scratch is accounted for before admission.

**The read side.** Each source column is read through `block.PartReader.ColumnScan` with a
`defaultMergeReadWindow` (1 MiB) read-ahead, so a merge holds one window per source column rather than
its object: 8 sources × 3 columns is 24 MiB at most, whatever the sources' size. That is a bound, not a
constant, and it is not charged against `mergeMemoryBudgetBytes`, which prices only the output side.
Measured (`TestMergeResidentFlatInPartSize`, file backend, 64 KiB window): growing the sources 7.6×
(2.5 → 18.9 MiB) moves the merge's peak live heap from 1.6 to 1.8 MiB; reading whole objects instead
moves it from 2.4 to 18.9 MiB. The file and s3 backends have no zero-copy view, so a whole-object read
is a heap copy the merge holds for its whole duration — which is what this replaced.

Ranged reads bypass `backend.Cache`, so a merge no longer evicts the query read cache with its sources.
Two cases still read a column whole, once: a constant or unblocked column (no frames; the first costs
no I/O, the second is one small stream), and a backend offering neither `ReaderAt` nor `ViewerAt` —
the EC wrapper, a minimal embedder backend — where each ranged read would itself be a whole read. An
`s3.ObjectStore` without `RangeObjectStore` claims `ReaderAt` yet answers every range with a whole GET,
so a merge over it re-reads each column once per window.

**Series with more than 4,096 raw, unweighted rows** use 512-row input and output windows.
The timestamp heap preserves original source order on ties, even when duplicates span input
windows. Other series retain the existing whole-series fallback, including weighted rollups.

**The write side.** Streaming the output decouples granularity from memory: the row cap sets part
size only, where buffering the output would also make it the peak-memory knob (`capRows × 32 B`, 512
MiB at the default), so a cap raised to widen parts would raise merge RSS with it. On a 2M-row merge
streaming costs 3.7–5.4× less total allocation and 2.9–3.8× less peak heap than buffering, the wider
margin on counter-shaped data.

Sidecars stream with it. Native shared-series writers spill watermarks and aggregates after
32,768 series into a checked private stream. The sealed part keeps the existing sidecar format.
The ID run list and frame directories still scale with the output cardinality. Encoding decisions
must be fixed before the first row — compression profile, precision budget, whether a weight column
exists — so `mergeEncoding` derives them from the sources up front; its doc has why that is equivalent.

The single-part forced-rewrite path (`writeColumns`) buffers whole columns. It is bounded by one part,
and is not the routine compaction tick. It has no fixed-point check of its own: a lone part reaches it
only when forced, and every forced trigger is a manifest test its own rewrite settles. The one pass it may make before
buffering, whether a rollup moves any sample, streams (above).

### Publish ordering

A merge retires its sources only after the bucket index naming their replacement is committed. The
index is what a restart and every replica read, so a part it still names must never become reclaimable:
retiring first would let the next reclaim delete referenced objects, and every later load would drop
the part into a want repair can never satisfy. A failed commit rolls the in-memory swap back, so the uncommitted output is
never observable as published; its objects are orphans, swept by a later open.

### Repair — a want is discharged by committing a part

Disk-index footer, binding and canonical-ID corruption joins the existing repeated-load confirmation
before becoming a repair want. Storage startup performs those bounded confirmations on the same
engine so it can open and request repair; I/O errors and newer index features remain fatal. Read-only
startup records only pending wants and writes no backend state.

Lazy dictionary/descriptor pages are checked when read. Their CRC failures return errors and do not
automatically create peer-repair wants. Restoring or explicitly replacing the affected part is
required; a catalog reload alone may not touch the corrupt page.

A part this engine's index names but cannot read is recorded as a `bucketindex.Want`, carried
across every commit alongside the removals. Repair runs at the head of each merge cycle
(`repair.go`), so a part pulled back joins the same compaction, and it **never fails the merge**: a
shard that cannot be repaired must still compact.

Satisfaction follows `Index.Satisfying` — the exact part, **or the largest live part whose block
set contains the want's at a higher level** (for a lost split member, its group's whole claim), or, when no single part does, **a split group whose
members are all present and whose joint claim covers it**. A peer answers a group one member at a
time, so a want (or hole) answered by a member becomes a **unit**: the answer plus every member of
every split group the unit's parts belong to that neither the local index nor the unit already
holds. Those members are asked for by block rather than by prefix (no prefix is known for them), in
further fetch rounds of the same pass — one `PartFetcher` call per round for every unit — until no
unit lacks a member it has not asked for. A member that was itself split again pulls in its own
group the same way, one round later. The pass, commit included, is shared by both engines (`internal/repair`,
`repair.Drive`); each engine supplies only a `repair.Host` adapter over its private part set, locks
and index commit.

**A unit is committed whole or not at all** (`repair.Admit`), where "whole" means two things.
First, the unit must answer its want, so a want the peer answered only jointly needs its whole group.
Second, every group the unit's rows derive through whose claimed ancestry overlaps what this node
already holds must be complete, and with it each of its members split again. That includes a group no
fetched part carries — an outer one whose members were all split again, known only from the lineage
catalog — so a lost outer member owed beside a divergent copy of the ancestry pulls in the rest of the
outer group, through the members' own splits. A fragment committed beside the ancestors it partly
duplicates, with nothing yet able to retire them, has those rows read twice. On the record engine, where rows do not collapse by timestamp, it is worse
than a read: the next merge folds the lone fragment into a local part, the want stays outstanding,
and the next pass commits the same fragment again — one duplicate per cycle. Completing the group is
what retires those ancestors, through `bucketindex.Subsumed`, the same swap a merge publishes. It
judges every group the lineage records, catalog-only ones included, completed by the live and fetched
parts together, and retires what the group claims below the level of the parts completing it.

A member of a group whose ancestry this node no longer holds is different: its rows are rows the
node lacks, so it is committed on its own, whatever became of its siblings. Requiring the group there
would buy nothing and cost a part that exists — a lost sibling would hold it back for ever and, as
evidence, turn it into a hole. A unit still short of what it needs after its rounds, or one whose part
will not open at commit, contributes nothing and the next pass starts it over.

**A commit leaves one representation of any row live** (`repair.Admit`, `prune`). A part another
published or live part subsumes is left out, and the live parts the published ones subsume are
retired; `Admit` returns both, so the engine retires exactly what the judgement assumed. Both are
judged over the lineage of everything the commit saw, because the members left out may be the only
record relating a successor to a live group split again. This covers a peer that merged between two
rounds and a replica whose lineage diverged: a successor holding a group's whole ancestry at a higher
level replaces every member, admitted or live. What neither subsumes but `Lineage.Overlaps` relates —
a part covering only some of a group's claim, or a rival at the group's own level — cannot be kept
beside the other, so its unit is dropped: every unit overlapping a live part, since that
representation is already in place, else every unit overlapping the first overlapping unit by target.
Dropping a unit, or leaving out a part, can change what the rest may commit, so judgement and pruning
repeat until neither drops one. A dropped unit's want stays outstanding; while every owner answers it
with an overlapping part it is never repaired, and never earns a hole either.

**The per-cycle cap counts units, not parts.** `repair.FetchesPerCycle` (4) bounds the wants and
holes one pass asks peers for; the members their answers need do not count against it. Counting them
would make any group wider than the cap plus one unrepairable, since every pass would fetch the same
first members and drop them, and wide groups are the straddler merge's normal output: it splits per
day, so a batch of ~14-day straddlers is a ~14-fragment group. A pass therefore copies at most four
units, and a unit at most one merge's output per level of nesting: a group is what one merge wrote,
its inputs capped by the merge's byte cap and `maxMergeParts`. Its fragment count is the merge's day
span, plus any writer the router sealed early for size or residency — the router holds at most
`timebucket.MaxOpenWriters` (32) days open at once, which bounds memory, not fragments. The rounds
terminate because a unit asks for each block at most once per pass, and one answer serves every unit
needing that block. Termination is not a work bound: nothing caps the members, nesting levels or
outer groups the catalog adds to one pass (#751).

**A member no owner holds ends in a hole — only for the want it answers.** Evidence is per
target. A unit whose own answer satisfies its want — the exact part, a containing successor, or a
part held on this disk — concludes nothing from a missing member: it is a failure, the run reset, and
the want stays outstanding rather than becoming a hole over data that exists. A unit that needed the
group to answer its want gives the want the members' outcome instead: `WantAbsent` only when every
member it could not get came back absent, `WantIncomplete` when any came back incomplete, and a
failure when any fetch failed. A group completable nowhere therefore earns that want its hole over
`repair.HoleConfirmations` passes like any absent part, instead of an endless run of passes in which
the answering member comes back "satisfied" and resets the evidence. When no owner can realize the
group at all, the peers answer the want itself `WantAbsent` and the member rounds never start. A
member want names blocks, not a prefix, so the fetcher answers it from peer indexes only; a member on
a peer's disk but in no index is absent to it, which is why that absence only ever counts against a
want nothing else answers.

**The cap takes the least recently tried first** (`repair.State`), so wants that make no progress
cannot hold the four slots against the rest: with n outstanding, each is sent to peers at least once
every ⌈n/4⌉ passes. The order lives in memory and a restart starts over in prefix order; nothing
depends on it but fairness. One want can stay outstanding for good with its data present on a peer:
a member whose group must be complete, because this node still holds ancestry the group shares,
while a sibling is already a hole. Committing the member would duplicate the rows it shares with
that ancestor, and retiring the ancestor needs the whole group. Counting the hole as the missing
member would retire the ancestor anyway, and the rows the lost sibling held exist here only in that
ancestor, so a duplicate would become a loss. The want therefore stays visible in `WantedParts`,
fails each pass without earning evidence, and only needs diverged histories to arise.

Member targets are **never wants**: nothing about them reaches the index, so the obligation stays the
original want's and `Entries → Removed | Wanted` is untouched. That is what makes repair terminate: by the time
a want is serviced the data may exist only inside a merged successor, and chasing a prefix that no
longer exists anywhere would never converge. The local index is asked first, so a want this
engine's own merges already covered costs no network call at all — and then the local **disk**: a
want whose part still opens from this node's own backend is discharged without a peer
(`RepairStats.Local`). The index that recorded the want may be a peer's copy installed by a
backfill, which knows nothing of this disk; and holding is proven by opening the part, because
surviving objects under a prefix are not a readable part. Pending wants — those a load could not
commit — are serviced alongside the committed ones, since the repair commit is a commit.

The local index is asked **again at commit time**, not only before the network. `Satisfying` is
re-run over what the commit will hold — the live entries plus the parts opened earlier in the same
loop — so a want the commit already covers is skipped rather than opened. That is what separates the
two reasons an open can fail: objects that are present but unreadable are a transient failure and
the want stays for the next cycle (`RepairStats.Failed`), while a want another entry in this very
commit already contains is neither failed nor owed. Counting the second as a failure would report
repair as stuck at the moment it converged, and `RepairStats` is the only view an operator has of
that (`ADMIN.md`). Two wants answered by one merged successor produce exactly this shape whenever a
peer names each want's own prefix rather than the successor twice.

`Config.Repair` (`PartFetcher`) is the whole seam to the cluster: part identities in, the entries of
whatever parts were actually copied out. The engine never learns about peers, addresses or transport —
`cluster/partsync` supplies the implementation; a store without a cluster layer supplies one that
fetches nothing (see "A store without a cluster layer is its own complete owner set"); nil (a shared
backend where every replica reads the same objects, or a read-only store) makes repair a no-op. A `WantAbsent` outcome with a nil error
is definitive absence and leaves the want outstanding, counted in `RepairStats.Unsatisfiable`; an
error is transient and retried next cycle. The two are never merged: an unreachable peer is not
evidence that data is gone.
The seam's types are `backend/bucketindex`'s, aliased here and in `recordengine`, so the facade
hands both engines the same fetcher.

The seam takes the **whole cycle's wants in one call**, capped at `repair.FetchesPerCycle`, and gets
one result per want back; each member round above is one more call of the same shape. The cluster-side cost is per cycle, not per want — one read of each peer's
bucket index answers every want, and one copy of a merged successor discharges every want inside it
— so splitting the cycle into per-want calls would multiply both by the want count. Fetch
concurrency therefore belongs to the implementation, not to the engine.

Publishing a repaired part is the same swap a merge publishes — it is committed into `Entries`, and
the commit's want trim discharges every want it satisfies. A fetched **successor** also retires the
local parts it supersedes, because their rows are inside it and keeping both would count them
twice. A part whose objects arrived but will not open is rolled back to a failure together with the
rest of its unit, so the want stays.

**No count trims an outstanding want.** `bucketindex.MaxWants` (4096) is the horizon past which a
node owes more than part-by-part repair can converge on; the commit logs past it and keeps every
want. The horizon counts *parts gone from this node's disk*, not time away, and compaction holds the
live part set far below it: 35 live parts at 58 MiB of logical ingest, 85 at 234 MiB — one per
~1.67 MiB, four times the data giving 2.4 times the parts, since the ladder's top level is a day
bucket. 4096 wants therefore needs a shard of tens of TiB or years of retention. Absence does not
reach it from the other direction either. The wholesale adoption is `cluster/partsync`, which copies
the objects a superseding peer's current index names and installs that index; a returning node's
wants are what the mirror has not restored *yet*, bounded by that same live part set and cleared by
the next refresh, rather than a count that grows with how long it was away. Truncating the list
would break the one
invariant the read policy stands on — a part leaves `Entries` only into `Removed` or into `Wanted` —
and a want dropped that way is neither a hole nor a `LostParts` increment: the window it covered is
served short with nothing to say so. Refusing the commit instead would keep the invariant trivially
(the entries stay) but wedge the node — flush, merge and the repair commit that discharges wants all
go through the same commit — for the same index bytes, since a want costs what its entry did.

One cycle attempts at most `repair.FetchesPerCycle` (4) wants and holes, plus the members that
complete their groups, with the fetcher bounding the copies in flight (`cluster/partsync` runs 2). A
repair fetch copies a whole part, so an unbounded pass on a badly damaged node
would spend the maintenance cycle in the network and never compact; a shard needing more than a
handful of parts back is past what part-by-part repair is for. The *serving* side, where the real
budget belongs (see `cluster/ARCH.md`), is uncapped.

A pass is single-flight, gated by `repair.State` — its own gate, not `flushMu`. `MergeWith` is
callable concurrently (an operator's `Admin.MaintainNow` alongside the maintenance loop), and two
passes snapshotting the same wants copy the same part from a peer twice into one object prefix.
Only one of them commits — the winner's parts already carry the prefix — so the index stays right,
but the loser has paid for a network copy, counted it in `RepairStats.Fetched`, and, once the
winner's merge has retired the prefix it copied into, counts a `Failed` for a part that is fine.
`RepairStats` is the operator's only view of whether repair is progressing, so a counter that
inflates under concurrency misleads during exactly the incident it describes. The gate is repair's
own rather than a widened `flushMu` because the pass it covers is remote I/O: holding the flush
lock across a peer fetch would stall ingest for the length of a network copy. It is a buffered
channel rather than a mutex so a waiter honors the merge's context — a shutdown does not wait out
another pass's fetch. The second pass then observes the first pass's commit and finds nothing to do.

### An unrepairable want becomes a revocable hole

A want no owner can satisfy would otherwise stay outstanding forever, and the shard would be
permanently "not repaired" with no in-band way for an operator to accept the loss. So repair
acknowledges it: it commits `Entry{Hole: true}` at the lost part's identity, which discharges the
want and raises the index's monotone `LostParts` (`backend/ARCH.md`). Converting the want into a
*removal* instead would terminate just as cleanly and destroy the evidence — the part would become
indistinguishable from a deliberate deletion, which is the ambiguity wants exist to remove.

**Two independent conditions gate the acknowledgement, because a hole over live data is worse than
an outstanding want in every way that matters.** An outstanding want is visible and recoverable; a
hole over data that was never lost is neither.

1. **The peer set must be the shard's complete expected owner set.** `PartFetcher` answers with a
   `bucketindex.WantOutcome`, and only `WantAbsent` — every expected owner answered, none had it —
   is evidence. `WantIncomplete` means the peers asked were a strict subset: during a rolling
   restart the deregistered owner drops out of the ring, and the two reachable peers lacking the
   part says nothing about the third that holds it. The cluster layer decides this against the
   *configured* replication factor, not against whatever the ring currently returns, so a cluster
   permanently short of nodes never acknowledges a loss (`cluster/ARCH.md`).
2. **The conclusion must repeat over `repair.HoleConfirmations` (3) consecutive attempts.** One pass is a
   snapshot: a peer that is up, in the ring and has not finished loading its bucket index answers
   "no such part" truthfully and prematurely. Any other outcome — a fetch, an error, an incomplete
   owner set — resets the count. The evidence lives only in memory, so a restart forgets it and
   repair earns it again; the bias is deliberately toward leaving the want outstanding.

An error is never evidence at either gate: a peer that could not be reached says nothing about
whether the data exists.

**The hole is revocable and re-attempted.** Because the commit is not cross-replica atomic, an owner
can acknowledge a loss while a peer still holds the part. So every repair pass targets the holes as
well as the wants, and a hole is replaced by the part turning up — at its exact prefix, inside a
containing successor, or as a complete split group jointly covering it. Holes are held apart from `parts` (there is nothing to open) and re-read from
the index on load, so an acknowledgement survives a restart. `LostParts` does not fall when a hole
is revoked.

### A store without a cluster layer is its own complete owner set

With no peer to fetch from, a single-node want can never be satisfied, and without a hole it never
ends: every read reaching into it fails for the life of the shard (the read policy,
`cluster/ARCH.md`). So the store acknowledges the loss itself. The facade hands the engine a
`PartFetcher` (`soleOwnerRepairer`) that copies nothing and answers for an owner set of one. Both
gates above stand unchanged — `WantAbsent` only, over `repair.HoleConfirmations` consecutive passes, each
re-probing the backend — and so does the rule a want is minted by: absence is the backend saying the
part's manifest does not exist. Any other error is a failed attempt, and a manifest that is present
but will not open is a failure too, never absence.

**Absence is definitive because the backend is the only copy.** The cluster gate exists because a
peer may still hold the part; here nothing else can serve those bytes. What remains is whether
another *writer* shares the prefix and removed the part on purpose — merged it into a successor or
expired it — in a commit this engine has not rebased onto. In a supported deployment none does: a
non-clustered prefix has one writer, and the one supported co-tenant, a read-only handle, never
writes. The seam still re-reads the committed index
on every pass and counts absence only while that index states the loss — a want or a hole at the
prefix, not tombstoned, not contained in a committed part — so a rival's merge or expiry makes the
pass inconclusive (`WantIncomplete`) rather than a loss. A rival committing between the last pass and
the hole commit is not covered: the CAS retry lands the hole beside the rival's successor, the next
commit revokes it, and `LostParts` over-counts by one — only in a deployment that is already
unsupported.

**A read-only store never concludes.** Acknowledging a loss is an index commit, so its seam is nil.
It keeps the pending want its load found and the read policy fails reads overlapping it: it neither
answers short nor writes.


## Read path

`Fetch` resolves matchers over the index, then merges each series' head buffer ∪ every part by
timestamp — **one series per `Next`**, so a consumer that folds and releases each batch never holds
more than one series' samples, whatever the matched count.

The plan (acquired parts, decode reservation, head snapshots) and the fetch's span, profile and metrics
span the whole iteration, settled by `Close` — **which the caller owes even when it stops early**. What
stays O(matched series) is the plan: one identity per matched series, plus head and mid-flush
snapshots, copied under the lock because a concurrent flush moves a series' buffer into a part the plan
did not acquire.

Layered optimizations, each opt-in:

**Series index sidecar** (`{prefix}/sidx`) — sorted distinct SeriesIDs and run-start rows.
Sparse candidate sets use binary searches; dense sets use linear intersection. Large indexes
retain one fence ID per 256 entries. Default and dense lookups read 1,024-entry (20-KiB) pages;
memoized plans with fewer than `part series / 1,024` candidates read 256-entry (5-KiB) pages.
The choice is per call; coarse searches inspect every fourth fence. A page includes the next
entry to bound a run crossing its end. Pages share the backend's byte-bounded cache.
Full CRC validation occurs at open using an uncached read on durable range-capable backends.
Large paged indexes then retain only fences: the first lookup reads its selected leaf page.
Opening a write-only part pins neither the full validation view nor a whole-object cache entry.

Fine-page plans memoize both matching and missing IDs, so collection needs no second index read.
Decode planning walks selected IDs in order and reuses the current index page with a per-part cursor.
Fine and coarse cache keys can overlap and remain resident together; both consume the same byte
budget, and a cached coarse page does not automatically satisfy a fine-page request.

A missing or corrupt sidecar rebuilds the resident index from the series column in a legacy part.
Shared-series outputs omit that column and bind the primary SIDX checksum to the part manifest.
Singleton parts use SIDX v2 and address each row by the ordinal of its sorted 128-bit ID. A mixed
part may use SIDX v3 when that representation is smaller than the flat 32-bit offsets. Its
256-entry pages keep full IDs and encode row ranges as singleton runs, a constant length, up to 16
sparse exceptions, or bit-packed starts. Native backends read one page per lookup and stream ID
scans. The manifest's packed-offset column flag fences older readers before they open the sidecar.
Merges whose input row total exceeds the 32-bit range use the legacy writer. Backends without
native ranged reads retain the whole-object path.

SMAX pages use exact millisecond deltas from a nanosecond base when every delta is divisible by a
millisecond and scaling reduces the entry width. Other pages retain nanosecond deltas. Manifest
version 7 fences readers without the scaled SMAX decoder. Version 5 and earlier parts remain readable.

**Block slicing + decode cache** (`Config.DecodeCacheBytes`) — column blocks are sliced from a
byte-bounded sharded LRU keyed by `(part, column, block)` and added to the merge as **views**, never
materializing a decoded part. Entries are immutable and refcounted, released per series after copy-out;
an evicted, unpinned buffer recirculates through a bounded freelist, cutting miss-path allocation
without enlarging the resident set. Cache-off, or constant/unblocked columns, decodes per fetch,
series-skipped to the blocks the matched row ranges touch. With the cache on a fetch also prefetches
the parts it will touch.

Each block reader owns one numeric pin per `(block, column)`, kept sorted in its existing pin
slice. A scan borrows an already-owned pin before consulting the shared cache, including private
or evicted prefetch blocks. This prevents prefetch and scan from retaining two decoded copies
against a reservation for one; decoder metadata pins remain separate. No lookup map is retained.

Key/LRU shards share atomic byte credits, so a large decoder prototype can still use the whole
cache allowance. Insertion reserves credits before locking its shard; a trim coordinator evicts
one shard entry at a time and prevents newer misses from stealing freed credits. Pending unlinked
reservations cannot block trimming indefinitely: the new block stays uncached when none can be
evicted. Duplicate insertion refunds its reservation. Prefix eviction visits every shard; all
shards retain one shared pair of numeric freelists and one inflight-fetch counter.

The same byte budget caches immutable decoder prototypes, including their validated directories,
under a separate per-column key. Every operation clones fresh frame state and binds its own context;
the cached prototype retains no request context or frame scratch. Metadata entries remain pinned
until their readers finish, including after byte-budget eviction, and retire with their part prefix.
Parsed directories therefore share the decode-cache ceiling rather than accumulating per part
outside that budget. Cache hits/misses include metadata opens as well as decoded blocks.

Metric numeric columns pack codec streams into compression frames of at least 8 KiB. A selective
host query needs few granules in each part, so large frames amplify its reads and decompression
scratch. The packing is recorded in the directory and old frame sizes remain readable. Granule
size still controls numeric decode and cache entries; frame size controls compressed reads.

When a decode budget is configured, planning retains each block-sliced part's positive row ranges
with their positions in the plan's sorted selected IDs. Prefetch and scanning share that immutable
query-local result, including absent IDs, rather than repeating the on-disk index searches. Position
array capacity is charged to the decode reservation; parts without a memo use their ordinary index.

Every part decode enters through one seam (`Engine.decodeOf`), which owns the whole-part convention:
`nil` row ranges mean *decode the whole part* and resolve to a whole-column decode there, above both
the cached and uncached implementations. A block-selecting implementation must never see `nil` — it
returns part-sized buffers with only the selected blocks written, so an empty block set yields buffers
the caller reads as data (a pooled buffer then surfaces its previous occupant's rows). Non-nil ranges
carry the same contract in the other direction: rows outside the selected blocks are undefined, and a
caller reads only its matched series' rows.

**Granule time pruning** — block boundaries align with the part's marks granules, so the marks index
already carries each block's `[MinKey, MaxKey]` sample times (`block/ARCH.md`). A block-sliced fetch
drops blocks that cannot intersect the window before reading them, and sizes the decode reservation
over the survivors. Rows are `(series, ts)`-sorted, so granule bounds are not monotonic across a part,
but they are inside one series' row range — where the test applies. Without it a narrow window costs a
full part scan, a long series being decoded whole and discarded row by row. Derived and advisory —
absent, corrupt or mismatched marks prune nothing.

Newly streamed flush and merge parts hand their writer's immutable bounds to the shared decoded
cache before publication. Bounds consume capacity plus entry overhead from the existing byte
budget; a handoff larger than one sixteenth of it is skipped. They are never pooled or mutated,
so readers' slice references remain valid after eviction. Reopened or evicted bounds use the
existing lazy marks reader. Decode hit/miss counters remain about numeric blocks and decoder
prototypes; item and byte totals include handed-off bounds.

Per-shard bounds LRUs protect up to one sixteenth of the shared cache from numeric churn.
This is eviction priority, not a partition: a large decoder can displace bounds and consume the
whole budget. Prefix retirement evicts both lists; pending reservations still use the same credits.

**Recent tier** (`Config.RecentWindow`) — mirrors the most recent flush window in RAM across flushes,
so a query inside the window acquires no part at all; overlap is deduped by the freshest-wins merge
(the tier holds raw samples, which never fold into each other). A merge that rolls a range up trims
the tier below its cutoff, since the parts it mirrors no longer hold those samples raw.

The tier is one of three in-memory sample sources — recent tier, mid-flush detached buffers, head —
and every read path enumerates them through `enginePlan.memSources`, never by naming the maps. That
is an invariant, not a convenience: a plan inside the tier's window holds *no parts*, so a path that
enumerates the tiers by hand does not merely miss the tier, it sees nothing at all. The aggregate
folds, the pushdown-safety spans and the step-grid sizing all read the same accessor as the merge.

**Buffer recycling** (`Request.Recycle` + `Batch.Release`) — default-off. Result buffers come from a
GC-stable doubly-bounded freelist, not `sync.Pool`, which empties at every GC and lost the capacity
under allocation-driven collections.

### Decode-memory budget (`Config.DecodeMemoryBytes`)

A shared byte semaphore over in-flight decoded column bytes, bounding the query-concurrency RSS cliff.
Reserved once per *fetch* off the lock — never incrementally per part, so two queries cannot deadlock
holding partial reservations — with a fetch larger than the whole budget admitted alone. The facade
builds one budget for all tenants, so the cap is process-wide.

**Per-fetch is only deadlock-free while a caller keeps one fetch open at a time.** True of a
drain-then-close consumer, false of a streaming one holding several iterators across an evaluation:
there the second acquire is hold-and-wait against the query's own reservation, and admit-alone cannot
fire, `used` being non-zero precisely because this query holds it.

**`Request.Scope`** (a `fetch.Scope`) names the logical query — the read-side analogue of Prometheus'
`Storage.Querier`, one per request, passed on every read under it. Its first read blocks as usual;
while it holds, later reads sharing the scope are charged without queueing. Accounting stays exact,
only the waiting is skipped, so such a query may overshoot the ceiling by its own later estimates — the
same latitude a single over-budget read has. A nil scope is unchanged; `fetch.WithScope` installs one
on the request context where a call path cannot thread it through every `Request`.

**A scope is an optimization, never a correctness requirement.** The library cannot verify "one fetch
at a time", so the wait is bounded twice and a missing scope costs latency and memory, never liveness:

- **Cancellable.** Admission takes the fetch's `ctx`; a done context aborts and reserves nothing, so a
  deadline or disconnect always recovers the goroutine and an unscoped hold-and-wait degrades to one
  failed query, not a wedged engine. `Fetch`/`Count`/`Aggregate*` can therefore fail before reading
  anything, releasing the plan on that path.
- **Force-admitted.** A queue head starved for `DefaultDecodeBudgetForceAfter` goes over the ceiling,
  counted and logged (`ADMIN.md`). The ceiling is already soft, so trading an RSS overshoot for
  liveness is the same trade.
- **FIFO with hand-off** — the releaser reserves on the waiter's behalf before waking it, since a
  cancellable waiter must not have to hand a turn back and a barging arrival must not starve a large
  query. `used == 0` still admits unconditionally.

## Count and series enumeration

`CountGrid` resolves identity once for all left-open, right-closed windows. Head, frozen and recent
timestamps become compact per-series presence intervals under the read lock. A part wholly in the
windows' common intersection proves every step from its series index, before any numeric reader
or decode admission is needed. Remaining series use part-bound proofs followed by timestamp-only
block reads; older unframed timestamps use the same timestamp-only whole-column fallback as Count.
Duplicates and sampling weights do not multiply presence. One reusable bitset feeds per-group
difference arrays; there is no matched-series by step matrix. Admission includes snapshot metadata,
group outputs and the timestamp decode estimate; head snapshots precede admission as in Fetch.

An existence plan stops once every selected ID is proven present. When its in-memory flags already
cover the selection, Count and CountBy skip part-reader setup and decode admission entirely; a
part scan stops as soon as it completes the proof. Continuing after that point cannot change the
answer and needlessly loads older indexes into the backend cache.

`Count`/`CountBy`/`Series` share one **existence plan**: matched ids from the head index, which
outlives a flush, and in-window existence from the live buffers. No batch, no value column, no label
projection. They differ in what they ask of the parts:

| call | parts contribute by | decode |
|---|---|---|
| `Count`/`CountBy`, exact | sorted intersection, or timestamp-block existence at a window edge | selected ts blocks only |
| `Series`, series-only | the matched ids the part's series index holds | never |

Count's edge checks use timestamp-only block readers, independent of value-column framing or a
constant value, and keep one uncached timestamp block when the decode cache is disabled. The
cached path pins block views and releases them between series; no sparse full-part array is built.
Admission charges the selected timestamp blocks, with no result-copy term, and charges nothing for
fully covered parts answered by the index. Legacy unframed timestamps retain the whole-column
fallback and its corresponding reservation; their decode scratch returns to the pool after the
existence check. The same lifetime rules apply to grouped counts.

The intersection applies to a part fully inside the window. `Series` therefore costs matched
cardinality alone, not the window's depth, and its window filter is **part-granular**: a series in an
overlapping part is listed even if its samples sit just outside — the granularity `recordengine.Series`
and Prometheus' label endpoints also have. It is the primitive the metrics label endpoints need, whose
fetch-based answer would decode and discard every sample of every match.

## Label metadata

`LabelNames`/`LabelValues` answer from the index, not from series. With no matchers the walk is over
the postings' (name → values) map, O(distinct values), materializing no identity; with matchers it
narrows to the matched ids and reads only the requested name off each identity.

The head's series index is **all-time**: it outlives flushes, and retention prunes samples and parts
but never identities, so the index alone would keep offering labels of series whose data is long gone.
Every value is therefore **liveness-probed** — an in-window in-memory sample, or membership in a part
overlapping the window — stopping at the first live series, so a live value costs one probe rather than
a scan of its postings list. Part indexes are warmed before the engine lock is taken, keeping the probe
I/O-free under it.

## Aggregate pushdown

`AggregateRange`/`AggregateStep` return per-series count/sum/min/max (→avg) over a window or a
step-aligned grid. With `Config.AggregateStats` each part writes a small stats sidecar
(`{prefix}/stats`), and a range **fully covering** a part folds it without decoding the value column.

**Count and sum are weighted by the lossy-sampling scale factor**, so a sampled tenant's aggregate
estimates the originals rather than the rows that survived; min/max are not, an extremum being
independent of multiplicity. `SeriesAgg.Count` is therefore a float (Σw) and carries `Rows`, the
unweighted row count, beside it — an operator asking how much data is behind a number wants Rows,
a query asking how many events happened wants Count. Rows is also the aggregate's emptiness test:
the sliding-window accumulator adds and subtracts entries as windows move, and only an integer
survives that exactly, where a float count could leave an epsilon behind and report a window the
data has already left.

The stats sidecar stays integral because **both writers gate it on the part having
no weight column**: every weight in a sidecar is 1, so Count equals Rows there, and a sampled part
has no sidecar and takes the weighted decode path.

Taken only when provably exact: in-window parts fully covered *and* pairwise time-disjoint, else it
falls back to decode+merge, which dedups within and across sorted runs. The current stats sidecar
marker guarantees duplicate-safe totals. Streamed parts with duplicate timestamps omit stats, and
readers decode sample columns when older sidecars or unverified inline totals are present. Each in-memory source is a span of its own in that
disjointness test, not one merged span: the recent tier holds already-flushed samples that a
re-append duplicates into the head, and merging the spans would hide that from the test while the raw
fetch went on deduping it. Derived, so absent or corrupt means decode. In cluster mode
it survives the network — each owner aggregates locally and ships per-series identity plus buckets, so
only aggregates cross the wire.

Shared disk queries check coverage and bucket boundaries before reading statistics. STA3 stores
sum, min and max in SIDX order and takes the exact count from the run length. A checksummed
directory binds the page CRCs to the manifest and SIDX. A selective read checks only the pages
it uses (256 series each). Older sidecars use whole-object validation. An absent summary or a
part spanning buckets uses the fetch plan's block readers
or per-part decode memo. This keeps the reads within the same reservation as a normal fetch.

**The rejection is reported, not just taken.** `aggPushdownCheck` returns a reason and the number of
sources that tripped it, on every aggregate span. The three causes — query shape, store layout,
boundary mismatch — are unrelated and need separating; `ADMIN.md` reads them operationally.

**Trade-off worth knowing about.** A whole-part stat is exact only for a part lying entirely inside the
query range, so eligibility falls as parts grow: compaction — otherwise strictly good, giving fewer
parts, less per-part overhead and better compression — works against this pushdown. 71 small parts give
a 6h dashboard window many parts it wholly contains; the same data compacted to 3 gives it none, and
every such query drops to decoding every sample. The engine deliberately does not arbitrate: a merge
policy keeping parts small enough for a *particular* window would guess at the query mix and give up
the compaction wins for every other read. Reporting the reason instead lets an operator weigh it.

**Buckets accumulate in a `stepGrid`,** allocated once per call and reused across every series in it: a
dense array indexed by arithmetic on the timestamp, so filling costs no hashing and draining no sort of
aggregate structs. It spans the plan's *data* — parts' ranges ∪ the in-memory sources' span, clipped
to the request — not the request, routinely unbounded on one side. A grid too wide to index densely,
a fine step over a long span, falls back to a map sized by the samples.

### Overlapping windows

`AggregateWindow`/`AggregateWindowNamed` answer the *overlapping* range-vector shape: one aggregate per
step-aligned evaluation timestamp `t` over the half-open window `(t-W, t]`, where `W` may be many steps
wide — a 1h range at a 5m step is a 12× overlap. Cost stays proportional to the data in the request,
not to the overlap factor:

1. Samples fold **once** into disjoint fine buckets on the same `stepGrid`, so the sidecar pushdown
   still applies and a part inside one fine bucket never decodes.
2. A **sliding accumulator** walks each series' buckets once, adding the bucket entering a window and
   subtracting the one leaving.

Count and sum slide by arithmetic. An extremum cannot be subtracted back out — dropping the current
minimum would force a rescan — so min/max ride **monotonic deques** of entry indices: an arrival pops
every tail entry it dominates, such an entry being no better *and* expiring no later, leaving the front
as the answer, each entry pushed and popped once for O(1) amortized steps.

**The fine grid is left-open** (`(b, b+step]`, unlike `AggregateStep`'s `[b, b+step)`), the only
convention a half-open window edge never splits. The decomposition is exact only when `W` is a multiple
of the step; otherwise an edge falls inside a bucket and the call slides over merged raw samples.

**The grid is anchored.** `WindowSpec.Anchor` names a timestamp on it and windows end at
`Anchor + k*Step`. An evaluation grid belongs to the query, not the clock — PromQL anchors at the
query's start, a multiple of the step only by coincidence — so the fine buckets are phased to match, a
window edge never falling inside one. The zero value is the absolute grid.

Both forms drain one internal `iter.Seq2`, so only one series' windows are resident rather than
series × steps. That also shapes the instrumentation: decode and fold alternate per series, so they are
accumulated durations on one span plus a planning child span, not sub-spans (`ADMIN.md`).

## Cluster surface

| call | contract |
|---|---|
| `ApplyPrimary(walBytes)` | the shard's single authoritative accept/reject decision, logged to the WAL |
| `ApplyReplicated` | applies a payload verbatim, like WAL replay |
| `RefreshReplica` | reloads parts from the store and trims the head against each series' own flushed watermark |

`ApplyPrimary` OOO-checks and admission-checks each sample, returning the accepted set re-framed plus a
per-reason reject breakdown. The accepted frames are encoded from the staged batch, so a sample routed
to an overflow series replicates under that series, and every series in them carries its identity
record: a replica that joined or restarted since the series' last write does not hold it, and would
drop samples without it. A payload that fails to decode or to log applies nothing, not its valid
prefix. When the writer gate is busy, a bounded pool decodes primary payloads concurrently and
resolves their historical series in batches. The lock still orders admission, WAL and head
publication. An idle writer decodes directly without keeping a second copy of the batch.

**The replica trim watermark is per series, never one figure across the head.** A series absent from
every part keeps its whole head, and a series present keeps every sample past *its own* newest flushed
timestamp — the part set's newest time belongs to whichever series flushed last and says nothing about
the durability of any other. Trimming against it deletes late samples that are legal under their own
out-of-order bound and durable nowhere yet: invisible on replica reads until the owner's next flush,
and lost outright if the replica is promoted first.

Those watermarks come from the parts, since nothing per series is recorded in the bucket index. Flush
and merge both write them beside the part as the `{prefix}/smax` sidecar (`internal/watermark`: magic,
uvarint count, then `(u128 id, i64 max)` big-endian per series, trailing CRC32C), so a cold replica —
or one that has just mirrored a part with `cluster/partsync` — resolves them without touching the
timestamp column at all. A part written before the sidecar existed, or one whose sidecar is corrupt or
does not cover its series, falls back to decoding the column; absence is not an error. Either way the
result is held on the part handle at ~24 bytes per series, on top of the 20 the resident index costs.

**A merge never lowers a series' watermark.** The sidecar records the newest timestamp a part *covers*,
not the newest it stores: a rollup representative sits at or before the samples it replaced (First,
Min and Max pick an earlier sample, Sum/Avg/Count the bucket start), and a watermark read off the
timestamps would leave a replica that refreshes after the rollup holding raw samples the part already
accounts for — extra rows on replica reads, re-flushed on promotion. So a merge takes each bucket's
newest source timestamp, and each series' last output run also takes the largest watermark its source
parts recorded, since a re-rolled representative no longer shows what it covered. The decode fallback
reads timestamps only, so it can land lower — never higher — than the sidecar, which keeps a replica's
head rather than trimming what is not durable. Part `minTime`/`maxTime` still bound the stored
timestamps, since pruning must cover the representatives.

Disk-indexed replica trim proves exact timestamp, value and scale-factor equality before dropping
head samples. Within one refresh, it walks sorted IDs when their scratch fits, retaining a bounded
set of column readers, parsed directories, SIDX pages and decoded granules. Concurrent refreshes
share the active trim. A caller that observes a newer catalog runs another refresh.

**A reloaded index reuses the part handles the engine already holds** (`loadPartsLocked`) when the
handle already carries everything its entry records — time bounds, block identity, claim, level — and
has no identity pending (`part.matchesEntry`). Reopening throws away the watermarks, the paged series
index, the stats and granule sidecars and the registered identities, which a replica's maintenance
tick would then rebuild every tick over the whole part set. A replica's entries do not change between
ticks, so reuse is the steady state. The part's identity object is registered once per handle for the
same reason: it is immutable, and the identity prune only ever drops identities no live part holds.
Over four parts of 50 series × 500 samples on the memory backend this is a refresh at 9.7 µs and 5.3 KB
allocated instead of 653 µs and 943 KB.

**A published part is never written.** `PartsDetailed`, the merge selector and every fetch plan read
a part's time bounds after releasing the engine lock: the merge selector from a copy-on-write
snapshot, a fetch after `acquire()` (`Count`'s `activeFlags`, the aggregate pushdown's time-span
checks). `MergeShape` reads the same kind of snapshot but only the part's immutable size. A reload whose entry disagrees with the handle therefore opens a fresh handle
rather than updating the old one in place. A shallow copy is not an option, because the handle holds a
`sync.Once` and atomics. The rare changed entry costs one open.

Block identities are stamped only after their CAS succeeds. A flush with an unconfirmed commit
keeps its handle pending. Merge planning first retries pending publication and selects only
committed handles, so concurrent flush publication cannot change its source block metadata.
Reload replaces changed handles instead of mutating published ones.
Reuse cannot skip noticing that a part's objects have gone away, which is what turns a lost part into
a want. A reused handle is probed with `block.PartPresent` — the manifest, the commit point of a part
write — so a refresh pays one small object per part instead of reopening it.

**The primary logs the accepted set** — the frames it already built to replicate, written to the WAL
verbatim (`wal.WriteFrames`). That is what makes the quorum's "one durable copy at the primary" true:
without it a restarted node recovers only flushed parts and then answers as a ring owner, serving
everything written since its last flush as absent. `ApplyReplicated` does **not** log: a secondary
neither flushes nor checkpoints, so its log would grow without bound: its head is memory-resident,
recovered by catching up rather than by replay.

RF=1 metric primaries have no replication recipient. They avoid constructing the outgoing
payload and keep the normal accepted-set WAL write when logging is enabled.

Disk-backed metric replicas decode ordinary-size batches in bounded preparation
slots outside the writer gate. Application preloads distinct descriptor IDs
together against the current catalog and makes the batch visible after staging.
Oversized batches and requests without a preparation slot use ordered replay.
A sample with no descriptor in the batch or the current head fails the batch.

`Engine.TryFetch` uses the same plan and iterator as `Fetch`, with nonblocking decode admission.
A new owner respects the FIFO queue and returns `fetch.ErrDecodeBusy` rather than waiting or
force-admitting; a failed attempt releases its part references and charges nothing. Scope admission
also uses a try-lock, since another first read may be waiting while holding that scope's lock.
Already-owned scopes retain their ordinary charged growth, and an oversized read may still run alone.
The facade forwards this capability only through its read-budget/observability seed wrapper;
routing, fan-out, gap and scale wrappers conservatively return `fetch.ErrTryUnsupported`.

## Opt-in grouped metric values

Ordinary numeric merges skip compression trials for float groups of up to 32 rows. A
shared-series merge of singleton-only parts uses codec-only framing up to an estimated
1 Mi rows per output. Larger or denser merges use the compression ladder. Explicit cold
recompression keeps trial selection and the configured compressor policy.

A series with two to four rows per input and at most 64 rows total uses the bounded decoded
path. One float stream replaces the short fragments, with the same timestamp and duplicate
rules. Longer runs retain the encoded copy path.

`Config.MetricFloatGroups` groups values by canonical series ID inside the existing fixed-row
blocks. Flush and ordinary merge outputs use the same streaming encoder; buffered merge columns
also pass through it without allocating another part-wide group index.

Explicit lossy precision policies retain their existing encoding path. The writer option does not
force rewrites; readers handle both encodings in one catalog. Identities, SIDX, durability watermarks,
WAL frames and catalog publication retain their existing formats and ownership rules.

## Opt-in per-series chunks

`MetricSeriesChunks` ends numeric groups when the canonical series ID changes. It enables grouped
lossless values and preserves explicit precision policies. Parts retain their own identities,
series index and coverage watermarks, so replication and repair transfer self-contained objects.

Every selected series range must begin and end on chunk boundaries. Nonconstant numeric columns
must agree on selected chunk spans, including when their decoded data is cached. Constant values
and weights are synthesized for the actual timestamp chunk span.

A query reserves directory discovery, decoder state, selected samples and chunk pin/list overhead
in one admission before opening directories. Timestamp-only counts use the timestamp stream bounds.
Constant-timestamp parts with one row per series use numeric chunk offsets and synthesize timestamps
for the selected chunks. Parts whose constant timestamps have ties within a series retain the
whole-part fallback to preserve tie grouping.

Chunk directories are held by queries or the byte-bounded metadata cache. Short chunk buffers use
exact capacities; numeric cache charges include capacity and an entry/LRU/map allowance. Queries
prune through inline timestamp bounds without loading or permanently retaining variable marks.

Chunk readers pin immutable directory prototypes in fixed column slots for geometry checks, even on
warm numeric hits. Mutable decoder and frame-read state are cloned only when a numeric block misses;
metadata eviction cannot invalidate a pinned directory, and each clone uses the current read context.
Directory loads coalesce by part and column; completion transfers one pin per waiting caller, even
when the result exceeds the cache budget. Waiters cancel independently and retry canceled leaders.
Directory entries use a distinct LRU protected up to half the existing decoded-cache budget. They
may borrow idle capacity; sample insertions reclaim that excess before evicting sample blocks.

Each cache shard indexes part prefixes once, with compact (column, block) keys in each part map.
Entries carry their own LRU links; prefix eviction visits the same index used by lookups. Numeric
cache charges include entry size and map slack, and pins retain evicted buffers until readers finish.

## Retention observability

Each authorized merge request records its cutoff and attribution as one tenure-scoped snapshot,
including when cleanup later defers or fails. Stats zero that snapshot when its claim is absent or
its term changed. This is requested policy, not a claim that physical cleanup completed.

Confirmed publication counts whole-part expiry drops and merges rewriting retention straddlers.
Drop bytes use the existing recorded stored-byte estimate, excluding unrecorded sidecars; retirement
may precede physical deletion while readers hold pins. Failed and unconfirmed commits count nothing.

## Retention admission

Optional append timestamp floors are numeric (`MinTimestamp`, `EnforceMinTimestamp`) and are
checked before identity admission and WAL staging. Floor presence is explicit, so zero and negative
cutoffs remain valid. Retention policy and wall-clock resolution belong to the facade; replay and
replica application trust the already accepted payload instead of reapplying a moving cutoff.

## Aggregate window validation

`WindowSpec.Validate` rejects nonpositive overlapping-window steps before planning or empty-range
shortcuts. Disjoint step aggregates retain their step<=0 whole-range convention.

Streaming metric flushes and merges keep separate operation-owned build scratch. Merge output
finalization is sequential across router writers, so one workspace serves those outputs; its retained
capacity is charged to the router's held bytes. Flush scratch is charged to the builder's base bytes.
Published raw marks remain owned by their original writer and are never recycled with build scratch.

Disk-series merges whose sources all have immutable indexes record source/output reference pairs
alongside checked output identities. Finalization remaps and merges source postings directly; mixed
legacy inputs retain label-based construction. Output mappings follow each time-bucket writer, so
retention, size splitting and overlapping series preserve the output's own canonical reference order.

## Sparse head chunks

`MetricSeriesChunks` packs up to 32 adjacent one-point series into each numeric chunk during
flush and after merge deduplication, retention, and rollup. It preserves individual
groups for longer series and starts a new sparse chunk when its signed timestamp span would
overflow. The shared manifest flag covers all nonconstant numeric columns, with matching row
geometry and CRC-protected frames.

SIDX still selects the exact series row slice. Readers bound partial-chunk reads to a singleton
in a marked chunk and reserve for all rows of touched chunks. Merge uses its decoded path for
partial chunks. An older reader reports the unknown manifest flag as an unsupported version,
which fences the load without opening a repair hole.

## Separate series table

`SeparateSeries` is a fresh-catalog layout requiring `DiskSeries` and
`MetricSeriesChunks`. Immutable `s-<partid>` runs hold canonical descriptors and typed postings;
numeric parts carry SIDX, coverage watermarks and aggregate statistics, with a manifest-bound
`series-ref` marker instead of identities/postings. Numeric compaction never rebuilds descriptors.

Standalone and shared-backend descriptor publication can opt into `MetricSeriesReferences`. The catalog CAS
assigns each unbound run a contiguous range in canonical ID order. A conflict retries above the
winner's high-water mark. The range count must match the immutable descriptor run on reopen.
The next owner loads the same catalog before its term CAS, preserving both assignments and the mark.
Private owners allocate only for newly published roots. Each range is scoped to its tenure so a
stale promotion can reuse numeric coordinates safely. Mirroring and repair preserve each root's
original allocation and keep its dictionary readable through retirement.
An indexed part uses compact SIDX if committed descriptor dictionaries cover its output and
the bindings save space. A multi-dictionary part requires disjoint reference ranges and keeps
canonical row order. The checksum binds the dictionaries to the manifest. Lookups translate only
the requested page. Compaction compares canonical IDs across formats.
An assigned-ID sample index stores the stable ID directly in each entry. Its ordering
permits binary search on the encoded page without consulting a descriptor dictionary.
The part manifest distinguishes this index from dictionary-scoped references.
Selective queries retain descriptor ordinals in the plan and use them directly when the sample
part binds the same immutable dictionary. A different dictionary resolves the canonical ID again.
Fresh identities and overlapping dictionary ranges can use full IDs. A standalone engine with packed
WAL enabled may also use 64-bit references for singleton blocks wholly covered by one cached
descriptor run. The catalog capability must be committed before writing those frames.
Clustered writers can send a compact replica batch for returning singleton series that share a
committed dictionary. The receiver resolves and validates the whole batch before staging samples.
Assigned primary WAL segments log a registration before the first samples for a series in that
segment. The replica payload carries its own registrations. RF=1 can write the local sample frames
without building the replica payload.

Standalone assigned-ID writes can prepare historical dictionary probes before writer admission.
A small reusable descriptor window checks head membership before copying a candidate into the batch.
A bounded queue sorts ready probes by fingerprint for each pinned immutable snapshot so nearby
IDs reuse the same cursor and decoded page. Admission keeps request order within each batch and
resolves the current head binding and watermark under the writer gate. A changed snapshot
invalidates prepared history.
A byte-bounded cache retains exact template-backed descriptors and assigned IDs after a verified
dictionary hit. Its reusable lookup map shares fixed attributes and evicts whole descriptor
generations so their interned values can be released. Positive bindings survive append-only
descriptor publication and full-union compaction. Catalog replacement starts a new lineage. A binding hit still needs the current
head and timestamp admission checks.

Flush planning checks descriptors by bounded series-ID ranges before launching parallel numeric
builders. Native descriptor builders borrow the pinned series view and spill sorted postings from
oversized batches. Native preflight can grow the builder past the soft spill threshold within
its workspace target using the existing descriptor grant or a nonblocking shared-pool reservation.
A refused request spills the admitted builder. If an enlarged spill outgrows the final cursor grant,
private spills are discarded and the batch retries at the original threshold.
Initial spills and bounded fan-in reductions carry only postings with local
ordinals. The final run encodes the IDs and descriptors once from the frozen view. A metadata writer serializes final bindings after
workspace admission and retries if a sibling changed the descriptor snapshot. Two frozen
generations may build concurrently. In standalone mode the commit owner seals and swaps after a
generation-specific gate drains prepared tails. The lifecycle gate stays shared across the seal.
Publication and WAL coverage advance in generation order. A confirmed standalone catalog commit
hands sample visibility to immutable parts and frees the frozen slot. One retiring identity view
remains charged while a shard-local worker warms historical watermarks. Admission consults it
before the historical cache until the worker finishes and the coordinator can publish again.
Assigned standalone catalogs use this handoff with their full-width watermarks too.

A standalone writer with fixed two-generation rotation can freeze sample arenas and their ordinal
lists while the active head keeps the registry, postings and watermarks. Assigned IDs enable
retention by default within the resident head target after reserving two sample rotation targets.
The configured retained registry allowance can lower that limit. Builds use
immutable views of the selected identities. Registry bytes count against resident admission and
new registry growth counts toward rotation. At the registry cap, the normal whole-registry
rotation retires the accumulated identities and leaves room for churn. A captured view's backing
capacity is charged while frozen because live growth can replace its arrays.

Writes can use an in-memory descriptor before its descriptor part is ready. WAL entries carry the
descriptor until a confirmed catalog publication proves that the identity is associated with a
recoverable root. Publication still requires both numeric and descriptor objects, then advances
the WAL checkpoint. A retained registry only applies catalog proof bits while it owns the same
ordinals and the descriptor lineage is current.

Every replayable assigned sample resolves to one exact binding through an earlier replayable WAL
registration or the committed catalog. The catalog feature for assigned WAL reuse must land before
the writer can omit registrations using these proofs. Replay restores a missing ID from the
published directory and rejects missing or conflicting descriptors. The writer uses the existing
resolution result or a confirmed registry proof. Descriptors in a staged or ambiguously published
root alone cannot authorize an omission.

An uncheckpointed registration covers healthy segment rotations within one WAL epoch. Its
registry-slot proof is published only after append success. Sealing, a writer term change, or
an uncertain WAL operation invalidates the scope. Earlier epochs can be skipped by replay even
when their files are still present. A later epoch therefore needs its own registration or
confirmed catalog coverage.

A configured standalone rotation target bounds the active generation independently of
the resident ceiling. Producers can fill the active generation while a frozen build owns
the previous one. Prepared batches hold their generation leases through acknowledgement
and use a bounded atomic handoff to the WAL group owner. Publication still uses the
engine state lock. With enough combined workspace, numeric builders can finish private
outputs while descriptor preflight runs. They bind shared roots only after preflight
succeeds. Catalog publication keeps the same generation order and WAL coverage checks.


With a fixed rotation target, prepared writes for returning IDs append a numeric slot and
keep the canonical descriptor bytes for matching and recovery. This head row needs
no compact label registry insertion or eager postings. Head matching scans encoded rows with reusable scratch and keeps typed, repeated-label
and absent-label semantics.
Numeric planning and sorting use the same local ordinal space for both row layouts.
Descriptor builders can copy the retained canonical bytes if a shared descriptor is missing.
Catalog v11 fences older readers before fixed-rotation writes can use ordinal numeric
sidecars or WAL references. Coverage and optional stats stream to their final objects with
checksummed, manifest-bound SIDX ordinals. Legacy v9 and v10 coverage remains readable.
The engine can omit the first sample's full descriptor only when its exact ID was seen in
a confirmed published generation. Replay resolves the descriptor from published roots
and fails if it is unavailable. New IDs retain self-contained registrations.

Reopen validation walks numeric IDs in SIDX order. It reads watermarks at the current ordinal
through a bounded cursor and marks verified entries with one bit per ordinal across descriptor
roots.

Packed WAL blocks require a confirmed v12 catalog capability before the writer emits them.
Older readers reject v12 before replay because unknown WAL record tags otherwise get skipped.
The capability survives later catalog publications and remains readable with packing disabled.
The standalone writer packs consecutive unweighted singleton references while preparing the batch.
The commit owner retains the same WAL append, publication, and acknowledgment ordering.

Catalog v9 names metadata roots independently of sample entries and publishes their union with
numeric parts and the WAL checkpoint in one CAS. Runs sync before publication; failed commits
retain pending roots through retries and reloads. A missing or invalid root fences loading.
Part bindings acquire immutable operation snapshots under a short mutex; confirmed catalog
publication advances bindings only across retirements; ordinary flushes retain their existing views.
Existing operations retain old root leases, and pending numeric outputs retain their staged metadata
leases through failed commits. Numeric membership, never
metadata-run cardinality, determines active series and coverage; descriptors survive retention.
Descriptor compaction preserves the full binding union. A future descriptor GC must account for
WAL dependencies independently of sample time, including bindings referenced across partitions
and in any recoverable writer's WAL suffix.

Metadata compaction has its own background maintenance turns under shared merge admission.
It scans up to eight roots by canonical ID, compares raw bytes for duplicate IDs and streams winners
from mapped ordinals into the native output index. Existing postings are remapped and merged.
A bounded history skips exact input groups that produced no reduction at the same allowance.
Buffered backends retain the rebuilding fallback. Catalog v10 carries exact retired root bindings, preventing stale-writer rebases from
resurrecting compacted roots; uncompacted stores retain v9 encoding. Retirement records are retained
and charged as identity metadata; compaction stops at 4096 records. Source objects are not deleted,
so descriptor garbage collection remains unavailable.
On a shared cluster backend, the first tenure CAS records the separate-series feature bit even
before it publishes any roots. A replica refresh or an unclaimed recovery opens the catalog without
sweeping objects that another owner may still publish. Refresh trims only samples proved present in
parts. Descriptor compaction checks the tenure that selected its inputs before replacing roots.
Clustered sample parts write paged coverage in SIDX order. The shared S3 writer can
encode it from the coverage timestamps already buffered for the part.
Replica wire frames remain self-contained. Private clustered WALs use retained registrations
within their WAL epoch because startup replays the suffix before descriptor repair can finish.
A private replica mirrors
descriptor roots with the catalog, and the repair commit publishes reopened roots and sample
parts together. Recovery uses the local catalog's WAL watermark even when a missing descriptor
temporarily fences the shard. Engine Reset rejects shared-series dependencies. Existing inline
sample catalogs require migration.

Descriptor compaction stops before finalizing the last permitted output when a further
unique identity would require as many roots as the input set. The exact input digests and
writer allowance suppress repeated trials; discarded private roots never enter the catalog.

Strict merge coverage uses a checked SMAX cursor with one 32 KiB window per input. SIDX and
SMAX ordinals must name identical canonical IDs; known merge positions bypass repeated ID seeks.
Validation never substitutes sample timestamps for missing coverage. Byte-based retention counts
numeric parts only; retained metadata source objects require separate disk-capacity monitoring.

Separate metadata reserves one eighth of `SeriesCacheBytes` for a bounded
cache of routing filters and validated, sorted `SeriesID` arrays. Per-run filters use the low 64
bits to reject absent IDs without seeking prefix-coded keys. They take at most half of this
budget and remain charged until all readers of the run drain. Exact ID arrays use the remaining
space and can bypass a disk ID seek on a hit. Flush checks the full content ID in the immutable index
without reading or re-encoding its descriptor. A second eighth holds positive membership proofs
keyed by the low word with a high-word check and a collision map. Entries name an immutable root
by token and are usable only while the checking snapshot contains that root. Adding unrelated roots
preserves cached membership. Fixed-rotation heads also carry ordinal bits confirmed by an earlier
catalog commit. A descriptor lineage survives additive roots and union compaction. A catalog
replacement gets a fresh lineage, so older bits fall back to normal membership checks. The remaining three quarters hold historical watermarks.
`VerifiedIdentityCacheStats` reports positive membership hit/miss counts. Pending arrays count against the cache limit
before allocation and become readable after validating the run binding and ID stream. Reopened runs
also validate descriptor payloads. Eviction falls back to the existing bounded disk reader. Cached IDs
never determine active cardinality or sample coverage.

Shared-part ingestion metadata probes reuse the SIDX ordinal and read SMAX through an
operation-local 32-KiB window. The scratch window is reset and reused across parts; coverage opens
lazily after a real index hit, so absent IDs do not read irrelevant sidecars. Every ordinal verifies
its canonical ID before returning Covered. Point APIs and legacy per-part indexes retain their
existing paths; CRC validation and generation fencing are unchanged.

Historical ingestion probes attach a reader-pool Batch to their operation context and reset it
between numeric parts. Repeated SIDX/SMAX ranges reuse acquired handles, or remember a declined
retention request for that part. The batch releases every lease before snapshot references drain;
read failures and reset/close errors prevent applying the staged admission state. At most eight
entries are retained per batch within the existing global descriptor limit.


Ordinary sample fetches request identities without aggregate metadata. Aggregate plans explicitly
request statistics; count-only planning remains independent. Shared numeric statistics are not
read or materialized for sample fetches. Missing/corrupt optional stats retain the decode fallback.
Historical sorted-ID batches hold one bounded SIDX page per part beside the coverage window,
so adjacent probes reuse it even when backend cache admission declines. Both views expire with
the pinned part; final-page and SIDX/SMAX ordinal validation remain unchanged.

Historical watermark cache entries choose the less occupied of two independent numeric buckets.
This reduces premature eviction while other buckets still have capacity, without increasing the
byte budget or retaining descriptors. Both candidates compare full canonical IDs; an eviction still
falls back to authoritative part metadata, and successful updates preserve the maximum watermark.

Head registration carries `series.Entry` (computed ID plus identity) into the resident registry;
projection and validated replay establish IDs, while untrusted descriptor readers retain hash checks.

### Numeric merge planning diagnostics

`LastMergePlan` and `SignalStats.MergePlan` expose structural candidates, the memory-bounded
selection, attempt count, input resident/open workspace, per-series scratch, metadata scratch,
minimum output workspace, the granted allowance and final input/output part counts.
`storage.merge.plan.{parts,bytes}` histograms retain outcomes;
`storage.merge.admission_refused{pool=merge|build}` identifies process-pool refusals separately
from intrinsic input-memory failures. Numeric and metadata compaction remain distinct operations.

Numeric fan-in is capped at 32 inputs. Memory preflight reruns the policy for each smaller
fan-in instead of halving and skipping fitting runs. The input-half and output-floor memory
checks, disk cap, rollup closure and input precedence remain mandatory. A larger ceiling
permits wider fitting merges; it does not guarantee a 32-input merge under a small grant.

Shared-series SAMPLE merges price SMAX as its checked 32-KiB reader/cursor workspace, not a
materialized entry array. CRC/order validation still precedes use and unsupported bounded
reads still fail; legacy watermark fallback keeps its whole-array bound. Native streaming
column directories are transient finishing state. Buffered object writers retain their
directory charge, and the unstreamed ID object stays charged while numeric columns finish.
The convergence fixture verifies mostly-disjoint short-series input shrinks under the same
grant and samples live heap during actual streamed column writes.

Native streamed flushes reserve their frozen-head workspace estimate separately from the
output-part target. Small heads do not reserve a fixed fraction of process memory; identity,
ordering and metadata work can still grow admission when needed. The buffered-backend limit
remains a bound on retained encoded objects. The block writer owns output ID runs; SIDX,
watermarks and statistics borrow that order and retain no parallel ID arrays.

SIDX, SMAX and aggregate statistics serialize through 32-KiB pooled scratch on backends with a
bounded native object writer. The unstreamed ID column still owns its run list and compressed
object; reopening still reads and validates SIDX. Those remaining lifetimes are charged separately
from the eliminated whole-sidecar encoding buffers. CRCs, canonical order and sidecar bytes match
the buffered path.

Descriptor compaction shares record candidate scoring and its speculation limit.
The stream writer prices each unique ID against the writer grant before building
postings. When a cheap bound cannot prove net root reduction, an ID-only pass
checks the same split points used by the writer. Failed probes leave the catalog
unchanged and park speculative groups until enough new descriptors arrive or the
merge grant grows. Candidates whose output bound proves a reduction remain eligible.

Under two-generation pressure, the raw background planner can regroup inputs within the
existing time bucket by disjoint time or series-ID ranges. It compares eligible runs by
input bytes per retired part and checks precedence against the complete readable catalog.
The number of region probes is bounded. An order veto counts toward the size-tier idle waiver only when pricing
and checking a relaxed plan proves that size preference is its remaining obstacle.

Bounded background searches keep a cursor for each candidate group in a top-level time
bucket. Changes to overlapping sources or frozen heads invalidate the affected bucket.
A paused search or a newly earned size-waiver round keeps catch-up runnable. When the
scan ends, catch-up waits for a new wakeup.

Ordinary numeric compaction can build multiple disjoint groups from one pinned snapshot
under the merge coordinator. Each job has its own memory grant. The common batch runner
publishes in plan order, and the engine revalidates liveness, precedence and tenure at
publication. Disjoint output time or series ranges make concurrently minted output
names independent of worker completion order. A secondary candidate can include omitted
newer parts from the same unclaimed inventory before admission. At full fan-in it replaces
the oldest input, then rechecks precedence, independence and size. Memory pricing and
watermark preparation use the repaired group.


Standalone file stores can relax duplicate precedence for ordinary background
compaction of parts with explicit raw markers. The choice lives on the merge's
namespace ticket so planning and publication apply the same rule. Unknown layouts,
rollup representatives and pending generations still pass the original checks.

### Assigned metric IDs

The `oteldb_metric_series_ids_64` build tag selects assigned IDs for fresh
durable separate-series catalogs. An incompatible catalog is rejected at
open. The catalog records its feature before the first WAL append. Registration
checks exact descriptors at the fingerprint and its aliases under the writer
gate. Samples, WAL records, dictionary keys and the primary sample index use
the assigned number. The catalog retains the collision high-water mark with
descriptor publication and the WAL checkpoint. Existing generic fetch and
head structures carry the number in the low word of their series key.

Cluster owners establish their tenure before assigning IDs. Replica frames carry
the owner's assignment, and the receiver checks descriptor equality before
publishing samples. The assigned dictionary and collision high-water mark
travel with the sample catalog when a private backend mirrors a shard. Fetch
results retain canonical identity and ordering across shards and tenants.

An engine-local replica cache retains exact two-way catalog bindings after the
active registry is trimmed. It shares the verified membership allowance and
scopes proofs to the catalog snapshot and writer term. A hit still checks the
head and staged batch. In a file-backed 512-series post-trim replay with the
object cache enabled, median apply time is about 1.06 ms and allocation is
1 MiB per batch, with 225 KiB of charged binding cache.

The resident series registry uses 24-byte rows for assigned IDs. A registry
that receives a full-width ID widens its rows without changing the existing
ordinals. Previously captured views retain their original backing slices.

Local assigned-ID ingestion projects timestamps and values with a borrowed
descriptor source. The owner hashes canonical bytes once and compares them
against the resident descriptor. Descriptors larger than the stack scratch
buffer are compared against the interned bytes in place. Admission reuses the
verified active-head or staged reference and reads the current staged watermark.
The writer reuses bounded scratch for exact comparison with a staged descriptor.
Standalone assigned-ID engines can build two frozen generations concurrently
with or without a WAL. They rotate under the exclusive writer gate and publish
generations in order, while part construction runs outside the gate.
Two-generation separate-series engines retain their registry while it fits in the head budget.
The automatic sample rotation threshold is one eighth of the head target. Private cluster owners
share the registry only within a process. Replica trim and failed-generation recovery preserve
ordinal buffers and the accepted rows.
Retained registries address sample buffers through generation-local ordinal pages.
Frozen generations keep stable ordinal lists for readers, and builders sort a workspace copy.
Standalone and private-cluster assigned-ID heads with ordinal generations append unweighted
runs of up to four samples into timestamp and value slabs. A four-byte ordinal entry stores
the allocation class and live range separately. Replica trim narrows a contiguous range in
place and moves only surviving points after a hole. It rechecks the exact run contents after
the writer gate is reacquired. Fully retired slots are reusable within their size class.
A larger run or a non-unit weight moves that series to the regular per-series buffer.
Rotation detaches the slab owner along with the ordinal list. Queries copy their selected
window and builders borrow the frozen ranges directly. Head admission charges slab capacity
and its directory while counting live sample bytes once.
Native batches with shared immutable point attributes can supply ordered series
runs. Once a point stages the requested identity, later points in the run reuse
its accumulator and still apply their individual admission rules.
Folded labels are materialized on registration.

For a paged metric column, SIDX row ranges select which directory pages to open. Fetch admission
charges the table, an upper bound on the selected pages, and private numeric frame scratch.
The aggregate decoded-cache eviction counter has a companion
`storage.metric.decode.cache.evictions` counter split by `sample`, `directory`, and `marks` entries.
