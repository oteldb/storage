# Architecture (current state)

> **Maintenance directive.** This file is the **high-level map** of the code as it exists
> today — layers, boundaries, invariants, package map. Per-package detail lives in each
> package's own `ARCH.md` (linked below). Keep both current: an architectural change (new
> package/layer, new public type, new or changed on-disk/wire format, a moved layer
> boundary, a new cross-cutting invariant) updates this file *or* the relevant `ARCH.md` in
> the same change. Keep it brief — anything derivable from the source belongs in the source,
> not here — and neither does roadmap or speculation: this file describes the system as built.

`github.com/oteldb/storage` is a low-level, OpenTelemetry-centric columnar storage
**library** (Go 1.26). No `main`, server, or CLI: an embedder (primarily `go-faster/oteldb`)
owns the process and calls the `storage` facade.

All four signals have a working ingest+read path: **metrics** on the float-sample engine
(`engine`), **logs/traces/profiles/exemplars** on the shared schema-driven record engine
(`recordengine`). Query languages are **not** in the library — the embedder drives its own
engines over the fetch seam (`query/fetch`).

---

## 1. Layered model

| Layer | Concern | Today |
|---|---|---|
| L6 Query languages | promql/logql/traceql | **embedder's** — `query/promql` is an optional fetch→Prometheus-Queryable adapter |
| L5 Query engine | plan · exec · cache | **embedder's** — except split-by-interval + results cache, expressible over the seam (`query/scale`) |
| L4 **Fetch contract** | matchers + column conditions + window → batch iterator | `query/fetch`, exposed as `Storage.{,Log,Trace,Profile,Exemplar}Fetcher` |
| L3 Engine / Index / WAL | head · flush · merge · retention / symbols · series · postings · blooms / WAL | `engine`, `recordengine`, `index`, `wal`, `internal/retention` |
| L2 Part / Encoding | immutable parts · per-column objects · manifest / bitstream · codecs · compress | `block`, `encoding` |
| L1 Backend | memory · file · s3 behind one interface, CAS via `PutIfAbsent`/`CompareAndSwap` | `backend` |
| L0 Cluster | etcd ring · HRW · replication · rebalance · EC | `cluster` |

---

## 2. Package docs

| Doc | Covers |
|---|---|
| [`encoding/ARCH.md`](encoding/ARCH.md) | bitstream, column codecs, compression, `pool` |
| [`backend/ARCH.md`](backend/ARCH.md) | the L1 seam, memory/file/s3, read cache, bucket index, stateless read path |
| [`block/ARCH.md`](block/ARCH.md) | the immutable part format: columns, marks, manifest, at-rest checksums |
| [`index/ARCH.md`](index/ARCH.md) | identity (`signal.Series`/`SeriesID`), symbols, series, postings, blooms |
| [`wal/ARCH.md`](wal/ARCH.md) | segmented CRC-framed WAL, epochs, exactly-once recovery |
| [`signal/ARCH.md`](signal/ARCH.md) | per-signal ingest models + projection, `otlp/pdataconv` |
| [`otlp/ARCH.md`](otlp/ARCH.md) | transport-free OTLP protobuf decoding and its borrowed-buffer contract |
| [`engine/ARCH.md`](engine/ARCH.md) | the metrics vertical: head, flush, merge/retention/downsample, fetch, caches |
| [`recordengine/ARCH.md`](recordengine/ARCH.md) | the shared record engine for logs/traces/profiles/exemplars |
| [`query/ARCH.md`](query/ARCH.md) | fetch contract, regexp literal hints, scale decorators, PromQL adapter, EXPLAIN ANALYZE |
| [`cluster/ARCH.md`](cluster/ARCH.md) | ring, membership, replication, rebalance, sharding, partsync, erasure coding |
| [`internal/readerpool/ARCH.md`](internal/readerpool/ARCH.md) | bounded immutable-file retention, operation generations and publication invalidation |
| [`internal/vfs/ARCH.md`](internal/vfs/ARCH.md) | the filesystem seam, `SyncDir`, and what each crash mode of the fake does and does not model |
| [`internal/mergestream/ARCH.md`](internal/mergestream/ARCH.md) | the seam both merge engines share: the k-way key union, the two seal units, the forward-cursor contract, the conformance suite |
| [`internal/engineguard/ARCH.md`](internal/engineguard/ARCH.md) | catalog, writer and reader ownership; bounded identity capture and confirmed publication use `identitysnapshot`/`indexcommit`; `buildbudget` estimates flush work |
| `internal/timebucket` | the merge bucket ladder both engines confine merges to, and the straddler batch over it; rationale in `engine/ARCH.md` |
| `internal/mergeplan` | compaction tier priority, input claims, bounded search cursors and ordered batch execution |
| [`ADMIN.md`](ADMIN.md) | operator surface: `Inspect`, `Admin`, drill-downs, metrics catalog |

---

## 3. Public surface (root package)

`BuildMemoryBytes` can raise shared flush/merge admission capacity without changing workspace or
output limits. `MergeMemoryBytes` retains its existing merge allowance and default metric flush
target; `MetricFlushMemoryBytes` overrides that target separately. Unset overrides preserve defaults.

`Inspect().Cluster.Placements` reports this node's replica/EC owner sets for locally known shard
keys, using the routing placement and per-tenant policy. It is an in-memory observation, not a
complete cluster inventory; `Owned` separately names held compaction claims.

`Storage` is the whole API. `Open(ctx, Options, ...Option)` / `InMemory(...Option)` build it;
`Close` stops maintenance and flushes.

- **Write** — `WriteMetrics`/`WriteLogs`/`WriteTraces`/`WriteProfiles` take the library's
  internal `[]byte`-based batches (`signal/{metric,log,trace,profile}`), **not pdata**.
  Single-node metrics coalesce whole small metrics up to 4,096 points per engine append, within
  one tenant and one call, preserving order. Larger metrics remain intact. Rate, sampling,
  cardinality, and in-flight policies retain per-metric admission; disabled sampling still observes
  each metric for policy transitions. WAL acknowledgement and disk formats are unchanged.
  `WriteMetrics` also stores any exemplars its points carry, best-effort, into the separate
  exemplars record engine (`signal/exemplar`) — see below.
  `WriteProjectedMetrics` accepts trusted prehashed metric batches with stable lazy identity
  sources, through the same local admission and batching path. It has no exemplar/cluster path;
  cluster rejection occurs before projection, allowing whole-request `WriteMetrics` fallback.
  Tenant is **derived** from Resource+Scope by the `Options.Tenant` callback, never passed.
  An id whose first `/` segment is `wal` (any case), or that contains `\`, is reserved and its
  records are rejected (`reserved_tenant`): no engine prefix may alias a WAL kept at
  `<backend root>/wal`.
  Returns `Accepted{Accepted, Rejected, RejectedReason}` (OTLP partial success).
- **Read** — `Fetcher(tenants...)` and the per-signal variants return a `fetch.Fetcher` over
  head ∪ parts; no tenants ⇒ all (cross-tenant fan-out, merged by series id). Plus the
  convenience/enumeration primitives: `Trace`, `LogsForTrace`, `LogSeries`, `LogKeys`, `TraceSeries`, `TraceKeys`,
  `ColumnValues` (a record column's — or one attribute key's — distinct values, answered from the
  part dictionaries, so tag/label autocomplete never scans rows),
  `HasLogSeverity` (an exact, short-circuiting check for log label names),
  `MetricSeries`, `ProfileSeries`, `ProfileResolver`,
  `AggregateMetrics{,Named,StepNamed,WindowNamed}` — the last
  two are series-major (every step bucket, or every evaluation window, for every series in one
  call), so a step-grid range query costs one call rather than one per step. `WindowNamed` is the
  overlapping form: a window wider than the step (a 1h range at a 5m step) at a cost proportional
  to the data, not to the overlap.
  `MetricReadRevision(tenant, minInputNS)` supplies a comparable local read token for completed
  result caches. Its age deadline is derived from the earliest input timestamp, rather than a TTL;
  expired/straddling windows and clustered sources cannot reuse completed results. Policy age
  changes alter the token's deadline, and all engine publications change its revision.
- **Maintenance** — a periodic/catch-up worker flushes and merges tenant engines, with deferred
  tenants receiving an exclusive admission turn before bounded parallel work. An independent
  pressure worker services head-size wakes even while a merge is building. Engines admit one
  flush and one merge against a shared memory budget; oversized/opaque flushes run alone.
  Metric flushes target the reserved quarter for incremental encoding workspace; frozen samples
  remain charged to head admission until publication. Durable metric stores use disk-backed
  identities and postings and bound active/frozen metadata with `MetricResidentHeadBytes` pressure flushes. `MetricSeriesCacheBytes` separately bounds retained ID/watermark cache memory
  per engine (512 MiB default, allocated on demand). Part-local sidecars share catalog publication,
  replication and repair. Fresh standalone catalogs on backends with native size and range reads use
  separate immutable descriptor and postings runs, as do fresh cluster catalogs on a shared
  object backend. A catalog CAS publishes both sets and the writer's WAL checkpoint. Retirement
  bindings preserve descriptor compaction across catalog retries. Existing catalogs retain their
  layout. Physical descriptor reclamation is deferred. Maintenance and head bytes have separate budgets.
  Catalog CAS/rebase admits ingestion, then installs a coherent read view before WAL checkpoint.
  Close cancels queued work and drains both workers. See `engine/ARCH.md` for lifetime and budgets.
- **Read-only** — `WithReadOnly()` opens a handle that never mutates the backend: the sweep-nothing
  load, no maintenance loop, no WAL, no flush on `Close`, and every write and `Admin` mutation
  refused with `ErrReadOnly`. `Open` refuses it alongside a cluster, a WAL dir, or an ephemeral
  backend. See the invariant in §4.
- **Operator surface** — `Inspect`, `Admin`, `Parts`/`PartsDetailed`/`Cardinality`/`StreamCosts`,
  `AdmissionStats`. Retention snapshots expose the last authorized requested cutoff and bound, while
  confirmed publication counts expiry work. See `ADMIN.md`.
- **Policy** — `tenant.Policy` (limits, retention, downsample, sampling, recompress,
  precision, durability/EC) resolved per tenant id through a consumer-supplied `Resolver`.

### Admission control (`admission.go`, `engine/admission.go`)

Overload degrades instead of OOMing; anything shed is reported, never silently dropped.
Sits **between tenant resolution and the engine**, so a shed point costs no engine work; the
engines see only numbers (`AppendLimits`), never a tenant. Three lossless valves — ingest-rate
token bucket (facade), cardinality cap, in-flight head bytes (both head-enforced) — plus, for
metrics only, a soft cardinality budget that remaps new series into a synthetic
`__overflow__` bucket, and a budgeted **lossy sampler** that keeps a representative subset and
tags it with a per-sample scale factor (`sf` column) so counts/sums stay unbiased.
In cluster mode the rate valve runs at the origin, cardinality/in-flight on the shard primary.

A fourth valve sits below them, on a different axis: `internal/diskguard` refuses a flush the medium
has no room for — bytes **and** inodes, checked separately — and latches, so ingest rejects with
`backend.ErrNoSpace` instead of accepting data the node cannot store. Unlike the limits above it is
not a policy but a fact about the disk, so it is enforced in the engines rather than at the facade,
and it clears itself when a later flush finds room (`engine/ARCH.md`, "Disk pressure").

The read path has its own bound, on the same principle. `Options.MaxQueryBytes` caps what one query
may hold, refusing it with `readbudget.ErrExceeded` rather than letting an unselective read — every
span in a wide window to answer one tag lookup — take the process down.

A per-query budget (`readbudget`) is carried on the context and charged before allocation.
Record engines on one Storage instance also charge a shared `Options.MaxRecordReadBytes` budget.
Its default leaves half the detected memory cap for other work. A reservation fails immediately
if either allowance would be exceeded, so readers release their partial charges on error.
Budgeted record reads reserve selected-column decoder bounds from manifests one part at a time,
then projected output as matching in-window rows accumulate. They retain dictionary views rather
than expanding whole byte columns. Temporary decode/match reservations return between parts;
accumulated results and their finishing scratch remain charged until iterator Close. Unsized legacy
columns keep a conservative whole-part bound. The unbudgeted fast path remains available when the
embedder explicitly disables this guard.

The cluster fan-out body is bounded separately (`cluster/budget.go`), since `io.ReadAll` on a peer
response is an unbounded remote input nothing else covers. The aggregator sends its remaining
allowance in `X-Oteldb-Read-Budget`; a receiver treats that as a **hint that may only lower** its own
configured limit, never raise it — the value arrives over the network, so adopting it verbatim would
let anyone reaching the read endpoint grant themselves an unbounded query. A fan-out body is
zstd-compressed (`cluster/ARCH.md`), so the budget charges the body's **decompressed** length and
caps the inflated stream, never `Content-Length` — the wire size understates the resident bytes by
the compression ratio, and streaming is what stops a decompression bomb before the allocation.

The bound covers record *fetches*, on both the local and the served-to-a-peer path. Two things it
does not cover: metric reads, still bounded only by `DecodeMemoryBytes`, which is *admission* — it
makes concurrent queries queue behind a shared ceiling but admits an over-budget query alone and
never rejects; and the enumeration reads (`ColumnValues`, Series, Keys), whose distinct-set size is
not predictable from part metadata and so needs incremental accounting rather than an up-front
estimate.

### Observability (`internal/obs`, `query/profile`)

**Injected, never owned.** `Options.{Logger, TracerProvider, MeterProvider}` (OTel **API**
only) build one `*obs.Obs` threaded into every layer; each unset pillar uses its no-op
implementation. Telemetry fires at **operation granularity** (flush, merge,
fetch, RPC, WAL) — never per sample or row. Logging is context-plumbed via `go-faster/sdk/zctx`,
so lines carry the active span. `query/profile` is opt-in EXPLAIN ANALYZE: a per-query timing
tree that grafts a peer's subtree across the cluster read RPC.

Contended memory admission invokes observers outside pool locks. Live waiter metrics, rate-limited
slow warnings, OTel child spans, Go trace regions and goroutine labels cover build/merge and decode
queues, including canceled and forced admissions. Uncontended acquisitions bypass the observers;
diagnostics preserve existing accounting and admission policy. See [`ADMIN.md`](ADMIN.md).

### Transport reliability (`internal/retry`, `reliability`)

The two transports leaving the process (cluster RPC, S3) retry with per-attempt timeouts and
jittered backoff; **idempotent reads hedge** across replicas, **writes stay at-most-once**
(retried only when the request provably never reached the server, never hedged).
`reliability.RetryConfig` is the public knob (`Default`, `LossyEnvironment`). A shard read is
routed to a **holder**, not to a ring owner: an owner that has no data for the shard answers
`cluster.ErrShardAbsent`, which fails over to an owner that does, so a ring/data disagreement never
degrades into a silently partial result. An owner that *holds* the shard and knows it is missing data
for the window — a head lost at restart, a part its index names but it cannot read, or an index
load that failed and fenced it — answers
`cluster.ErrShardIncomplete`, which fails over the same way but never collapses to an empty success:
when every owner disclaims, "no owner holds it" reads as empty and "an owner holds it and is short"
fails the read (`cluster.Disclaims`). A store without the cluster layer keeps the rule with nothing
to fail over to: a read overlapping a want fails.

---

## 4. Cross-cutting invariants

Engine embedders can opt into bounded resource/scope sharing through `Config.SeriesContexts`.
Shared immutable payloads have their own caller-owned budget and lifetime; canonical identities,
postings references, WAL ordering and admission state retain their existing ownership.

- **Zero-alloc hot paths.** Append-style codec APIs (`func(dst []byte, …) []byte`), caller-owned
  buffers, pooled+`Reset` scratch, decoders returning views that alias the source where the
  lifetime is bounded. `[]byte` (not `string`) for keys/values/identity.
- **Compact identities, stable hashes.** Resident series use shared context/key schemas and
  typed-symbol value arenas. Local dense postings references are translated to canonical
  128-bit hashes before crossing an engine, durable, or transport boundary.
- **One physical engine, many front-ends.** A signal supplies a column schema, a projection and
  (profiles) a side store — nothing more. Storage never learns a language's or signal's concepts;
  matchers and conditions are **callbacks**, never operator enums. An absent label reaches its
  matcher as `signal.EmptyValue` in local postings and requester-side RPC rechecks alike.
- **Immutable parts + one merge engine.** Compaction, retention, downsampling, recompression,
  precision and EC conversion are all one background merge pass. Stored-byte part targets and
  resident memory admission are independent; flush size does not constrain merged parts.
- **Backends are interchangeable**; the in-memory/ephemeral path is first-class and every layer
  must work with no disk or object store. Optional capabilities (`Viewer`, `Sizer`, `ReaderAt`,
  `NodeLocal`, `LocalDir`, `SpaceReporter`, `InodeReporter`) are type assertions with mandatory fallbacks, so a
  wrapper that does not forward one silently disables the behavior it feeds.
  `NativeSizer` instead returns unknown when unsupported: admission must never materialize an
  object merely to discover its size, even through a wrapper's ordinary `Sizer` fallback.
- **A node never accepts what it cannot store.** Out of bytes or out of inodes is a distinct,
  latched, observable state that rejects writes with `backend.ErrNoSpace` and keeps serving reads —
  not a stream of failed flushes behind an unbounded head.
- **Engine locks are never held across object-store I/O.** Plan under lock → read/write off lock →
  publish under lock; parts are copy-on-write and refcounted with deferred reclamation.
- **Known-series numeric prefixes stay immutable during parallel preparation.** Standalone WAL
  writers reserve series, prepare tails beyond published lengths, then atomically publish the
  batch after ordered WAL success. Lifecycle changes drain shared writer leases; see `engine/ARCH.md`.
- **Reads stream; the consumer must `Close`.** A `fetch.Iterator` produces a batch per `Next` —
  never a pre-built result set — so a consumer that folds and releases each batch stays O(1) in
  matched series (the metric engine and the fan-out `Merge` both hold one series at a time). The
  producer therefore holds the iteration's resources (pinned parts, decode-memory reservation, child
  iterators) until `Close`, which every caller owes it; `fetch.Drain` closes what it drains.
- **Independent read producers must not wait on their consumers' decode reservations.**
  Optional `fetch.TryFetcher` declines busy or unsupported admission without reserving memory;
  the embedder can fall back to its ordinary query-owned scope. See `query/ARCH.md`.
- **Count grids use presence.** Optional `fetch.GridCounter` answers uniform windows from
  identity, existence proofs and timestamps. It shares query scope and memory admission with
  fetches, omits value decoding, and requires explicit fanout support for exact distributed counts.
- **Coordination is external/minimal.** etcd for membership/claims, backend CAS for commits. No
  homegrown Raft; single-node works with the cluster layer absent.
- **A write is acked only by a node that can prove it owns the shard.** Compaction claims hang off
  the membership lease, so a node past `last keep-alive + TTL − margin` disclaims everything it
  held: it stops acting as any shard's primary (`cluster.ErrNotPrimary`), stops flushing and stops
  stamping ownership terms, while still serving reads and still applying replicated writes. Gating
  on the lease deadline rather than on etcd reachability is what keeps a blip free and a partition
  safe (`cluster/ARCH.md`, *Lease fencing*).
- **A clustered writer commits only as the shard's current tenure.** Every index commit first
  re-checks that the writer still holds its claim, under the term the operation began with, and
  that the index it builds on was not written by a later term (`bucketindex.CheckTenure`), and a
  tenure's first commit re-establishes the index under its term, so over a shared store no displaced
  writer lands a commit after its successor's first. Part identity is scoped the same way: a block is
  a `(term, n)` pair, so two tenures that never saw each other's index — every handoff over private
  backends — cannot allocate the same identity. What the fence leaves possible is duplicate rows,
  never a collision (`backend/ARCH.md`, *Part identity*).
- **The bucket index commits last, conditionally.** It is what makes a part durably visible — and in
  `recordengine` it also carries the flush watermark (the WAL replay floor, one slot per writer since
  the watermark is per node and the index is shared) — so its write is the
  commit point in both engines: everything a committed part needs to stay readable must be durable
  first — its column objects and, in `engine`, the part's own identity object naming its series.
  Publish order is chosen to leave recoverable slack on a crash — unreferenced objects, an orphan
  part swept by a later open once it is older than `OrphanGrace` (younger, it may be another
  writer's uncommitted part) — never rows that are committed but unresolvable. The commit is a
  `backend.CompareAndSwap` against the version the writer read, so two writers over one prefix (a
  shared store) cannot overwrite each other's entries; the loser reloads and retries. The version
  and the part set it guards move together: a load either adopts the whole index or changes nothing,
  and one that fails fences the writer — no commit — until a load succeeds (`engine/ARCH.md`, *A
  failed load changes nothing, and fences every commit*). The one exit is a part that stays corrupt
  over three consecutive loads: it becomes a repair want, as a gone part does. A part in a newer
  format never exits.
- **Mutating the backend at open is opt-out, and opting out is total.** Recovery's orphan sweep is
  the one write that happens before any caller-settable state exists, so a reader that only wanted to
  look — a backup, a verifier, an offline inspector — reclaimed objects from the directory it was
  pointed at. `Options.ReadOnly` selects the load mode that already exists for a replica (sweep
  nothing, commit nothing, an index-named part the backend lacks becomes a pending want that reads
  disclaim) and then holds the guarantee for the life of the handle: writes, `Reset` and every
  mutating `Admin` call return `ErrReadOnly`, no maintenance loop runs, no WAL is opened or replayed,
  and `Close` drains no head. A partial read-only handle would be worse than none — one that still
  flushed on a timer looks safe — so the combinations that cannot honor it (a cluster member, a WAL
  dir, an ephemeral backend that recovers nothing and so is permanently empty) are refused at `Open`
  rather than half-supported.
- **A part leaves the index's `Entries` only into `Removed` or into `Wanted`** — a tombstone (a
  deliberate deletion) or a repair obligation, never silently. An owner that cannot open a part
  drops it and records the want in the *same* commit, so the two halves cannot come apart; and only
  a definitive `backend.ErrNotExist` qualifies, because a backend that merely failed to answer says
  nothing about whether the data is there (`backend/ARCH.md`, `engine/ARCH.md`).
- **An acknowledged loss is an entry, and it is monotone.** A want no owner of the shard can satisfy
  becomes a *hole* — an `Entry` flagged as loss at the missing part's identity — which discharges
  the want so reads resume, and raises the index's monotone `LostParts`. The flag rides on the entry
  every reader already carries, so a hole can never be mistaken for an empty part. Two guards stand
  between a want and a hole, both because a hole over live data is unrecoverable while an
  outstanding want is not: the peer set must be the shard's *complete expected* owner set — for a
  store without the cluster layer, the node itself, whose backend holds the only copy — and the
  conclusion must repeat over consecutive repair passes. A read-only store never commits one. A hole is revoked by the part turning up on
  any owner; the loss count never falls (`engine/ARCH.md`, `cluster/ARCH.md`).
- **A part id is globally unique** (both engines). A part's backend key is `{enginePrefix}/{partid}`,
  where `partid` is a minted ULID-shaped id (`internal/partid`), not a per-node counter: replicas of a
  shard can share one object store under one prefix, so only an id no local state participates in
  keeps two writers from naming different content with the same key. It sorts in creation order, so
  part prefixes still order lexicographically.
- **Identity is scoped to the part that holds it** (both engines). Each part carries the identities of its own series, so retention is self-cleaning
  (dropping a part drops them), a flush persists what it wrote rather than the whole set, and every
  node — owner or replica — derives its live identity set from its own parts. The resident index is
  the union over live parts plus the unflushed head, and is metered as `IdentityBytes`.
- **Injected, no-op-default observability** (above).
- **Stable formats.** Golden-tested and version-guarded: the `Codec` enum and per-codec framing,
  part manifest (`OTPM`, version 3: a per-column `xflags` byte for the trailer dictionary and the
  merge-sizing stats; versions 1 and 2 still read; an optional trailing rollup marker whose absence
  reads as unknown, never raw) / marks (`OTMK`) / column object framing (the
  trailer-dictionary bytes column; the leading layout still read) and key layout, the attribute
  hash+binary encoding (the SeriesID pre-image), symbol table (`OTSY`), the bucket index (format
  v8: entries with their term-scoped block sets, split claims, writing term and rollup layout,
  tombstones, wants, per-writer flush watermarks, the block high-water mark and the lineage catalog —
  readable back to v1, not writable by older nodes), WAL record framing
  (additive record types), record-key footer (`OTKY`), the metric part column layout
  (`[series:int128, ts:int64, value:float64]` + optional `sf:float64`), and the profile
  symbol-store sidecar (`OTSP`, version 2: a compressed body with its raw length; version 1 still
  read). Changing one is an architectural change.

### Testing discipline

≥90% coverage, fuzz targets for every codec/parser/format, property tests for invariants, golden
files for on-disk formats, benchmarks on hot paths. `go test ./...`, `go vet ./...`,
`golangci-lint run ./...` stay green. `golden_bench_test.go` is the deterministic perf set the
per-PR benchstat workflow diffs against base; `efficiency_test.go` holds hard regression gates.
Distributed safety is covered by fault-injection chaos tests (`cluster/chaos_test.go`,
`cluster/rebalance_chaos_test.go`, `cluster/etcd/ownership_chaos_test.go`, `cluster_ec_chaos_test.go`).
Invariants both engines must hold (part lifecycle, index commit, repair and holes) are written once
in `internal/enginetest` and run against each engine through an adapter in its external test
package, so the suite imports neither engine; `mergestreamtest` does the same for the merge. The repair
pass itself — target selection, the rounds that complete a split group, absence evidence and which
parts a commit may publish — is one implementation, `internal/repair`, driving each engine through a thin `repair.Host` adapter.

---

## 5. Package map

```
.                     facade: Storage, Options, per-tenant engines, maintenance loop, admission,
                      cluster mode, Inspect/Admin/introspection
encoding/{bitstream,chunk,compress}   bit stream · column codecs · block compression
pool/                 ByteIntMap (xxh3) for dict building
signal/               identity model (Value/KeyValue/Attributes/SeriesID) + Signal/TenantID/Aggregation
  signal/{metric,log,trace,profile,exemplar}   per-signal ingest batch + projection
otlp/pdataconv        optional OTel-Go bridge (only package importing pdata)
otlp/otlpdecode       optional protobuf-to-native converters; transport and routing belong to the embedder
tenant/               policy model + Resolver
backend/{,file,s3,bucketindex,backendtest,s3/s3test}   L1 seam, implementations, part index + repair seam, conformance suite + test wrappers, in-process S3
block/                immutable columnar part format
index/{symbols,series,postings,identity,bloom}  identity index + inverted index + per-part identity object + token blooms
wal/                  segmented CRC-framed WAL
engine/               metrics vertical
recordengine/         shared record engine (logs/traces/profiles/exemplars)
query/{fetch,scale,profile,promql}           read seam · scale-out decorators · EXPLAIN ANALYZE · Prom adapter
query/xregexp                               required regexp literals and boundary hints
cluster/{,ring,etcd,etcd/etcdtest,replica,rebalance,partsync,ec,router}   L0 distribution · in-process etcd for tests
internal/{obs,retry,simd,parallel,partid,diskguard,vfs,memlimit,memsize,engineguard,identitysnapshot,indexcommit,buildbudget,watermark,mergestream,repair,enginetest,reproduce,heaptest,cmd/gensimd}  injected observability · reliability · AVX2 kernels · fan-out · part ids · disk-pressure guard · heap accounting · per-series watermark sidecar codec · the merge seam both engines share (k-way key union, seal units, conformance suite) · the repair pass both engines share · the cross-engine conformance suite · gated defect reproducers · heap and allocation measurement for tests · filesystem seam + crash model (validated against ext4 on dm-flakey by `internal/vfs/crashmodel`, `-tags crashmodel`)
reliability/          public RetryConfig presets
```

`WithMetricFloatGroups` opts new metric parts into bit-exact per-series value compression.
Deploy readers supporting the new codec to every replica before enabling this writer option.
Disabling it stops new writes in that codec; existing parts still require compatible readers.

`WithMetricSeriesChunks` opts new metric parts into independently framed series chunks with
checked row geometry and inline timestamp bounds. Compatible readers must be deployed on every
replica before enabling the writer. The default layout remains the packed layout.

Per-tenant retention uses `tenant.Retention.PerSignal` for independent age overrides and byte bounds.
Positive ages override the default; per-signal and pooled byte limits both apply. Policies resolve
at runtime, with optional `Retention.Validate` for embedder validation.

`WithRejectOutOfRetention` optionally rejects rows before append using the tenant signal's age;
it defaults off. Metric points and attached exemplars resolve independently, and expired points
do not consume lossy-sampling budget or register identities. Partial-success/observability report
`out_of_retention`; primary responses preserve legacy total rejection counts.

Read entry points clamp samples and records to the tenant's per-signal age retention before engine
planning. Count and aggregate pushdowns retain the same sample floor without shifting evaluation
grids; metadata enumeration remains a superset. Policies resolve per read, independently of physical
cleanup and size retention. Split/cache children share one policy-and-time snapshot per fetch.
Result-cache requests bypass caching
when a cutoff clips the requested range, so an older cache entry cannot expose expired rows.
Embedder result-sharing layers outside the facade must apply the same retention boundary themselves.
