# `backend/` — the L1 storage seam

One interface over whole-object, slash-delimited keys: `Read`/`Write`/`List`/`Delete`/
`PutIfAbsent`/`CompareAndSwap`/`ReadVersioned`, plus `IsEphemeral`. Absent keys return
`backend.ErrNotExist`.

**Two conditional-write primitives** carry every atomic manifest/index commit, so multi-writer
coordination over one prefix needs no Raft. `PutIfAbsent` claims an *absent* key — guarded map
insert (memory), exclusive `os.Link` (file), `If-None-Match: *` (s3). `CompareAndSwap` replaces an
*existing* one only if it still holds the `backend.Version` the committer read, which is the case
an absent-key claim cannot express: a shared store where every replica of a shard rewrites one
index object under one prefix, and an unconditional `Write` silently drops whichever entry lost
(the part objects stay durable, unreferenced, and the next open-time orphan sweep deletes them).

### The version token

`Version` is opaque and compared only for equality — never ordered. `ReadVersioned` hands back the
value and its version together, `CompareAndSwap` returns the version its write produced, so a
committer holds a token across commits and pays no read per commit. Absence is itself a version
(`VersionAbsent`), which makes a first commit the same call as every later one.

It identifies **contents, not writes**: memory and file derive it as a truncated SHA-256 of the
stored bytes (`backend.ContentVersion`), s3 uses the object's ETag. Rewriting a key with the bytes
it already holds may therefore leave the version unchanged — which is safety, not exposure to ABA:
the state a committer conditions on *is* the object, so a version that came back means the bytes
came back.

**A lost race is `(false, nil)`, not an error.** Nothing failed and nothing is broken — the
committer holds a stale version and must reload, rebuild, and retry. Returning an error would put
contention on the path every caller funnels into "the backend is unhealthy", which is how a busy
prefix becomes an outage. An error means the operation could not be evaluated at all and says
nothing about whether the write landed. One layer up, `bucketindex.Index.Save` *does* wrap
`ErrConflict` for a lost race: its caller holds a part nothing references yet, and anything short
of an error there would let a flush report success over a dropped entry.

Implementations are **interchangeable** — `backend/backendtest.Run(t, factory)` is the shared
conformance suite all of them pass under `-race`.

`backendtest` also holds the test wrappers every package would otherwise copy, and each states which
capabilities it forwards, because tests measure exactly that: `WithoutCapabilities` and `Counting`
(per-key reads, n-th write failure) forward none; `StreamingMemory` adds `ObjectCreator`, ranged
reads and `NativeSizer`; `ByteCounter` serves views, ranged reads and native size hints but hides
`Sizer`, which `SizedByteCounter` adds back. Fault injection also forwards metadata-only hints.
`Matrix` is the table of read paths a merge golden must be identical over (memory, file, cached file,
s3, whole-object); the caller passes the file and s3 cases. `backendtest` imports only `backend` and
`internal/partid`, since block's internal tests use it; the in-process S3 server, which needs the AWS
SDK and go-faster/fs, lives in `backend/s3/s3test` for that reason. Every s3test server serializes
conditional PUTs (`backendtest.AtomicConditionalPut`): go-faster/fs checks a precondition and writes
in two steps, so two racing CAS writers could both win. `internal/heaptest.FileSampler`, the
live-heap sampler the resident-merge tests read through, embeds `*file.File` instead of wrapping
`Backend`, so it forwards every capability the file backend has and measures the path a bare file
backend takes.

**`backend/faultbackend`** is the fault-injection wrapper for tests: rules match an operation by
kind and key (`CompareAndSwap` and `ReadVersioned` included — a gate there is how a test states the
commit-protocol interleaving) and either fail it, make a conditional write lose without an error,
rewrite the bytes a read returns, or run a hook before it or after it lands. The rewrite models the
failure an error cannot — a store handing back data that is not what was written, and saying
nothing. The after-hook sees every landed value, which is how an invariant checker rides the real
commit path. Every operation is logged with its key and stored length, so tests count calls and
bytes off the log. The before-hook is the point of the package — a `Gate` suspends the first
matching operation (with `RuleAll`, every one) *inside* the backend until the test releases it, so a
test states a distributed interleaving instead of racing for one with sleeps, and the code under
test needs no seams of its own. It forwards none of the optional capabilities below: each has a
mandatory fallback, so a wrapped backend runs the same code, only slower.

The tests it drives that describe an *unfixed* defect are gated by `internal/reproduce`: they skip
unless `OTELDB_STORAGE_REPRODUCE=1`, so CI stays green while the defect stays one command away from
a demonstration.

- **`backend.Memory()`** — ephemeral reference backend; copies on both read and write so stored
  objects never alias a caller's buffer. The default in tests.
- **`backend/file`** — directory tree with a `..` traversal guard; atomic write via temp+fsync+
  rename, `PutIfAbsent` via temp + link. **The key prefix bounds the traversal, not just the
  result**: `List` walks only the prefix's subtree, and `Delete` rmdirs the directories its object
  leaves empty. Otherwise a listing costs a full-tree walk whose size grows with parts *ever
  created* — maintenance lists per tenant/signal every tick. `New` never removes anything: other
  owners may share the root, and an empty directory there can be one a writer still holds open (a WAL's,
  after a clean close), and a read-only open must not mutate the tree.

  `List` checks for cancellation between directory reads and discards incomplete listings.
  `Delete` and `DeleteDeferred` check before unlinking the key. Once the key is gone,
  cancellation stops parent pruning without turning a successful deletion into an error.
  `Delete` still syncs each removal. A context cannot interrupt a filesystem call in progress.

  **Durability against power loss, not only against a process crash.** Syncing the temp file
  commits its *bytes*; the directory entry that names them is a separate promise, and a rename is
  the classic case a journalling filesystem does not make for free. Every publish therefore ends by
  syncing the destination directory — after the rename in `Write` and `ObjectWriter.Commit`, after
  the link in `PutIfAbsent`, after the unlink and each rmdir in `Delete` — and then by syncing the
  entry of every ancestor not yet known durable, innermost first, so no entry reaches the disk
  before what it names. "Not known durable", not "created by this call": a directory a concurrent
  writer made exists before its entry is synced, and a writer that skipped it would lose its
  acknowledged object to a power cut that lands before the creator's sync. Known-durable directories
  live in a set shared by every `File` over one root directory (matched by file identity, so symlinks and bind mounts share it) — within one process, the
  same limit as the backend's CAS; a directory leaves it *before* its rmdir (a
  writer recreating it in between would otherwise skip the sync), and a removal during a publish
  discards that publish's additions. `New` syncs every entry on the root's path, since a publish
  stops at the root. Steady state stays one directory fsync. Without that barrier the
  bucket-index CAS (the commit point, and the only `CompareAndSwap` call site) can revert under a
  power cut while the WAL checkpoint that follows it has already deleted the segments replay would
  need: silent loss of acknowledged records. It costs one directory fsync per published object —
  measured at +86% on a 4 KiB `Write` on btrfs/NVMe (1.41 → 2.63 ms/op), where the file fsync
  already dominates. Part objects avoid most of it through `backend.DeferredSyncer` (below). Off unix the directory sync is a no-op: there is no directory handle to
  fsync, and the atomic-replace primitive carries the ordering instead.

  Filesystem access goes through `internal/vfs` (a rooted `FS`/`File` interface over `os.Root`)
  rather than `os.Root` directly. The seam exists for the durability claim above: only a fake
  filesystem can present the state a power cut leaves behind, and `internal/vfs/faultfs` does —
  `Crash()` keeps only what a directory sync committed, `Kill()` (process death) keeps everything,
  and a `Gate` on `SyncDir` puts the crash *between* a rename and its sync. The handle stays
  per-operation, as it was with `os.Root`, for the Windows reason recorded in `file.go`.
  Ranged reads open the object before sizing it through that same handle: atomic replacement cannot
  mix one version's size with another version's bytes. No path lookup follows that open.
  Streamed object writers reuse fixed 64-KiB buffers. Terminal commits, including failures, and
  aborts clear the destination before returning a buffer to the pool; abort never flushes it.
- **`backend/s3`** — store-specific calls sit behind a small `ObjectStore` interface so the
  contract logic (root prefixing, sorted listing, 404→`ErrNotExist`, conditional put, idempotent
  delete) is testable over a fake. `CompareAndSwap` is `If-Match` on the object's ETag (and
  `If-None-Match: *` for the create), evaluated by the store itself — a genuine CAS across
  processes, not a read-then-write. S3 answers a failed precondition with 412, a conditional put
  that raced a concurrent write to the same key with 409 `ConditionalRequestConflict`, and an
  `If-Match` against an absent key with 404; all three are a lost race, not an error. The 409 is
  unreachable with a single writer, so it only appears once replicas contend over one key — the
  case CAS exists for. 409 `OperationAborted` is not in that set: it means a conflicting operation
  is still in progress, whose remedy is to retry the request rather than to cede the key. A store that reports no ETag
  on a successful conditional put is rejected outright, since an empty token is indistinguishable
  from `VersionAbsent` and would wedge the committer's next write forever. `NewAWS` adapts aws-sdk-go-v2 — **the only package importing
  the AWS SDK**. An always-on integration test runs the suite over a real S3 protocol server
  (embeddable `go-faster/fs` on `httptest`, no Docker). With `WithRetry`, idempotent operations
  retry HTTP 429 and 5xx responses exposed by the SDK. Stores that return opaque errors keep the
  existing retry policy. Conditional puts still retry only on a proven connection failure.
- **`backend.Cached(inner, maxBytes)`** — byte-bounded read cache for the cold tier. Correct by
  construction: part objects are write-once immutable, so a hit is never stale; a write/delete of
  the same key invalidates the entry. Only reads populate it: eagerly cloning written objects
  retains unread metadata and competes with the queried working set. The first subsequent read
  pays an inner read, including on S3. Wrapped **outermost** (a hit skips metering and the
  backend), skipped for ephemeral backends. It is otter's weight-bounded **loading** cache, not a
  strict LRU: concurrent misses on one key collapse into a single inner read (one object-store GET
  per cold object, not one per in-flight query), and W-TinyLFU admission keeps a cold historical
  scan from flushing the hot working set — the pattern a strict LRU handles worst. An object
  larger than the whole budget is never retained.
- **`backend.ReadPageView`** — read-only cached ranges for immutable index pages. Whole objects
  and pages share one total byte budget and loading-cache miss coalescing. Object generations
  isolate cached ranges across writes/deletes; existing borrowed views remain valid. Ranged misses
  call the backend's native `ReadAt`, without loading or copying the whole object.
- **`backend.CachedWithPostings`** — reserves part of the backend cache for decoded exact-match
  posting bitmaps. Keys include the immutable object's generation and reader scope because
  bitmap positions are local to an index. Concurrent misses share one synchronous build. The
  caller owns its cursor and borrows the bitmap as read-only. Sparse and oversized results can
  serve current readers without using residency.
- **`backend.ReadDecodedPage`** — optional immutable decoded-page views sharing the byte cache
  with raw ranges and whole objects. A stable format string separates representations; object
  invalidation tokens and operation generations separate replacements. The synchronous loader
  collapses misses before calling the decoder; errors never populate the cache. Decoders validate
  before returning owned bytes, bound expansion, and retain no input views or operation context.
- **`backend.ReadAtAppend`** appends a clamped range into caller-owned capacity. `ReadAppender`
  permits direct reads into that destination; older backends fall back through their existing
  view/range path. Cached entries are copied into the destination, never exposed for mutation.
- Immutable part reads use `internal/readerpool`: at most 256 retained raw handles across
  the process, with no root-directory handles retained. Active part pins protect ordinary LRU retention; actual reader
  leases prevent all eviction. Saturation or an in-flight same-key open declines retention;
  the ordinary ranged-read fallback opens only for its I/O. No filesystem open/close runs
  under the shared pool mutex. Mutable unscoped reads keep their existing semantics.
- File publication, deletion and streamed commit rotate affected scopes before and after
  mutation. Per-operation generations namespace cached whole objects and pages, so restored
  same-key columns are visible to future reads while active leases retain their original inode.
  A fallback or cold open crossing a publication boundary fails instead of mixing generations.
- **`backend.OpenReader`** optionally opens a seekable object handle. File handles retain one
  opened generation without reopening/statting each range; closing the root leaves the object
  handle valid. `ReaderMemory` bounds retained state before admission, including any backend
  buffering. Unknown bounds retain the existing range-read path. Cache and telemetry wrappers
  forward the capability; telemetry counts bytes from actual reads and treats EOF as completion.
- **`backend.WriteUncached` / `backend.ReadUncached`** — the escape hatch from that cache for the
  few *mutable* objects rewritten far more often than they are read: the engines' identity sets,
  written when identity changes and read only on recovery. Caching one is pure eviction pressure (at
  real cardinality a single identity object is a large fraction of the budget), and it is the one
  object class where the write-once-immutable premise above does not hold. `WriteUncached` still
  invalidates the key, so a reader never sees a superseded value.
- **A versioned key is never resident.** `ReadVersioned` and `CompareAndSwap` both *invalidate*;
  neither stores. Refreshing the entry with what was just read looks like a free cache fill, and is
  not safe: a read that observed the older value races a rival's winning swap to store, and can land
  last, leaving every plain `Read` served a superseded object. There is no ordering to exploit —
  the value is mutable, which is why it is committed conditionally at all. `CompareAndSwap`
  invalidates on a *lost* swap too: losing proves the object moved under this process, so whatever
  is resident is stale by definition. `bucketindex.Load` reads through `ReadUncached` for the same
  reason, so a plain read cannot repopulate the entry behind the versioned path's back.
- **`backend.Viewer`** — opt-in `ReadView(ctx,key)` returning a **read-only view** instead of a
  copy (a stored value is never mutated in place, so a view survives overwrite/eviction). This
  removes the clone-per-hit that dominated the query-path allocation profile; `backend.ReadView`
  falls back to `Read` on backends without it, and `block.PartReader` reads through it.
- **`backend/bucketindex`** — compact versioned index (part list + per-part time bounds + the WAL
  flush watermarks) in one object, so a stateless reader enumerates and time-prunes a
  tenant's parts without a full `List`. **The watermark is one slot per writer**
  (`WriterEpoch`, format v4), because it is a per-node count of that node's own flushes while the
  index is shared by every replica of the shard: a single scalar means nothing to whichever node did
  not write it, and there is no arithmetic that fixes it — a foreign number below this node's
  replays records its parts hold, above it skips records only this node has. Slots are keyed by
  `engine.Config.WriterID` (the cluster node id; empty is the anonymous single-writer slot, which is
  the pre-v4 scalar) and bounded at `MaxWriters`, evicting by commit generation. A writer with no
  slot — a new node, or one whose slot aged out — recovers 0 and replays what its last checkpoint
  left on disk, never a number that is not its own. Fuzzed + golden-tested. **It is committed through
  `CompareAndSwap`**: `LoadVersioned` returns the index with the version it was read at, `Save`
  commits against that version, and a loser wraps `ErrConflict`. The engines
  (`engine`/`recordengine`, `updateIndexLocked`) run the loop: on a conflict they reload, raise
  their generation above the winner's, record the winner's entries as *foreign* — entries they
  neither wrote nor removed, carried into every later commit so they are never dropped — **open**
  them, and retry, bounded at 8 attempts. Exhausting the bound fails the flush or merge that asked for the commit,
  because a part whose entry never landed is unreachable. A writer whose last load failed refuses
  to commit at all and wraps `ErrFenced`: a version is only safe to commit against together with
  the part set read with it (`engine/ARCH.md`).
- **Part identity is a block *set* plus a level** (`bucketindex.Interval`, `Entry.Level`, format
  v6). A flush writes `{b}` at level 0; a merge writes the union of what its inputs covered, above
  them. **A block is a `(term, n)` pair** (`bucketindex.Block`, format v7): the ownership term of the
  tenure that allocated it and a number within that term. Blocks order by term, then number, and a
  merge across tenures holds each tenure's blocks with the rest of the lower term's number space as
  an ordinary gap. `Entry.Supersedes` is then decidable from identity alone — no index diff, no bookkeeping,
  no data read — which is what lets a repair terminate: by the time a want is serviced the data may
  exist only inside a merged successor, and `Index.Satisfying` accepts that successor as discharging
  the want.
  **The set is the statement of what a merge consumed**, and that is why it is not a hull. A merge
  of the parts on either side of a lost one covers `{1,3}`; a hull `[1,3]` would additionally claim
  block 2, and supersession would then discharge the want for a part whose rows it holds none of —
  silently, with no hole and no counter moving. `Interval` is stored as its bounds plus the
  runs it skips (`Gaps`), so the ordinary contiguous part costs the same three bytes it always did
  and the gap list is the exception. Only the canonical form is valid: a denormalized gap list is
  rejected by `Decode` rather than normalized, since two encodings of one set would break both
  equality and the encode∘decode identity.
  Blocks are numbered from 1, so **the zero interval is unset, not a range covering block 0**: an
  entry written before v5 carries none, takes part in no containment in either direction, and is
  matched by exact prefix until a merge rewrites it. Any inverted, zero-touching or denormalized
  interval is unset by the same rule, so the predicate is total, and such an interval is *written*
  as unset — the safe direction, since an unset one can neither claim rows nor be claimed.
- **A split merge states its lineage jointly** (`bucketindex.Claim`). A merge that writes several
  parts can hand none of them the blocks it consumed: no fragment holds all that data, so a
  single-part successor claim would answer a want with a fraction of the part. The fragments take a
  fresh contiguous run of blocks and carry the consumed set as a `Claim{Blocks, Group}` over that
  run. The claim is **realized only where every member of `Group` is present**, at which point those
  blocks count as covered as if one part held them — `Index.Covered`, which `Satisfying`,
  `Discharging` and `Subsumed` all consult. A merge that consumes a whole group folds the claim back
  into an ordinary interval, so the lineage rejoins rather than staying severed forever.
  A group answer is deliberately *partial*: `Satisfying` names one member, and `Index.Missing`
  names the members a repair still has to fetch, by block.
  **A part holding a group's whole claimed ancestry holds every member's rows**, though it contains
  none of their fresh blocks, so at a higher level it supersedes each member (`Entry.Supersedes`,
  from the member's own claim) and satisfies a want for one. `Lineage` relates identities over a
  whole set of claims: `Subsumes` follows a group split again through the outer one, and
  `Overlaps` says whether two parts may share rows. A split partitions what it consumed, so
  descendants of different members of one group are disjoint; descendants of one ancestor through
  *different* groups — two replicas that split it apart differently — may overlap, and nothing
  short of reading the rows says how. A part covering only some of a group's claim therefore
  overlaps every member while replacing none; no single-part rule resolves it, and repair refuses
  to publish one beside the other (`engine/ARCH.md`, "Repair").
  **A group's claim outlives its members in the lineage catalog** (`Index.Catalog`, format v8). A
  merge that consumes a whole group folds the claim into its output's blocks, and a group split
  again leaves the outer claim on no entry at all — yet a want for an inner member can be answered
  by a successor of the outer ancestry only through that claim. So every commit records the claims
  its entries and wants carry (`RecordLineage`), and `Index.Lineage` — the catalog plus the claims
  still on entries and wants — is what every identity question is answered by: `Satisfying`,
  `Discharging`, `TrimWants`, `TrimHoles` (so `Revokes`), joint coverage (`Covered`, which realizes
  any group the lineage records, transitively), `Subsumed` (every group the lineage records that the
  parts complete, not only the groups some entry still carries) and `Missing` (the members of every
  group derived from a want's rows that no later group consumed, so a member split again is asked for
  through its own split). A joint answer names any part descending through a recorded split, not
  only one carrying a claim: a merge that consumed a whole inner group folded its claim away. The shared repair pass carries the engine's catalog through every index it builds, down to
  commit admission (`internal/repair`). A claim is a fact about rows wherever it was recorded, so
  lineages merge freely: a rebase unions the rival's catalog, a replica installing a peer's index
  keeps its own, and `cluster/partsync` answers a want with the wanting node's lineage beside the
  peer's (`SatisfyingWith`), since the peer may never have seen either split. Only a committed
  claim is recorded: a group run a lost CAS attempt allocated is handed out again, maybe to other
  parts. `MaxLineage` (= `MaxRemovals`) is a target, not a cap: `TrimCatalog` ages the lowest groups
  out first but never one the ancestry of an outstanding want, a hole or a live entry passes through,
  since dropping it could turn a want a successor still answers into absence and then a hole. A live
  entry reaches its whole ancestry, not only its own claim: once it is lost, its want carries only that
  claim, and an outer ancestor's successor answers it only through the rest. The walk shares one
  visited set across the whole part set, so each group is followed once: trimming a catalog 200 over
  the target with 600 live parts over 4200 claims takes 2.7ms, against 1.7ms following only wants and
  holes. One closure per part costs 6.6ms there, and one closure over the union of every part's blocks
  costs 390ms, since growing an interval of thousands of runs rebuilds it on each step. Only
  unreachable claims go; a catalog every claim of which is reached stays above the target, and the
  engine warns once.
  **Every identity question over a lineage goes through one `Relater`** (and `Index.Relations` over
  an index), which indexes the claims' block runs and computes each closure — what a set of blocks
  holds, derives from, or completes — by a work queue that visits only the claims a newly gained run
  meets, and remembers it. A batch then pays for each part's closure once: a commit's `TrimWants`,
  a repair pass, partsync's answers to one peer. The naive fixed point rescans the whole lineage until
  nothing changes, per candidate per want, which a nested catalog near the target turns into seconds
  under the state lock: `TrimWants` of 256 nested wants over a 4000-claim catalog and 100 live parts
  took 6.7s that way and takes 10ms this way.
  Upward-only catalog walks build only the group-run index; the ancestry-block index is built on
  demand for downward relations. An ordered interval walk reuses its search position across runs.
  On a catalog with 16,398 claims and 11.49 million gaps, catalog upkeep takes 395ms and allocates
  18.7MB; eagerly indexing both directions takes 3.30s and allocates 2.73GB on the same snapshot.
  **An entry carries its part's rollup layout** (`Entry.Rollup`, format v8; nil is unknown), so a
  writer checks a rival's layout without opening the rival's part (`engine/ARCH.md`, "Merge").
  **Allocation is the shard owner's alone, and scoped to its tenure**: `Index.NextBlock(term)` is one
  above `AllocatedBlocks`, the persisted high-water mark, and above every block the live entries,
  wants and group runs still name — within `term`, starting at `(term, 1)` for a tenure the index has
  not seen. Scoping is what makes identity unique across writers that never see each other's index:
  a displaced owner and its successor, or two replicas whose lineages diverged, each allocate only
  under their own claim's etcd create revision, which no other claim shares. The obvious alternative,
  one number space with the loser of a CAS re-allocating above the winner, holds only while both
  writers commit to one object; over diverged copies it hands two unrelated parts one identity, and
  every identity relation then treats them as one part. A term below the index's highest one
  continues that term's sequence instead of restarting its own; only a writer with no cluster (term
  0, the prefix's only writer) reaches that, since a clustered one is fenced first (below). The mark is what keeps identity unique over a shard's *whole life* rather than over its
  current contents: the live set shrinks — retention can empty a shard outright, leaving tombstones
  that carry no blocks — and numbering derived from it would rewind and hand a new part the identity
  an expired one held, at which point a stale peer's old part satisfies a want for the new one and
  expired data is committed as a repair. Numbers are claimed by the same `CompareAndSwap`
  that adds the part; a writer rebasing on a rival's index takes the maximum of the two marks — see
  `engine/ARCH.md`, "Block identity is allocated by the commit that publishes the part". No etcd, no
  round trip on the flush path, and it works with the cluster layer absent. Two owners racing a
  handoff over one index resolve through that CAS: one commit lands, the loser wraps `ErrConflict`,
  re-reads, and re-allocates above the winner.
  **One identity written by two tenures resolves to the later one** (`Entry.Term`, format v7). Over
  one shared index the fence below keeps it from arising; over private backends two owners can merge
  the same inputs either side of a handoff, and the two outputs meet through `cluster/partsync` and
  repair. Both cover the same blocks at the same level and hold the same rows, so `Lineage.Subsumes`
  — and through it `Supersedes`, `Satisfying`, `Revokes` and `Subsumed` — lets the higher `Term`
  replace the lower.
- **A clustered writer commits only as the shard's current tenure** (`CheckTenure`, `ErrSuperseded`).
  Before each CAS attempt the engine checks the term it holds now against the term its operation
  began under and the term of the index it builds on. It refuses when it holds no claim (a lapsed or
  fenced lease reads as term 0), when its tenure ended and restarted mid-operation, and when a
  rebase shows a later tenure wrote the index — a rebase never adopts a higher term, so a displaced
  writer never commits under its successor's. A refused commit leaves its output unreferenced, for
  the orphan sweep. A writer with no cluster has no tenure and is not fenced.
  The check reads the claim locally, so on its own it cannot stop a commit that passes it and then
  lands after the claim moved. **A tenure's first commit is what closes that window**: the new
  owner reloads the index and commits it back under its term before any flush, merge or repair of
  the tenure may commit (`engine/ARCH.md`, "A clustered commit is fenced by tenure"). That moves the
  index version, so a predecessor's held CAS either landed first — and is the new tenure's starting
  point — or fails, rebases into the higher term and is refused. The CAS is the only serialization
  point two writers share, so this is also why the guarantee is per index: **over a shared store**
  a displaced writer never lands a commit after its successor's first one; **over private backends**
  (`cluster.Config.PrivateBackend`) each node commits to its own index, nothing orders a displaced
  owner's writes against its successor's, and the protection is identity alone — term-scoped blocks
  cannot collide and an identical identity resolves to the later tenure. What that admits is
  duplicate rows — an old owner's last flush, re-flushed by the new owner from its replica head, or
  overlapping merges — never a collision, a stuck want or a false hole.
- **`Entries → Removed | Wanted`** is the invariant the repair path enforces: a part leaves
  `Entries` only into a tombstone (`Removal`, a deliberate deletion) or into a `Want` (an
  obligation to fetch it back). Conflating the two would make "am I repaired?" unanswerable, which
  is the property the whole repair design turns on; an absence that is *neither* is a consistency
  alarm rather than a repair trigger. `RecordWant`/`SatisfyWant`/`Wants` mirror
  `Tombstone`/`Removals`. `MaxWants` is `MaxRemovals`, deliberately the same number — past it a
  node cannot tell a removed part from a lost one and must adopt a peer's current index wholesale
  rather than repair part by part, so one constant governs both boundaries. `cluster/partsync` is
  that wholesale adoption, and it runs below the want path, so the horizon is reached only by local
  loss of more than 4096 live parts, which the live part count (one per ~1.67 MiB of logical ingest,
  growing sub-linearly) puts tens of TiB away. Unlike
  `MaxRemovals` it **bounds nothing**: a tombstone accumulates for as long as the shard lives and has
  to be cut, while a want is the only record that a part is owed, and it costs the index the bytes
  its entry did, so `Wanted` is bounded by the parts the node has held rather than by uptime.
  `TrimWants` drops only what a live entry discharges; the engines log past the horizon and keep
  every want, because a forgotten want is a repair that never happens and a read that is silently
  short. A want carries the lost part's own time bounds, so `Want.Overlaps` answers the
  read path's question — is *this* window short? — and an unrepaired shard stays readable outside the
  range it actually lost. A want with no bounds at all names a part of unknown extent and therefore
  covers everything: a want is a claim of ignorance and errs wide.
- **The repair seam's types live beside the want.** `PartFetcher` and `FetchResult` are made of
  `Want`, `Entry` and `WantOutcome`, and `RepairStats` counts their outcomes. Both engines alias
  all three, so one fetcher serves a metric and a record engine with no per-engine result type to
  re-label.
- **A hole is an entry, not a side list.** When no owner can supply a wanted part, the owner commits
  `Entry{Hole: true}` at that part's identity (`RecordHole`): the hole enters `Entries`, the want
  leaves `Wanted`, and the monotone `Index.LostParts` rises — one mutation, so one CAS commit
  carries all three or none of them. The flag lives on the entry because every reader already
  carries the entry: a read path that forgot to join a side list would see an ordinary empty part
  and answer short, which is exactly the silent loss the acknowledgement exists to prevent.
  `Entry.Data()` is the one-word test, and `Index.Holes()` the enumeration.
- **A hole discharges a want; it never satisfies one.** `Index.Satisfying` admits only data-bearing
  entries — it is the question a peer is asked, and answering it with a hole would spread an
  acknowledged loss from one owner to the next. `Index.Discharging` is the weaker question, "is this
  obligation over", and is what `TrimWants` uses so reads resume once the loss is acknowledged.
- **A hole is revocable.** The commit is not cross-replica atomic (unlike ClickHouse's
  `createEmptyPartInsteadOfLost`, which checks non-existence on every replica in one transaction),
  so an owner may acknowledge a loss while a peer still holds the data. `Revokes` therefore replaces
  a hole with any data-bearing entry at the same prefix or any successor containing its blocks,
  `TrimHoles` also with a complete split group jointly covering it (the answer `Satisfying` gives the
  hole's want), and `TrimHoles` runs on every commit — so a repair fetch, a rival's adopted entry and a merge all
  revoke it as a side effect. `NextBlock` counts a hole's interval, because the part it stands for
  may yet come back and two parts must never claim one identity.
- **`LostParts` is monotone and cluster-visible.** It is carried forward across commits and raised
  to the maximum on rebase, never lowered — a revoked hole leaves the count where it was. Data loss
  is a fact, not a level: a per-node gauge that a restart or a successful repair clears erases the
  only record that a range of a shard was ever acknowledged as gone. It follows ClickHouse's
  `/lost_part_count`.
- **Format v8 is a hard read break.** `Decode` rejects any version above the one it knows, so
  reading is backward compatible (v1–v7 still decode, unset fields ordering below everything a
  writer produces) but **writing is not**: a node on pre-v8 code fails on the first v8 index it
  reads. Every node that reads a given index must be upgraded together. The path differs by
  deployment and both matter — on a shared backend every node reads the same index object, and in
  `PrivateBackend` mode `cluster/partsync` reads its peers' indexes.
  **A v7 index knows no layout and no catalog.** Every entry's layout is unknown until a writer
  opens the part and its next commit records the manifest's; the first v8 commit catalogs the claims
  its entries and wants still carry. A layout rides behind a flag bit in the entry's flag word, so
  an unknown one costs nothing; the catalog is canonical like the rest — sorted, deduplicated,
  bounded — and `Decode` rejects any other form.
  **A v6 index is term 0 throughout**: its blocks, its entries' and wants' writing terms and its
  high-water mark. A clustered tenure then allocates from `(term, 1)` above all of it, and a writer
  with no cluster continues term 0's numbering where v6 left it. An interval's lowest block number
  leads its encoding, so a valid set never starts with the zero byte an unset one is written as.
  Two things migrate from v5. A **v5 interval is a hull**, and what it actually covered is unknowable once
  decoded, so it is read as the contiguous set of its bounds — the meaning it had when it was
  written. Such an entry can still claim a block no part held, exactly as it did under v5; a merge
  rewriting it produces an exact set, so the defect drains as the shard compacts rather than being
  retro-fixed. A **v5 index carries no high-water mark**, so `NextBlock` falls back to the live set
  and behaves exactly as v5 did until the first v6 commit seeds the mark from what that index still
  names. A shard already emptied under v5 therefore restarts its numbering once, and never again —
  the tombstones a v5 index left carry no blocks, so there is nothing better to seed from.
  **Pre-v5 entries are untouched**: no interval, no claim, exact-prefix matching, and
  `planMergeBlocks`' mixed path still inherits the union of whichever inputs do carry one.
- **`backend.ReaderAt`** — optional `ReadAt(ctx,key,off,n)`, the read counterpart of
  `ObjectCreator` and the reason a query touching a few granules no longer pays for the whole
  column (`block/ARCH.md`, "Reading a column by range"). The range is **clamped to the object's
  end**, so a reader takes a trailer without first learning the size — one round trip, not two, and
  a short result is not an error. `file` uses `pread`, `s3` a `Range` header (via the optional
  `RangeObjectStore`, so a fake need not), `Memory` a copy of the range rather than of the object.
  `backend.ReadAt` falls back to reading the object and slicing, so callers range unconditionally
  and a wrapper that forgets to forward costs bytes rather than correctness. The read cache serves a
  range from a resident whole-object entry and otherwise forwards **without caching** — going
  through the loading path would fetch the whole object to answer a range, which is the cost being
  avoided.
- **`backend.RangeHinter`** — optional `RangesNatively(ctx,key)`: whether a ranged read of *this
  object* costs the range. `ReaderAt` is a method set and cannot say that a backend ranges some
  objects and not others, yet the EC wrapper does exactly that — a converted object is reconstructed
  whole on every ranged read. `backend.RangesNatively` asks the hint and otherwise falls back to the
  type check; `block`'s sequential scan uses it to choose one whole read over a read per window.
  Wrappers forward it, and the read cache answers for its inner store, which serves every ranged miss. S3
  answers by its store: `ReaderAt` is always present there, but without `RangeObjectStore` it reads
  the whole object.
- **`backend.Sizer`** — optional `Size(ctx,key)` for byte accounting (used by `PartsDetailed`);
  `backend.SizeOf` and forwarding wrappers may fall back to a full read. **That fallback is a trap on the
  ranged read path**: a wrapper that hides `Sizer` would make opening a column read the whole
  column to learn its length, silently undoing the ranging. The manifest records each column's size
  (`flagBytes`) so the common path never asks.
- **`backend.NativeSizer`** — optional metadata-only `NativeSize(ctx,key)` with an explicit known
  flag. `NativeSizeOf` returns unknown without reading when absent; neither `Sizer` nor ranged-read
  support proves that promise. File stats and Memory lengths answer natively. Cache, instrumentation
  and test wrappers forward the inner answer, including unknown, without consulting `SizeOf`.
  Admission planning uses this before reserving memory; ordinary `SizeOf` keeps its read fallback.
- **`backend.ObjectCreator`** — optional `CreateObject(ctx,key) → ObjectWriter`, an object built
  incrementally: `Write` appends, `Commit` publishes atomically (nothing is visible under the key
  before it), `Abort` discards and is a no-op after a commit. `file` implements it with the same
  temp+fsync+rename+dirsync it writes whole objects with, so the bytes reach the filesystem as they
  are produced; `s3` implements it with a **multipart upload** (below); `Memory` does not, and
  `backend.CreateObject` buffers into a single `Write` for it, so callers stream unconditionally.
  Several writers may target one key — that is how a part's rival codecs race, only the winner
  committing. It exists for the one object class far
  larger than the writer wants resident: a merged part's column (`block/ARCH.md`, "Two writers").
  The interface carries a **second method, `StreamsWrites() bool`** — the *sizing* question, which
  the merge cap prices part size against (`engine/ARCH.md`) — because the two are different
  questions and only one of them is about the method set. A wrapper implements `CreateObject`
  unconditionally (forwarding through the helper is correct over any inner, and a wrapper usually
  has to wrap the returned writer anyway — the read cache invalidates on commit, the metered backend
  counts there), and answers `StreamsWrites` for the backend beneath it. **Making the claim a value
  is what keeps it honest:** a wrapper that omits it does not compile, where a wrapper that forgot
  to add itself to a per-capability variant type compiles and lies. `NodeLocal` is the same shape
  for the same reason. The alternative — a wrapper type per capability it forwards — costs
  2^capabilities types per wrapper to guard a bug that this removes outright.
- **`s3.MultipartObjectStore`** — optional on the `ObjectStore` seam beside `RangeObjectStore`
  (`CreateMultipartUpload`/`UploadPart`/`CompleteMultipartUpload`/`AbortMultipartUpload`), and what
  makes `ObjectCreator` available over S3. The writer accumulates **8 MiB** before starting an
  upload at all — above S3's 5 MiB minimum part size, and far enough above it that a large column
  stays well inside the 10,000-part limit — so every small object (marks, manifest, watermark,
  small columns) commits as one `PutObject` and creates no upload. The conditional put is **never**
  multipart: it is the bucket-index and manifest commit point, and a multipart complete carries no
  precondition. `retryStore` wraps the capability and **returns it beside the store** rather than
  folding it into the store's type, and `s3.Backend` holds the store, its ranged reads and its
  multipart uploads as three fields resolved once at construction — which also keeps an interface
  assertion off the ranged-read path a merge takes per frame. `UploadPart` retries freely (a part number names its
  slot, so a re-send replaces itself) while `CompleteMultipartUpload` retries only where the request
  provably never reached the server, the conditional put's rule — S3 can answer a complete 200 with
  an error body, so an uncertain result does not say whether the object became visible. `Abort`
  detaches its context's cancellation, because the merge that aborts is usually the merge whose
  context just died.
  **An incomplete upload is not an object**: it appears in no listing, so no orphan sweep can
  reclaim it, and the bucket's `AbortIncompleteMultipartUpload` lifecycle rule is the only thing
  that ever does (`ADMIN.md`).
- **`backend.WriterMemorySizer`** — a metadata-only bound on one incremental writer's owned
  workspace. File writers price their fixed buffer and retained paths; cached backends add their
  invalidation metadata. EC wrappers forward the unchanged raw writer's hint. Unknown bounds retain
  existing whole-object encoding paths; streaming support alone
  is not a memory bound.
- **`backend.DeferredSyncer`** — optional `WriteDeferred`/`CreateObjectDeferred`/`DeleteDeferred`
  plus `SyncPrefix(prefix)`: a part's objects are made durable once, not one by one. **A part is
  unreachable until the bucket-index CAS names it**, so its objects need to be on the disk before
  that commit and no earlier; the engines and `cluster/partsync` write every part object deferred and
  call `SyncPrefix` on the part after its last sidecar, before any index can name it. `file`
  still fsyncs each object's bytes, skips the directory syncs, and `SyncPrefix` syncs the part's
  subtree children-first and then the unknown ancestors — stateless, so an aborted part leaks
  nothing. A part costs N file fsyncs plus ~3 directory syncs instead of ~2N+2. Until `SyncPrefix`
  a power cut may keep any subset of the names, a manifest without its columns included; that is
  an orphan with a manifest, which only the open-time sweep sees before anything is served.
  **Every helper falls back to the synchronous operation** (and `SyncPrefix` to nothing), so a
  wrapper that drops the capability loses the saving, never durability, and `Memory`/`s3` need
  nothing. Wrappers forward all four together (`Cached` with the same invalidation rules as
  `Write`/`Delete`, the metered backend under the `write`/`delete` labels). `faultbackend` and
  `backendtest.Capacity` forward none. **Deletes** (`block.DeletePart`) remove the manifest first and
  durably, one directory sync that retires the part, then everything else deferred: a resurrected
  object has no manifest, so no reader or `partsync` peer listing takes it for a part, and the owner's
  open-time sweep removes it. A `RefreshReplica` or `ReadOnly` handle, or a prefix with no index
  that is never loaded, does not sweep, so there it is leaked space until an owner open. The EC
  wrapper deletes synchronously: a converted part's commit marker is its `ecmeta` sidecar, and a manifest
  past the full-copy floor is sharded, so the top-level manifest is not what retires it.
- **`backend.NodeLocal`** — optional `IsNodeLocal()`, implemented by `Memory` (a process heap) and
  `file` (a directory tree), not by object stores. It reports the *medium*, and a `file` root on a
  network mount answers true as well — which is correct rather than imprecise, since a shared mount
  is not a supported shared store (`CompareAndSwap` is process-local there; see `file/cas.go`). Its
  one consumer is the `Open` diagnostic for a cluster node whose backend looks private while
  `cluster.Config.PrivateBackend` is unset — the configuration in which no flushed part ever
  replicates and the gap reads as real absence. Being a heuristic is why that is a warning and not a
  refusal. **A wrapper must forward it** (`Cached` does), or a wrapped local disk looks shared and
  the diagnostic goes quiet on exactly the deployment it is for.
- **`backend.LocalDir`** — optional `Dir()`, implemented by `file` (its absolute root). Its one
  consumer is `Open`, which refuses a `WALDir` overlapping that directory: the backend owns every
  file under its root (listing, orphan sweeps, retention, empty-directory pruning), so WAL segments
  there are exposed to all of it. An object store has no directory and is unaffected. **A wrapper
  must forward it** (`Cached` does), or a wrapped file backend accepts the overlapping layout.
- **`backend.SpaceReporter`** — optional `FreeSpace(ctx)`, implemented by `file` (statfs, and
  reporting the *unprivileged* figure so the root reserve is never counted as usable). The merge
  engine sizes its output parts against it instead of a constant, so part size tracks the disk the
  data lands on. `backend.FreeSpace` returns `ErrSpaceUnknown` for a backend without it — `Memory`
  and object stores, where local free space has no meaning — and the caller then falls back to its
  configured ceiling. **A wrapper must forward it**: `cachedBackend` does, or every cached backend
  would silently lose the capability.
- **`backend.InodeReporter`** — optional `FreeInodes(ctx)`, implemented by `file` (the same statfs).
  It is a **separate axis, not a refinement** of `SpaceReporter`: a part is many small objects, so an
  inode table can exhaust with the disk half empty, and the failure is byte-indistinguishable from a
  healthy volume. A filesystem that allocates inodes dynamically (btrfs, some tmpfs) reports a zero
  total and so returns `ErrSpaceUnknown` — no ceiling to report is not "none left". Windows has no
  inode table, so only the byte axis binds there. Same wrapper rule.
- **`backend.ErrNoSpace`** is the sentinel every out-of-room failure carries: a capacity check that
  refused, and the ENOSPC a write returned. The engines' disk guard
  (`internal/diskguard`, see [`../engine/ARCH.md`](../engine/ARCH.md)) latches on it and the ingest
  path rejects with it, so an embedder tells an exhausted node from a transient backend fault with
  one `errors.Is`.
- **A production wrapper has exactly its inner backend's capabilities.** `Cached`, the metered
  backend and the EC wrapper implement every capability method unconditionally, forwarding through
  the package helper, and answer each value claim (`StreamsWrites`, `IsNodeLocal`, `RangesNatively`,
  the capacity reports) for the backend beneath. A dropped capability fails silently — every helper has a
  fallback — so one table (`TestWrappersForwardExactlyTheirInnerCapabilities`, root package) probes
  every capability through every wrapper by behavior, not type assertion, in both directions: over
  a backend that has it, the inner fast path must be reached; over one with none, no claim may
  appear. The EC wrapper's synchronous `DeleteDeferred` is the one listed exception. `s3`'s
  `retryStore` holds the same rule on the `ObjectStore` seam, pinned per range × multipart combination.

## Stateless read path

A fresh process serves what a previous one flushed, from the backend alone:
`Engine.LoadParts` rebuilds the part set (bucket index) and the identity index (durable series
object); `Storage.Open` → `recover` discovers tenants by their bucket-index objects and loads each
(no-op when ephemeral). The **unflushed head** comes from the WAL instead — see
[`../wal/ARCH.md`](../wal/ARCH.md).

Descriptor exhaustion (`EMFILE`/`ENFILE`) permits one bounded idle-eviction retry:
current-generation handles with no actual reader lease may be evicted even while their
part is active. Actual opened leases remain protected. If a repair races a later reopen,
the generation fence reports a changed-object error instead of mixing metadata and bytes.

Catalog v10 adds exact retired series-root bindings. Catalog union merges retirements first and
filters active roots, preserving compaction across CAS retries. v9 catalogs remain readable and
are emitted until the first retirement; pre-v10 readers reject compacted catalogs. Every reader
and writer of a standalone SeparateSeries store must be upgraded before its first compaction.
