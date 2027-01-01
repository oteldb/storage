# `cluster/` — L0 distribution

Optional. Single-node must work with this layer absent. Coordination is **external and minimal**:
etcd for membership and compaction claims, backend CAS for commits — no homegrown Raft.

**Exception to the "embedder owns transport" rule:** this layer ships its own node-to-node HTTP
transport (replicate, primary-write, read, enumeration, partsync endpoints). The ingest/query data
plane stays transport-free.

## `ring` — placement

Rendezvous / highest-random-weight hashing: a node's score for a key is `xxh3.HashSeed(key,
seed(nodeID))`, `Lookup(key, rf)` returns the owners (primary first). Three properties:

- **Deterministic, coordinator-free** — every node computes the same owners from the membership
  list alone, so routing needs no lookup table on the hot path.
- **Minimal movement** — an add only ever steals a replica slot *to itself*; a removal only
  redistributes *its* keys (property-tested).
- **Failure-domain spreading** — `Lookup` takes the highest-scoring node of each not-yet-used zone
  first, filling remaining slots in pure score order. With zones unset the result is exactly
  score-ordered top-`rf`, so it costs nothing until an operator sets them. `LookupBalanced`
  generalizes this to a domain **hierarchy** (`Node.Domains`, coarsest first: rack, server, node),
  minimizing shards per domain at each level — what EC needs.

The `Ring` is immutable (`With`/`Without` return a new one).

## `etcd` — membership & ownership

`Join` registers under a **lease** and watches the member prefix; each change rebuilds the ring
into an `atomic.Pointer`, so `Membership.Ring()` is a lock-free read. A crashed node drops out of
every peer's ring within the TTL. etcd distributes membership only — placement stays local.

Registration is **maintained, not one-shot**. A stall longer than the TTL loses the lease and etcd
deletes the member key, which is indistinguishable from a crash to every peer — so a live node
watches for its own disappearance (the keep-alive channel closing, or its own id in a `DELETE`
event, which is a contradiction) and re-registers under a fresh lease, with backoff. Compaction
claims hang off that lease, so `Membership.OnRejoin` rebinds `Ownership` to the new one
(`SetLease`, which also drops the held set the dead lease took with it).

The **watch** is maintained the same way. etcd cancels a watch of its own accord — a compacted
start revision above all, which is what an outage longer than the compaction interval leaves —
and clientv3 reconnects a broken stream but does not resubscribe a canceled one. A cancellation
is answered with a fresh snapshot (taken whole: a stream that ended left an unknown number of
changes unseen) and a new watch from its revision, with backoff; otherwise the member set would
freeze at its last view and never resynchronize, silently routing to peers that had left. The
snapshot doubles as a second eviction check, since a key deleted while nothing was watching
produces no `DELETE` for anyone to see. This applies equally to `Watch` observers, whose only
membership input is that stream.

An absent node **keeps serving reads**: it still holds its shards, and a secondary's head is
memory-only, so restarting it would trade a routing problem for lost writes and a read gap on every
node at once. The state is reported instead — `ClusterStats.SelfAbsent`/`Rejoins`, the
`storage.cluster.self_absent` gauge, and a warning log — while the routing tier's readiness gate
reports the routing side.

`Ownership` is the **rebalance executor**: exclusive compaction claims via etcd CAS bound to the
node's lease. `Reconcile` is stateful and minimal-move — it tracks held shards and writes only to
acquire a wanted-unheld or release a held-unwanted shard, so steady state is **zero round-trips**;
retrying the wanted-unheld acquires each pass is what converges a handoff. It records the enacted
plan (`LastPlan`) for operator preview. In cluster mode the maintenance loop flushes/merges **only
owned shards**, so a shard's parts are written by exactly one node even during ring-disagreement
windows — the claim arbitrates.

`Ownership.Ensure` performs targeted acquisition and records its term without releasing other
shards. Acquisition bookkeeping is serialized with lease replacement and `Forget`.

Reconcile input discovers shards; omission from a stale engine snapshot does not revoke a claim
while the ring still names this node primary. Explicit release and ring movement do.

`Release` forgets locally before its guarded delete, even if the response fails. Failed releases
remain pending for reconciliation to retry; successful acquisition cancels that pending release.
Lease replacement and `Forget` clear both sets. Acquisition and release compare node id and lease.

A claim's identity is the pair **(node id, lease)**, not the id alone. A crashed node's lease
outlives its process by up to the TTL, so a node restarting under the same ring id — or rejoining
under a fresh lease before the old one lapses — finds a claim carrying its own id bound to a lease
that is about to be revoked. Adopting it on the id alone would hand the node a claim etcd deletes
at that expiry: the shard then has no claim (invisible to the claims-based discovery
`bootstrapGainedTenants` uses, and free for any peer to acquire) while the node's local `held` set
still says it owns it, and `Reconcile` never rewrites a shard it believes it holds. `Acquire`
therefore drops such a key under a value+lease guard and recreates it under the live lease. That
also makes the restart a real new tenure: the recreated claim takes a higher term, so the
incarnation's writes outrank the dead one's.

The term is also what scopes a tenure's **part identity** and **fences its commits**: blocks are
allocated as `(term, n)`, and an engine refuses to commit once `Ownership.Term` no longer reports the
term its operation began under, or once the index it builds on carries a higher one
(`backend/ARCH.md`, *Part identity*). A new owner's first commit re-establishes the index under its
term before anything else of the tenure commits. What that buys depends on the mode:

| mode | what orders a displaced owner's commits against its successor's |
|---|---|
| shared store | the index CAS: once the successor's first commit lands, a predecessor's held commit fails and is refused, and one that landed earlier is the successor's starting point |
| `PrivateBackend` | nothing: each node commits its own index, so the protection is identity — term-scoped blocks never collide, and one identity written twice resolves to the later term |

A handoff therefore never stalls a shard: the new owner flushes and merges with the freshest view it
has. The cost is duplicate rows, never a collision — in either mode, an old owner's last flush that
no replica mirrored is re-flushed by the new owner from its replica head, and over private backends
two owners' overlapping merges either side of the handoff both stay.
`Storage.Close` therefore flushes every engine it owns *before* leaving the cluster, while the claims
still hold; after leaving, the engines' final flushes are refused and their heads stay in the WAL.

Tests boot etcd through **`cluster/etcd/etcdtest`**, which binds its listeners to port 0 and reads
the client port back from the socket. Probing a free port and releasing it for etcd to bind is
racy: anything, including etcd clients' own ephemeral ports, can take it in between. Only
`Server.Restart` rebinds a known port, since clients must find etcd where it was. `etcdtest` must
not import `cluster/etcd`, whose internal tests use it.

### Lease fencing — the boundary on acting as primary

A node that stops renewing its lease keeps a ring frozen at its last etcd view, so it goes on
resolving itself as the primary of shards etcd has already handed elsewhere. Its `held` set is
local and only cleared on rejoin, so the belief outlives the fact by exactly the window that
matters. Ordering survives this — a takeover acquires at a higher etcd revision, so a displaced
writer's indexes never supersede — but an acknowledged write does not: it is replicated to owners
that are no longer in the real ring, and read by nobody.

So a claim expires **locally, on a deadline the node computes for itself**:
`Membership.FenceDeadline()` is the last keep-alive etcd answered plus the TTL, less `FenceMargin`
(clock error plus the delay in noticing; 5s against the 30s `DefaultTTL`, clamped to `ttl/3` so a
short-TTL cluster is not fenced permanently). Past it `Membership.Fenced()` is true and
`Ownership` disclaims everything: `Term` reports not-held, `Owned` is empty, `Reconcile` is a
no-op. The `held` set itself is kept, so a lease confirmed again — the same lease, no rejoin —
resumes the claims in place.

Rejoin keeps the node fenced until its ownership callback has discarded the old lease's claims.
`Term` and `Owned` recheck the fence after waiting for the ownership mutex.

The gate is deliberately **not "can I reach etcd"**. A node that cannot reach etcd but is still
inside a live lease can serve as primary when its ring placement and tracked claim still agree; a node whose lease has lapsed is wrong
whether or not etcd is reachable. The cost is stated plainly: an etcd outage longer than the TTL
does stop ingest cluster-wide, because no node can distinguish "etcd is down for everyone" from
"I am the one partitioned" — and in the second case someone has already taken over. A blip shorter
than the TTL costs nothing.

Fencing suppresses the **primary role only**:

- **Writes** — `primaryWrite` refuses with `cluster.ErrNotPrimary` (HTTP 409, like a read's
  `ErrShardAbsent`, so the origin can tell "ask someone else" from "this node is broken"). The
  write fails at its origin instead of being acknowledged and then withheld.
- **Replicated writes** are still applied: they come from a primary that *can* prove its claim,
  and that primary is the authority.
- **Reads** stay served — they have their own disclaim path (`canAnswer`), and a stale read is a
  lesser fault than a lost write.
- **The unflushed head is kept**, neither dropped nor flushed. Dropping loses writes that were
  properly replicated when they were acked; flushing writes parts under a tenure that has ended,
  which the shard's new owner never tombstones. It flushes when the node can prove the shard is
  its own again.

Every path that can write a shard's parts asks the same question — *does this node hold the
shard's claim?* (`Storage.claimsShard`, which `Ownership.Term` answers as not-held both for a
shard claimed elsewhere and for anything while fenced). The maintenance cycle's reconcile, the
size-triggered pressure sweep (`flushPressured`) and the operator's `Admin.Flush`/`Compact` all
gate on it. The claim, not ring primacy: the ring is a node's own membership view and freezes
when it loses etcd, so a displaced node still resolves itself as primary. A pressure sweep never
reconciles — it reads the claim it already holds, so a size trigger costs no etcd round trip and a
node that has not reconciled yet simply keeps its head until the next cycle; the admin path, which
an operator can call on a node opened moments ago, reconciles once before refusing.

The residual is bounded and named: writes acked between the instant the lease was actually lost and
the deadline. That is a parameter (`FenceMargin`), not "until someone notices".

## `replica` — quorum replication

`Replicate` fans an opaque payload to a key's owners and returns once a quorum has applied it,
erroring early when quorum becomes unreachable; non-quorum owners still receive it so replicas
converge. `ReplicateQuorum` takes an explicit ack count (the primary already holds one durable
copy, so it needs `RF/2` more). The replicator is **decoupled from the ring** — the caller maps
owners→addresses — so routing and quorum logic test against a fake transport.

Compact metric replication has its own versioned endpoint. The receiver checks the exact committed
dictionary before applying samples. An unavailable dictionary or endpoint retries the self-contained
payload for that peer. An ambiguous transport failure follows the ordinary quorum error path.

The caller's context bounds only the **wait**. Each send runs on a context that keeps the caller's
values (trace, logger) but not its cancellation, ended by the send timeout
(`Config.ReplicaSendTimeout`, default 10 s) or by the replicator's `Close` (called after the
node's server has shut down, so no handler is still starting sends). On the routed path the caller's context is the HTTP request's, canceled the moment the
primary answers; a send that rode it would be cut for every secondary slower than the quorum, so a
merely slow replica would miss nearly every acknowledged write and serve short hedged reads until
the next flush mirrored the parts. An acknowledged write therefore guarantees quorum durability
*and* an in-flight, timeout-bounded delivery attempt to every other owner.

Two consequences follow from detaching the send. The send timeout bounds the **quorum** sends too,
so it — not the caller's write deadline — is what a quorum wait against a slow peer fails on; it is
configurable for that reason. And a write that returned an *error* can still land on a peer within
that window, so a client retry re-appends rows the store does not deduplicate (#572).

## Write path — primary-authoritative

Metric writes routed within the receiving process borrow projected point identities through
primary admission. Remote shard groups use the framed write request. Both paths check the
current primary claim, apply the shard's limits, and use the accepted set for replication.

A write is framed with its tenant + signal byte and routed to the shard's **ring-primary**, the
single authority. Before applying data, the receiver requires its local ring to name it primary,
a live lease and a tracked compaction claim. A cold shard attempts a targeted claim CAS before any
engine is created, bounded by `RetryConfig.PerTryTimeout` (or the default retry timeout when unset).
Warm writes consult in-memory ownership; that lookup shares the reconciliation mutex, so it can wait
behind reconciliation I/O. A peer's claim or misrouted request returns `ErrNotPrimary` without applying data.

`ErrNotPrimary` is propagated to the caller. The conservative write policy retries only proven
connection failures; it does not automatically reroute refusals or retry ambiguous applied writes.
The gate authorizes entry to `ApplyPrimary`, not an atomic lease pin through apply and quorum
replication: ownership changes after entry retain the existing in-flight durability semantics.

The primary then applies it via `ApplyPrimary` (the *only* OOO and admission decision
for the shard), re-frames the **accepted** set, and replicates that verbatim to secondaries
(`ApplyReplicated`, no re-check — the way WAL replay trusts the log). Every replica therefore
receives the same accepted set from one authority: replicas converge even under concurrent writers
and the reject count is exact, flowing back into `Accepted{Accepted, Rejected, RejectedReason}`.

Metric replica RPCs can carry an optional batch tag with the primary term, stream incarnation,
and sequence assigned by the writer after acceptance. The tag is transport metadata for tracing
and future coverage accounting. It leaves the existing WAL-framed body and exact trim unchanged.

The primary also **logs** the accepted set to its own WAL, which is what the quorum's "one durable
copy at the primary" rests on: a restart replays its unflushed head instead of coming back as a ring
owner that answers with everything since its last flush missing. So a clustered node on a durable
backend requires `WALDir` — `Open` refuses the combination. Secondaries hold the head in memory only
(they neither flush nor checkpoint, so a log there would grow without bound); a secondary that
restarts catches up from the shard's parts.

The metric primary writes self-contained frames for the wire. Its local WAL copy skips a
descriptor frame when a successful earlier append recorded it in the same segment.
A segment rotation, seal, or repair therefore starts with full descriptors again.

## Read path — owner-aware fan-out

`/internal/logs/severity-present` returns one boolean for an unfiltered log shard and inclusive time
window. The caller checks shard owners and stops at the first true result. An older owner's missing
route signals that the caller should fall back to the projected read.


An owner serves locally with full matcher pushdown. A non-owner fans out to owners, **hedged**
(first owner immediately, a second raced once it is slow or returns a retryable error). A peer's
HTTP status survives wrapping. A 429 or 5xx permits another attempt. A 422 stops the read because
every owner would refuse the same over-budget query. A shard disclaimer or a 404 from an older
owner missing the window aggregation endpoint still allows failover. The read policy also permits
another attempt for transport errors without a status.

Ownership alone is not enough to serve: the ring and the data can disagree — a node promoted into
the owner set by a rebalance holds nothing until it backfills, and a node whose membership view lags
the writer's derives a different owner set entirely. So a read resolves to a **holder**: a node that
owns a shard but has no engine for it routes to the shard's other owners instead of serving its own
empty copy, and a peer asked for a shard it does not hold answers `ErrShardAbsent` (HTTP 409, not
404 — an unknown endpoint must stay distinguishable) rather than an empty success. An absent answer
is a failover, not a result; only when *every* owner disclaims the shard does the read report empty.
Both the local skip and the all-owners-absent case are metered (`storage.rpc.shard_absent`) and
logged, since either means committed data is temporarily unreachable from this node.

**Holding a shard is not the same as being able to answer for it.** A node that restarts without
recovering the shard's head — a secondary's head is never logged, so a restart always loses it — or
one a rebalance just handed the shard to, comes back with the flushed parts alone. It is a ring
owner, and one owner's answer is taken as complete, so serving it returns a hole nothing can see.
Such an engine carries a **read gap**: it disclaims (the same `ErrShardAbsent` failover) any query
reaching at or past the newest timestamp its parts held when it came back, and serves everything
older locally. The bound is in the data's own time domain, not the wall clock, so it holds for
backfilled ingest; it is inclusive because the lost head may hold more rows at that same timestamp.
The gap closes when the parts advance past it, which only a flush by the shard's compaction owner
does — a merge preserves its inputs' time range and so cannot close it by accident. Metered as
`storage.rpc.shard_incomplete` and reported per shard in `Inspect` (`ADMIN.md`). The cost is
conservative in one direction only: a node whose head was genuinely empty still fails over for
recent windows until the next flush.

A **want** — a part the shard's index names that this node cannot read and repair has not got back
(`backend/ARCH.md`) — is the same statement about a different range and takes the same route. It
carries the lost part's own time bounds, so only a query reaching into that range disclaims; the rest
of the shard is served here as usual. It ends when repair fetches the part back, or when the loss is
acknowledged as a hole — which discharges the want — so failing reads is bounded by repair or by an
operator accepting the loss, never open-ended.

A **fenced** engine — its last index load failed (`engine/ARCH.md`) — disclaims the whole shard, not a
window: its part set is the one from its last good load, and whatever the stored index gained since
is exactly what it cannot see. It ends when a load succeeds, or when a part that stayed corrupt is
handed to repair as a want, which narrows the disclaim to that part's range. A store without the
cluster layer does not disclaim a fenced engine: with no owner to fail over to, the old part set is
the best answer there is, and the fence is reported as a health error instead (`ADMIN.md`).

**The two disclaims are not the same fact, and they end differently.** Both fail over, and in a
cluster that is usually the end of it: a complete owner answers and the query succeeds. The
difference bites only when *every* owner disclaims. "No owner holds the shard" means it has no data
anywhere, and an empty result is the truth. "An owner holds it and knows it is short" has no complete
answer anywhere, and the read **fails** — Mimir's stance, and the alternative is Loki's, where a
chunk the index names but storage lacks yields a short result with no error and nothing downstream
can tell. Serving with a partial flag was rejected for the same reason: the flag has to survive the
whole query path, and any consumer ignoring it gets a wrong number.

`cluster.ErrShardIncomplete` is what carries that. It unwraps to `ErrShardAbsent`, so every failover
site branching on that sentinel keeps working unchanged and no new call site has to remember a second
condition; it crosses the wire as its own status (HTTP 410) so the origin can still tell them apart.
`cluster.Disclaims` is the one place they are told apart — a fan-out tallies each owner's answer
through it and asks `Empty` (may answer empty) or `Failed` (must fail the read), rather than
re-deriving the rule per site. A peer too old to send 410 falls back to 409 and the read collapses to
empty as it did before, so a mixed-version cluster degrades rather than breaks. The failed read is
metered as `storage.rpc.read_incomplete`, which unlike `shard_incomplete` (a failover the query
survives) is user-visible unavailability.

A node coordinating against its own shards folds its **own** disclaim into that tally, so a fan-out
where the one remote owner holds nothing does not read as "nothing holds this shard". With no peer at
all — a single-node cluster, or every peer filtered out of the owner set — the read fails here, which
is the same policy with the failover removed; serving the local engine there would answer the query
short with no error. This holds for every fan-out alike: the fetch (`gapFetcher` → `hedgedFetcher`),
the aggregates (`shardAggregateWith`) and the enumeration RPCs (`hedgeOwners`, whose denominator is
remotes plus self), because an empty listing is the same short answer as an empty fetch.

A store opened without this layer keeps the same rule with no failover at all. Its facade reads go
through the same `canAnswer` — wrapping an engine's fetcher only while it has wants, as the seam
builder here does — and a read overlapping a want fails. The want ends there too, because the store
acknowledges its own losses (`engine/ARCH.md`, "A store without a cluster layer is its own complete
owner set"); a read-only handle never does, and keeps failing.

The guard has one implementation per RPC and both callers reach it through the same function: the
node coordinating a query against its own shards calls the very code that serves a peer's request,
so a coordinator cannot serve an engine the peer path would have disclaimed. The alternative — a
placement check followed by a direct engine call — is what makes the answer depend on which node was
asked, silently and without an error, and it is unreachable by construction only if the local seam
has no route to the engine that skips the guard. Profile symbols take the same guard over the
resolver's window: a sample's symbols live in its part (or in the head beside it), so a lost head
takes them exactly where it takes the samples, and a gap disclaims the symbols wherever it disclaims
the samples. A whole-store read (zero window) overlaps every gap.

Matchers are opaque Go closures and **not serializable**, so the RPC carries the tenant
+ window and the requester **re-applies the matchers** to the returned superset (which the contract
permits). Re-applying is `fetch.Filter` / `fetch.MatchesSeries` — one implementation on the seam,
shared by the node's fan-out and by `router`, since a superset every consumer must narrow the same
way is a shared obligation, not a per-consumer one. Missing labels are offered as
`signal.EmptyValue` on both sides, so opaque absent/negative predicates preserve the local answer.
**Equality is the exception**: `fetch.Matcher` may carry a serializable `EqualMatcher`
spec, forwarded and pushed down on the peer, so a non-owner read narrows by `__name__` instead of
pulling the whole window. A `fetch.Condition`'s `Equal` hint rides along the same way, in its **own**
request field: it names a record column, so reconstructing it as an identity matcher would resolve it
against the postings index and match no stream at all. The peer prunes parts by that column's
equality bloom and drops the rows that fail it — sound because a hinted condition matches no row
lacking the value, which is what already makes the local bloom prune sound. Without it a predicate
carried entirely by conditions pushes nothing: trace-by-id is an equality on `trace_id` over an
unbounded window, so every owner streamed its whole span history and the requester kept one trace.
Identity matchers also carry optional finite `StringValues` hints. Fetch, series enumeration,
and both aggregate RPCs prune nonmember strings on owners, while retaining absent and non-string
values for the requester's full callback. Bytes and composites can have language-specific text
projections, so these hints do not compare their text. The fetch wire adds them after projection/
limit options; aggregate wires append them after equality matchers. Older peers ignore those tails
and return a superset. They never count as exact matcher serialization.

Column hints ride only under `AllConditions` (without it a producer may ignore conditions, so ANDing them
could drop rows), and are an **append-only tail** of the request encoding — a peer that predates them
stops after the matchers and answers with the superset it always did.

Full-text and attribute token hints travel after the string matchers. The peer uses them only to
reject whole parts, so it can skip payload decoding when a token is missing. Parts that pass and
rows in the head remain candidates for the requester's exact predicate. Older peers can ignore
the token trailer and return the usual superset.

Required log label names follow the Bloom hints in the request trailer. They check part-level
attribute presence, including normalized aliases. A peer that predates label presence pruning
ignores the additional trailer and leaves the original selector to the requester.

Exact text comparisons follow required label names. The owner applies them as row conditions
before projecting payload columns. The trailer carries equality, substring and regular expression
comparisons, including negation, over raw column bytes or OTLP-rendered attribute values. Token
hints still prune parts independently. Older owners ignore this trailer, so the requester keeps its
predicates and the wire limit stays disabled for these requests.

Record fetches append a projection/ordered-limit tail after the condition sets. Empty condition
and set counts frame that tail when no predicates precede it; older peers ignore the tail and
return the same correct superset. A narrow projection is sent only without conditions or
`SecondPass`: a residual predicate may need a schema-defined attributes column, and an opaque
second pass can inspect any column. An exact limit is sent when every matcher has an equality spec,
there are no row conditions, and no second pass remains. Condition hints are necessary tests,
not equivalent predicates, so limiting their superset could underfill a correct answer. Each shard
keeps the full requested N and timestamp boundary ties; the consumer still orders and truncates
globally. Malformed option counts, names, limits and directions are validated before projection
metadata is allocated.

For logs with finite string hints and no row predicates, the requester can also probe the owner
with a limit. It checks returned identities using the original matcher callbacks. It accepts a
short answer when the owner exhausted the window. A full candidate batch must contain enough
exact matches, otherwise the requester retries without the limit. This keeps non-string label
rendering and timestamp ties correct.

The log byte-volume RPC uses the window aggregate codec on its own endpoint. Owners compute
per-stream body byte totals and row counts. Stream identities let the querier apply matcher
callbacks to the bucketed results. A 404 from an older owner selects the ordinary fetch path.

Enumeration RPCs (series, keys, values, side store, aggregate) fan out the same
hedged way. The **values** RPC (`/internal/values`) is the one enumeration with its own request
shape rather than `EncodeFetchRequest`: it carries a column name (or an attribute key) and a limit. The series RPC is **signal-dispatched**: one endpoint enumerates stream identities for
logs/traces/profiles and metric series alike, so the metrics label endpoints answer from identities
in cluster mode too, and the read seam re-exposes that gather as the `fetch.SeriesLister` capability
the shard merge underneath it cannot provide.

The **labels** RPC (`/internal/labels`) is the index-only twin of the series one: it answers a
tenant's distinct label names, or one name's values, from the metrics engine's inverted index, so a
label query costs O(distinct values) instead of shipping every matching identity. It reuses
`EncodeFetchRequest` behind a name discriminator (empty ⇒ names) and replies with a sorted string
list. Every shard must answer — label metadata unions across shards, and a shard silently skipped
would drop labels only it has — while an owner's replicas fail over as everywhere else. A signal
with no label index (logs/traces/profiles) answers `fetch.ErrLabelsUnsupported`, as does a peer too
old to know the endpoint (404), which leaves the caller on the identity path it was already taking
rather than failing the query.

The metric **aggregate pushdown** has two endpoints: `/internal/aggregate` returns disjoint step
buckets, `/internal/aggregate/window` the overlapping evaluation windows of a range vector. Both
ship one compact entry per series — identity + aggregates, never raw samples — which the coordinator
re-filters against the full matcher set and unions, merging by bucket start / evaluation timestamp
where a series surfaces from more than one shard (exact, since shards hold disjoint samples). They
are deliberately **separate paths** rather than one widened request: a peer that predates windows
answers 404, which fails over, instead of silently returning disjoint buckets for an overlapping
question.

An aggregate's count crosses the wire as a **float**, with the unweighted row count beside it as a
varint: a shard's aggregate is weighted by lossy sampling (see `engine/ARCH.md`), so shipping the
count as an integer would round a sampled tenant's answer on every hop. The aggregate RPCs carry no
version, so peers must run the same build — a mixed-version fan-out reads the fields at the wrong
offsets and fails the frame's length checks rather than answering.

**Every RPC decoder rejects a length prefix larger than the bytes that could back it**, on both
sides of the wire: a request decoder runs on the node being asked, a response decoder on the node
that asked, so an unclamped `make` from a peer's count is a remote process kill in either direction.
The RPCs carry no checksum, so this is the only thing standing between a corrupted frame and a
crash. The bound is the remaining input, since every element costs at least one byte; the decoders
are fuzzed against it.

### Response compression

Logs can carry a conditional body projection in the `X-Oteldb-Log-Body-Projection` HTTP headers,
using one path-escaped label per header value.
The owner checks its acquired parts for the listed normalized record labels and uses the full
columns if a label may be needed or a matching head is in range. This check belongs to fetch
planning so a concurrent write cannot stale a separate label-directory lookup. Older owners
ignore the header and return full records.

Router reads can offer `X-Oteldb-Fetch-Stream: 1` for raw metrics and unlimited logs.
An owner echoes the header only for a framed response. Old peers, small reads, ordered log limits,
and EXPLAIN ANALYZE keep the ordinary response. The replica hedge opens through the first batch,
cancels losing streams, and keeps the selected stream under the query lifetime.

The framed response packs existing batch payloads into roughly 256 KiB groups, also limiting a
group to 256 batches. An individual metric series stays intact because the shard merge expects one
batch per series. Large log batches are sliced at row boundaries, with at most 1,024 rows per
slice. These are targets for the transport; the record engine can still accumulate the scan before
serialization. A one-byte frame kind and a big-endian uint32 payload length delimit each group.
Data frames can be raw or independently zstd-compressed. Only the explicit end frame means
success. A wire failure or a typed budget refusal after data fails the query, since replaying a
prefix from a replica would duplicate records or samples. The reader charges inflated frame bytes
to the query budget and closes the response when the consumer stops.

A buffered fetch response body is compressed **whole** with zstd (`cluster/wire.go`), negotiated as ordinary
HTTP content coding: the requester advertises `Accept-Encoding: zstd`, the peer answers
`Content-Encoding: zstd` or plaintext. Nothing about *what* is on the wire changes — the batch
encoding above is untouched — so the two sides need agree on nothing but the coding, and a
mixed-version cluster is safe in both directions: a peer that predates this never advertises zstd
and is answered in plaintext, and a peer that does advertise it still reads a plaintext answer. A
payload that fails to shrink is sent plaintext, so a pathological body never costs bandwidth.

The compression is worth it because the batch encoding is the *decompressed* form of what the part
held: the owner inflates zstd-compressed columns and re-serializes them as raw varints and raw
column bytes, so per row shipped the wire carried roughly the pre-compression size. Measured on a
17.6 MB synthetic log fan-out payload the frame is **4.3×** smaller; metric samples range from 8.7×
(integral counters) to 2.0× (full-entropy gauges), confirming that logs are where the bandwidth is.
Level is `LevelFast`, not the default: on the same payload the two are within 1% on ratio while fast
encodes ~20% quicker (365 vs 303 MB/s), and on integral samples fast is the denser of the two.

The CPU lands the right way round. Encoding (~365 MB/s) is paid by the **owners**, which are the
scale-out dimension; decoding (~1.3 GB/s, 3–4× cheaper) by the single aggregator, which is not. That
asymmetry is the same argument that rules out shipping raw part blocks — which would move *all* the
decode onto the aggregator, make the storage format the wire format, and lose the owner-side
condition filtering that keeps a selective query small in the first place.

What it buys is **bandwidth**, and latency only where bandwidth is the constraint. On an idle 10 GbE
link the 17.6 MB payload crosses in ~14 ms while compressing it costs ~48 ms, so a single
unconcurrent query there is slower; the win is real once the link is shared by a fan-out's worth of
concurrent queries, on a slower or cross-AZ link, or wherever egress is metered.

Compressing the body changes what the read budget must charge. `Content-Length` is now the *wire*
size, which understates the resident bytes by the compression ratio, so honoring it would quietly
multiply every budget by ~4×. `readBudgetedBody` therefore inflates a compressed body as a **stream**
and applies the cap to the inflated bytes, never to the declared length. Streaming is what makes the
adversarial case safe: a peer sending a few hundred bytes that expand without bound is cut off
mid-inflation rather than after the allocation, which a whole-buffer decode cannot do — by the time
it knows the size it has already allocated it. `compress.ZSTDFramer` exists for exactly this: bare
zstd frames (no `Compressor` flag byte, so any zstd implementation reads them) plus a pooled
streaming reader.

## Sharding

`Config.ShardsPerTenant` splits a tenant into N shards; a series/stream maps to
`hash(id) % N` and the **shard** — key `{tenant}/_s{idx}` — is the ring/storage/compaction unit.
The key **collapses to the bare tenant at N=1**, so the default layout, placement and on-disk
prefixes are byte-identical to the unsharded path, and the shard key is just a tenant-like string
the existing tenant-keyed machinery handles transparently. Writes group by shard key and route per
shard; reads gather across all N and merge. Policy (retention, RF, downsampling) resolves per
**real** tenant via `tenantOfShard`.

Cross-shard reassembly is explicit: trace-by-id runs across every shard (a trace's spans scatter
across service streams), series listings concatenate, key and value listings union (values re-truncated
to the limit after the union), and every shard's profile symbols for the window become resolver layers
(content-addressed ⇒ no merge; see `../signal/ARCH.md`). A remote owner answers the side RPC with its
windowed layers unioned into one table set, so the wire carries each symbol once.

## `rebalance`

`Plan(shards, prev, next, rf)` is a pure diff of two rings: per shard whose owner set changed, the
IDs added and removed. With a **shared** object store a reassignment is an ownership handoff (the
gainer serves the shard's parts from the store, the loser stops), not a copy. `PlanWith` honors
per-tenant RF, so the recorded plan is each shard's full owner-set diff — the replicas that must
backfill under shared-nothing.

## Shared metric descriptors

Fresh metric catalogs on a shared object backend with native size and range reads use separate
descriptors by default. Upgrade all readers and writers before creating fresh metric catalogs
during a rolling upgrade. Older readers reject the new catalog feature. Existing inline catalogs
retain their layout, and recovery selects the layout from the persisted catalog.

One tenure-fenced catalog CAS publishes shared descriptor roots, sample parts and the owner's WAL
epoch. Replicas open the same immutable objects, and startup without a claim never sweeps their
prefixes. The private-backend mirror can adopt a flagged cluster catalog after validating and
syncing its descriptor roots. The mirror publishes with a local catalog CAS and retains roots
omitted by a newer owner until an explicit retirement. A gained owner picks the format from the
mirrored catalog, including existing inline catalogs. A restarted owner whose descriptor objects
are missing can rejoin with its shard fenced and replay its self-contained WAL past the catalog's
recorded checkpoint. It reopens the shard only after recovering roots with the same manifest
bindings. Sample repair copies the source descriptor roots and commits the reopened part with
its dependencies under the owner's tenure. Private metric owners can build two frozen generations
while admitting writes to the active head. Each generation seals its WAL position and publishes in
order under the term that froze it. Ownership loss joins the builders and returns unpublished samples
to the head for replica refresh or a later tenure. The WAL checkpoint advances only after publication.
Backends without bounded reads retain inline descriptors, including the erasure-coding wrapper.

Private metric recovery can discover peers without registering or taking a writer claim. It repairs
exact descriptor roots from the local committed catalog before replaying a catalog-dependent WAL.
Repair leaves the catalog and this writer's checkpoint in place. A missing required root keeps
startup fenced and the journal intact for retry.

## `partsync` — shared-nothing part replication

`Config.PrivateBackend` declares the backend per-node private (a local disk), so peers cannot read
this node's flushed parts and the cluster must replicate them node-to-node. Leaving it unset on a
private backend is silent: writes still reach every replica through the primary path, so the
cluster looks healthy until a handoff or a replica restart serves a shard whose parts live only on
another node's disk — absence the read path cannot distinguish from real absence. `Open` **refuses**
when the backend reports `backend.NodeLocal` and this flag is unset: the configuration has no valid
reading, since a shared *mount* is not a supported shared store — `CompareAndSwap` is process-local
over a directory tree, so two nodes lose index commits to each other silently. Two read-only HTTP
endpoints serve the node's backend (key listing; one object verbatim with an xxh3 checksum).
Streaming-capable peers negotiate a checksum trailer and declared size. The receiver verifies both
before publishing its temporary object. Buffered peers still use the checksum header.
A `Syncer` **mirrors an engine prefix from the newest peer copy**: fetch each
peer's bucket index, pick the newest, copy missing objects — **manifest after the part's other
objects, bucket index after everything**, so the local index only ever references fully-copied
parts (the same commit-point discipline as flush; a crashed sync leaves an orphan retried next
pass). Part objects are written deferred and every copied part is synced once with
`backend.SyncPrefix`; the install also syncs every part it adopts that the local index did not name,
since a pass whose sync failed, or whose process died first, leaves objects the next pass finds
present and does not refetch. `copyPart` syncs its part before `FetchWants` hands it to a commit.

The pass reads the peer twice — its index, then its key listing — and an owner merge landing between
the two skews them: the index names a part whose objects the listing no longer offers, and no copy
can bring it over. So the pass installs an index only when it can **back every entry**: a part the
peer's listing does not name, or whose fetch 404s (the merge landing later still), disqualifies the
whole index for this pass, which then keeps the local one and takes the non-superseding path for
pruning. Copying stays unconditional, and the next pass reads a fresh index and converges. Re-reading
the index after the listing would only move the skew to the other side of the pair; the entry-backing
check is on state the pass has already observed, so it leaves no window. A hole is not an unbacked
entry: it names no objects by definition, and counting it would freeze every replica of a shard that
acknowledged a loss on the last index before the hole.

**A peer's index is not evidence of what any disk holds.** Under a private backend the mirrored index
is a copy of whichever owner's index last superseded it, so a want or a hole in it says only that
*that owner* could not read the part — nothing about the peer's disk, and nothing about this one.
Two rules follow. Installing a superseding index never moves a part this node holds out of
`Entries` unless the peer's index **accounts for** it: an entry the local index names whose manifest
is on disk (the manifest lands last, so its presence is a complete copy) stays unless the peer names
the part itself, states a tombstone for it, or holds a live entry whose identity subsumes it
(`Entry.Supersedes` — a merge output covers the union of the blocks its inputs covered and nothing
else, at a higher level, so containment is a statement about which parts were consumed and the rows
are inside it; a split member is subsumed by an entry covering its group's whole claim). An omission is not an account: a part the peer neither names nor explains is one this
node holds the only copy of, and installing that index verbatim would leave the rows unreachable
while the deletion rule below withholds the bytes — unreclaimable at the same time. Containment is
what keeps this from resurrecting compacted parts forever; it is the same evidence a repair accepts
for a want (`Index.Satisfying`), and it does not depend on tombstones, which are bounded and age out.

The subsumption is judged over **both sides' lineage** — the peer index's catalog and claims, and
the local one's — and so is a repair fetch's answer (`FetchWants` reads the local index and asks each
peer's `SatisfyingWith` it): a member of a group split again is subsumed by a successor of the outer
ancestry only through the outer claim, which a diverged peer may never have recorded. A local index
that cannot be read makes every unanswered want of that pass an error rather than absence, since
without its lineage an absence is not evidence. Installing a peer's index keeps the local catalog's
groups beside the peer's (`bucketindex.MergeLineage`), trimmed against the installed index like any
catalog (`TrimCatalog`), and installs the merged result whenever it differs from the peer's in
contents — equal length says nothing once the merge aged a group out to make room.

`accountsFor` deliberately stops short of `Satisfying`'s **split-group** case: a peer that holds a
part's rows only jointly, spread across the fragments of a split, does not account for it and the
local copy is kept. Dropping a part on a joint claim would mean trusting that every member of the
group is on that one peer and stays there, which is a stronger bet than an omission is worth; the
cost of the conservative answer is a part kept a little longer, and a merge that rejoins the group
folds the claim into an ordinary interval and settles it.

What rides beside a kept entry depends on what the peer said. A **claim** of loss — a want or a hole
— is carried back as a want, kept rather than dropped, because that want is what the owner's repair
pass discharges with a commit, and that commit is what republishes the part at a generation the peers
adopt; a hole becomes the want it discharged, since an entry and a hole cannot share a prefix, and
`LostParts` stays where it was, as on any revocation. Dropping the want instead would leave the owner
nothing to commit, and a replica's damaged, higher-generation index would stand until the next flush.
An **omission** carries nothing *for the node that holds the part*: the peer stated no obligation,
this node reads the part fine, and inventing a want here would point the loss counters at the healthy
node. The signal is `Stats.Retained` instead — the `Withheld` of the object half, for a peer that
omits rather than claims.

The obligation belongs to the other end, and only that end can state it. A part an index never named
is one it can never report losing, so it can only ever be someone else's omission and the claim path
above never reaches it — a part flushed by a node that then lost the shard stays on one disk forever,
under-replicated, while the new owner's completeness check sees nothing missing and answers reads
short. So a pass whose local index *supersedes* the peer's runs the dual of the held check
(`unaccountedEntries`): peer entries the local index does not account for become `Stats.Wants`, which
`Storage.syncWants` hands to the engine as wants for the ordinary repair pass to fetch and commit.

Two things bound it, because silence is weaker evidence for acquiring a part than for keeping one.
An index that predates tombstones states nothing to reason from. And below the oldest data the local
index still names, a retention drop whose tombstone has aged out (`MaxRemovals`) is indistinguishable
from a part that never arrived, so re-fetching would resurrect deleted rows. A confirmation count
(`wantAfterPasses`) covers the third case, a rebalance in flight briefly leaving two indexes
disagreeing. And repair asks
the disks: `FetchWants` falls back to each peer's listing for a want no index names (below).

**Nor is this node's own index evidence of its own disk.** A pass is index-driven — nothing newer at
the peer, nothing to do — so a replica that loses objects while the owner's index stands still would
otherwise serve an index naming parts it does not hold until the owner happens to commit something
else. A converged pass (equal generation, identical bytes, replica mode) therefore verifies the disk
before it returns: one listing of the *local* prefix against the peer's key set remembered from the
last pass, and only when an object is gone does the pass go on to the ordinary mirror — one peer
listing plus the missing objects — and log the loss. The first pass of a process has no last pass to
compare with and runs the mirror once, so a restart that finds objects gone recovers them before
`RefreshReplica` opens the parts. A part the mirror could not bring back — no owner holds it either —
leaves the replica's part set as a pending want (`engine/ARCH.md`), so reads over it disclaim
instead of the engine going on serving a handle to objects that are not there. Steady state stays
index-only: one index read per peer per pass and no listing. The
owner's strict pass is exempt — its losses are the engine's want path, and mirroring a replica's
objects onto an owner would resurrect every part the owner had just merged away. The reconcile
changes when a pass runs, not what it may delete: it takes the non-superseding path, so the
deletion rules below hold unchanged.

**Absence is not an instruction.** Mirroring a peer, obeying its deletions, and deleting a
particular part are three separate claims. Only an index that *supersedes* the local one may do the
second, and only a part the peer says it **removed** may be deleted at all. Ordering comes from the bucket
index's commit generation — a `(term, counter)` pair the writing engine stamps on every index write,
where the term is the etcd revision the writer's compaction claim was created at
(`Ownership.Acquire`). Neither the part names nor `FlushedEpoch` can play that role: both are
high-water marks of *creation*, so a rewrite that only removes parts moves neither, and a shrink is
indistinguishable from a silent loss — an owner with bit rot, a partial `rm`, or an index rolled
back by a snapshot still holds the newest part. A peer that does not supersede is still copied from
(additive, always safe) but its index is not installed and its absences prune nothing; the
protection set is then the union of both indexes, and because the local index is kept, the part goes
on being protected on every later pass rather than only the one that noticed. The term is what keeps
this live as well as safe: a purely local counter would leave a node restored from an old snapshot
permanently unable to supersede its own replicas, where reacquiring the shard raises its term above
the tenure that intervened. An index predating format v3 carries no generation, sorts below every
one that does, and falls back to the old `maxSeq`/`FlushedEpoch` ranking only when neither side has
one.

Supersession alone is not enough, because a damaged owner goes on writing: it reloads from what it
has left and flushes again, and those writes legitimately supersede while legitimately not naming
the part it lost. So the index also carries **tombstones** — each removed part and the generation
that removed it — recorded by the engine from the diff against the index it last wrote. Pruning
requires one: a part absent from a peer's index that the peer never claimed to have removed is a
peer missing data, and its objects are withheld and counted (`Stats.Withheld`, a repair signal that
is zero in steady state) rather than deleted — while the entry itself stays in the installed index
(above), so the withheld objects are a live part rather than orphaned bytes. This is the shape Mimir gets from `deletion-mark.json`
and ClickHouse from an explicit `DROP_RANGE`; with no shared bucket to hold it, the statement rides
in the index. Tombstones are bounded (`bucketindex.MaxRemovals`, newest kept), so a replica further
behind than that keeps garbage instead of guessing, and a legacy index states no removals at all,
where absence is all there is and the pre-tombstone behavior stands.

That bound is short in ingest — about one removal per 41.75 KiB of logical ingest, so 4096 of them
is ~167 GiB per shard at the 64 MiB `MaxPartBytes` default — and harmless because a tombstone is not
the only evidence `accountsFor` has. `Entry.Supersedes` never expires and explains every removal a
steady-state flush/merge cycle produces; the tombstone carries only what supersession cannot, a part
whose successors are themselves retention-dropped (1306 of 1394 removals under a retention window).
Aging out therefore costs withheld bytes and nothing else: outside this deletion authorization a
tombstone is read only by the commit deciding which foreign entries to carry forward, never by the
repair or want path, so an expired one cannot mint a want or a hole.

The engine layer is untouched: partsync moves objects, then the ordinary `RefreshReplica`/
`LoadParts` path loads them. Because the head is trimmed only below parts the engine actually
loaded, pull-before-trim can never drop an unflushed sample. A replica mirrors before each refresh;
a compaction owner backfills **strictly** newer copies only, so a stale replica can never regress
the owner's index while a newly-gained owner still adopts the previous owner's parts and sequence
watermark. Stale objects a peer no longer lists are pruned only after **two consecutive absent
passes** (quarantine-by-delay, giving in-flight readers a cycle to drain), and live-part shards are
exempt. Sync is **signal-agnostic** (it mirrors whatever lives under `{tenant}/{signal}`), so every
sidecar replicates identically. Convergence is push-accelerated by a best-effort notify after a
flush/merge; the periodic pull stays the anti-entropy source of truth, and passes are serialized
per prefix so a notify can never install an older index over a newer one.

### Repairing a want

`Syncer.FetchWants` is the serving half of the engines' repair seam (`engine/ARCH.md`,
"Repair"). It takes a whole repair cycle's `bucketindex.Want`s, asks every peer for its bucket
index, runs `Index.Satisfying` over each, and copies the objects of the best answer per want —
widest block set, then deepest level, so one fetch recovers the most data. A want naming blocks
rather than a prefix — one member of a split group the asking engine still needs — is answered from
the peers' indexes only: the empty prefix matches no listing, so the disk fallback below skips it.
The engine sends every member a group needs in one further call, whatever the group's width, and
commits the group whole or not at all when it must; a member answered `WantAbsent` is absence
evidence only against a want the group answered jointly — a disk-only member is absent here, and
must not turn a satisfied want into a hole (`engine/ARCH.md`, "Repair"). It installs no
index: committing the entries is the owner's own commit, which is what discharges the wants.

**The batch is the unit because the cost is per cycle, not per want.** Each peer's index is read
once for the batch (O(peers), not O(peers × wants)), and a merged successor discharging several
wants is copied once. Nothing outlives the call: a peer index cached across cycles would let repair
act on a stale view of what peers hold, and staleness is precisely what anti-entropy is for.

**A want no index names is asked of the disks.** The indexes are copies of one another and not
evidence of what a peer holds (above), so the batch then lists each peer's engine prefix — once per
peer, the same per-cycle shape as the index reads, and only when some want went unnamed — and takes
the want's exact prefix from any peer whose listing shows the manifest. Surviving objects without a
manifest are remnants, not a part, and count as nothing; a listing that could not be read is a
transient failure, exactly as an unreadable index is. Measured with three peers and four wants: the
indexes answering costs 3 index reads and 1 listing (the copy's); the indexes silent costs 3 index
reads and 3 prefix listings plus one part listing per copy. Per-want listings would be 12.

Peer indexes are read **concurrently, but selected by shuffled peer index rather than by arrival**.
Results land in a slice aligned to the peer order and selection runs after every fetch returns, so
the winner is a function of the entries, not of the network — taking the first good answer would
silently retire "prefer the most satisfying part". Nothing cancels a sibling fetch either: a
cancelled fetch would surface as a failure this node never actually suffered.

The peer order is **shuffled per batch**, from a source `partsync.WithRandSeed` makes injectable.
`betterCandidate` is a strict order and returns false for two identical entries, so without the
shuffle every recovering node would pick whichever peer sorts first for the same want — the fan-in
the pull direction cannot afford. Owner preference is deliberately *not* a tiebreak: it would aim
the repair load at the busiest node. ClickHouse shuffles replicas in
`findReplicaHavingCoveringPart` for the same reason.

The distinction the call exists to preserve is **definitive absence versus an unanswered peer**.
`OK=false` with a nil error means every peer replied and none named a satisfying part; a peer that
could not be reached is an error, and the want survives untouched. Collapsing the two would let an
unreachable peer be read as proof the data is gone — which is why every peer's failure is folded
into the batch's result even when other peers answered cleanly, and why the concurrency above
neither drops nor manufactures one.

Unlike a whole-prefix sync, a missing object mid-copy is fatal to the call: the caller is about to
publish an index entry naming that part, and a part it could not fully copy must never become one.
The pull direction means the **serving** side is what a real budget has to cap, and it is uncapped:
N recovering nodes converge on whichever peers hold the data.

A peer's own hole is never offered: `Index.Satisfying` admits only data-bearing entries, so one
owner's acknowledged loss cannot become another's.

### Absence over the owners, not over whoever answered

`Syncer.FetchWants` reports absence over the peers it was *given*. Whether those peers are the
shard's owners is `partRepairer`'s to establish (`cluster_repair.go`), and it is what decides
whether the engine may ever acknowledge a loss (`engine/ARCH.md`, "An unrepairable want becomes a
revocable hole"). `completeOwners` requires all three of: the ring named at least as many owners as
the tenant's replication factor, every one of them resolved to an address, and this node is among
them. Anything less is `bucketindex.WantIncomplete`.

The bar is the **configured** replication factor rather than the ring's current answer, and the
asymmetry is deliberate. A rolling restart deregisters the restarting owner, so the ring shrinks and
the peers that answer are a strict subset of the owners — exactly when a naive reading would
fabricate a hole over live data. The cost is that a cluster permanently running fewer nodes than its
RF never acknowledges a loss at all; that is the safe direction, because an outstanding want is a
visible, recoverable state and a hole over live data is neither. ClickHouse's
`searchForMissingPartOnOtherReplicas` scans every replica, live *and* dead, for the same reason.

### Engine seams are fixed at creation, from the options

An engine takes its repair seam and its term source once, at construction, and `Open` recovers every
engine found on the backend *before* the cluster layer starts. So both are decided from `Options`
(`Cluster`, `PrivateBackend`), never from whether `s.cluster` exists yet. A decision that reads the
live cluster state instead leaves every recovered engine without the seam for the life of the
process: wants — `AdoptWants` obligations included — are recorded and never fetched. Both seams
still resolve peers and claims when they are called, and one called before the layer exists
concludes nothing: `partRepairer` answers `WantIncomplete`, and the term is 0, the not-held
answer.

## `ec` — erasure coding

Per-tenant policy (`tenant.Durability.EC`, an age tier like recompression, so recent data stays
full-copy for fast reads). Systematic Reed-Solomon behind a small surface, plus a per-part `Meta`
sidecar (scheme, per-object sizes, per-shard xxh3 checksums; fuzzed + golden-tested).

**Layout is fixed:** shard slot *i* lives at `{partPrefix}/ecshard/{i}/{object}` on ring-owner *i*
(owner count is exactly Data+Parity — the tenant's RF is ignored under EC), the sidecar on every
owner, and objects under a small floor stay full-copy everywhere (k+m shards of a tiny object cost
more than they save). Slot placement uses `LookupBalanced`, so shards spread across the
rack/server/disk hierarchy; a scheme is rack-safe with at least `ceil(Shards/Parity)` racks.

- **Read is transparent**: an EC tenant's engine is built over an `ecBackend` wrapper, so every
  part-object read hits it — a surviving full copy is a zero-copy view, a converted object is
  reconstructed from valid Data shards (own slot locally, the rest from slot-owning peers).
  Writes/list/delete pass through, so flush, partsync and the converter see the plain layout.
  A reconstruction gathers Data valid shards and decodes only missing data shards, so a read that
  finds every data shard does no Reed-Solomon work.
- **A converted object has no ranged form.** A ranged read of a full copy forwards, but one of a
  converted object reconstructs it whole and slices, so the wrapper's `RangesNatively` denies it and
  a merge's sequential scan reads it once instead of once per 1 MiB window (a 3.6 MiB column over
  three sources: 6 reconstructions against 27). Serving the range from the covering data shards
  alone would not help: a shard's checksum covers the whole shard, and the peer object endpoint
  serves whole objects, so a verified read still fetches whole shards — per window, more bytes than
  one reconstruction. `Size` answers a converted object from the sidecar without reading a shard.
- **Writes stream as the inner backend does.** EC is not on the write path: a flush or merge writes
  full copies, so the wrapper forwards `CreateObject` and answers `StreamsWrites` for the raw backend,
  and the merge cap sizes against the disk the output really lands on. Encoding needs the whole
  object — the systematic split sizes every shard from the object's length — so it cannot run
  inline over a stream; `Convert` does it later, one object at a time, off the merge path.
- **Convert** runs on cold parts from the compaction owner's maintenance branch: shard every
  at-or-above-floor object, write the sidecar **as the commit point**, delete the full copies.
  Crash-safe at every step (before the sidecar ⇒ readable full-copy part; mid-delete ⇒ still
  readable; re-run ⇒ only sweeps leftovers).
- **Slot filtering** — a replica mirrors only **its own slot** plus non-shard objects, so each node
  converges to one shard per part. Since EC rewrites objects without changing the bucket index, the
  filtered pull reconciles by **object presence**, not index generation.
- **Owner prune** — the owner stages every shard on conversion (the distribution source) and
  deletes foreign slots only after confirming each peer holds its own, so the last copy of a slot
  is never dropped; skipped when the ring is smaller than Data+Parity.
- **Repair** — a missing own slot is rebuilt by gathering **by content** (list each owner's
  `ecshard/` objects: balanced placement can renumber slots, so position is not identity),
  reconstructing and writing it checksum-verified. A node loss removes an owner but never pushes
  another out, so survivors always hold ≥ Data shards — reads work even before repair runs.
- **Gained-owner bootstrap** — a spare promoted into an owner set has no engine, and the
  maintenance loop iterates local engines, so it would never look at the tenant. Each cycle first
  discovers such shards via one etcd range read over the compaction claims (a live shard has a
  claiming owner), mirrors from peers, then creates the engine by the same backend-driven prefix
  discovery startup recovery uses. A shard whose every owner died has no claim and is not
  discoverable.
  - **Per signal, not per shard.** The mirror-and-probe is gated on each signal's own engine. A
    shard-wide "holds any engine" gate loses data: the write path creates engines lazily per
    signal, so under live ingest the first replicated write of one signal beats the first
    maintenance tick and disclaims the shard's *other* signals on every owner — reads fail over
    until the owner set has turned over, after which every owner disclaims and the fetch returns an
    empty merge **with no error**.
  - **Memoized per shard.** A shard whose pass resolved every signal without error is skipped
    thereafter, so the steady state costs one map lookup per owned shard per cycle rather than a
    peer list plus a backend HEAD per absent signal. Only an error-free pass is memoized — an
    unreachable peer cannot prove a signal is absent, so it retries — and entries for shards this
    node no longer owns are dropped, so a lost-and-regained shard bootstraps again. A signal that
    gains data later needs no re-probe: its write reaches every owner and creates the engine there.

Retention-age rejection remains primary-authoritative. Primary responses retain their legacy
three-count body, folding retention rejection into its OOO count. An optional
`Oteldb-Rejected-Retention` response header separates that subset for updated clients; it must be
nonnegative and no larger than the folded count. Legacy clients still report the correct total
shed, with legacy OOO attribution; updated clients accept responses without the header. Enable
the optional feature only after upgrading routers/owners and publishing a consistent retention
policy. WAL and replication payload formats do not change.

Physical `Int64Range` condition hints stay local: routed fetches omit them and retain the requester
callback through `fetch.Filter`. Peers return a superset, including older peers; numeric-only routed
reads currently decode a broader set of rows. Equality/set hints on other conditions still travel.

Projection survives callback conditions only when each carries `PhysicalColumn` and every named
column is requested. This requester-local claim needs no wire extension: peers already read the
projection tail. Unmarked/attribute/mixed callbacks or `SecondPass` retain full payloads so requester
rechecks have their inputs. Limits stay disabled while any callback condition remains.
