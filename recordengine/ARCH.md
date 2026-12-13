# `recordengine/` — the shared record engine (logs · traces · profiles · exemplars)

A record-shaped signal is a **stream** — a `signal.Series` identity, indexed by postings exactly like a
metric series — of rows carrying a primary timestamp plus a fixed set of typed columns. A record's
fields vary *within* the stream, unlike a metric's `(ts, float)` sample, so they are **columns filtered
by predicate**, not identity. Hence the dual-shape contract: **Matchers resolve the stream, Conditions
filter its records** (see [`../query/ARCH.md`](../query/ARCH.md)).

All four signals share this engine; only the column schema, the projection and (profiles) a side
store differ. It is the metrics engine's structural twin — head, flush, size-tiered merge with
retention, durable bucket-index, part-scoped identity, stateless read path, `MaxPartBytes` splitting,
and the same lock discipline ([`../engine/ARCH.md`](../engine/ARCH.md)).

The facade drains selectable record merges between maintenance ticks with the same bounded,
fair catch-up queue as metrics (`../engine/ARCH.md`, "Lifecycle and part identity"). The record
selector and memory admission still bound each merge; the queue removes the wait for another tick.
`MergeStep` returns whether a successful call compacted or retired parts; a no-op returns false,
while retention drops count even if compaction is deferred. `MergeWith` retains its error-only API.

**All three of the identity's attribute sets are postings-indexed** — resource, scope, and the
signal-level `Series.Attributes`. Logs and traces leave the last empty (their per-record attributes
are a column), so it costs them nothing. Exemplars carry the metric's data-point attributes and
reserved labels (`__name__`, …) there, and a metric selector resolves exemplar streams only because
those are matchable. Profiles carry their profile-level attributes there, for the same reason.

## Merge selection and bounds

`LogMerge` tunes horizontal log outputs by stored input size. Runs up to 64 MiB use the small
layout. The facade can scope this setting to a tenant through `LogMergeTenant`. An output target
applies within the existing ceiling when the projected output count can still reduce the inputs. The body-column chunk size can be bounded independently of other columns
and the flush layout. The default settings retain the existing behavior.

Paged body Blooms use a directory of contiguous row ranges and offsets into a single streamed
object. Each page is checksummed and bounded at 256 KiB. Readers use timestamp marks to choose
relevant pages and account for one page at a time. A stream that exceeds the configured percentage
of stored column bytes is discarded before publication. Empty, unavailable or damaged filters
leave the corresponding rows searchable. Whole-part filters and the original granule format are
still supported. During horizontal compaction, after reusing the whole-part Bloom, the writer
can copy a paged filter for an unchanged contiguous source range that exactly matches the output
granule. Mixed ranges rebuild their filters. One source directory and one page bound reuse memory.

Records concatenate rows without deduplication; metrics resolve equal timestamps and can roll up
values. Both select scored runs by stored column bytes inside the same 1h → 6h → 24h time ladder.
At most 16 inputs join any merge, including retention, compression rewrites and straddler splits.
The count bound limits read windows, dictionaries and metadata independently of compression ratio.

Background planning favors the narrowest eligible level. After three published hourly reductions,
the planner tries genuinely wider runs first and rotates between the 6h and 24h levels. A spare
slot after an hourly job can also try a disjoint wider run. An unavailable promotion leaves the
turn owed while ordinary selection can still proceed. A run serves the tier required by its time
range when it publishes a reduction. Retention and forced work keep their own selection rules.
Workers still use the same build and memory admission, with publication in batch order.

Within a level, record runs maximize expected part reduction, then minimize stored bytes per
expected part removed. The oldest input part ID breaks ties. An untried run
assumes one output.
The total / largest input multiplier must reach 1.7, with a spread guard.
Rewrites totaling at most 128 KiB bypass those guards. Three consecutive selections with no
work arm an idle waiver; `Force` applies it immediately. A deferral does not reset the waiver.
This absorbs geometric leftovers that no future flush can place in the same size tier. Size tiers
remain diagnostic only, with a 128 KiB floor in stored bytes rather than the decoded-size ladder.

Resident limits can split a merge into as many outputs as inputs, invalidating the one-output
assumption. Before publication, ordinary compaction rejects such output and deletes its objects.
Retention that removes rows, day-boundary normalization, compression-profile upgrades and sizing
metadata upgrades remain useful even without part reduction. A per-engine, process-local cache
remembers the exact failed part IDs and output count under the effective memory and writer
profile. Selection skips those runs, including under `Force`, and continues to other groups and
rewrite classes. Changed inputs or memory/profile settings allow another trial; a larger disk cap
does so only when the failed write actually sealed at that cap. Mutations prune retired part IDs;
inspection never prunes from its potentially stale snapshot. No on-disk metadata changes.

A rejected trial returns `MergeStep == false`. `MergeShape.NonReducingMerges` and
`storage.merge.non_reducing` count it. Catch-up treats newly learned feedback as planning progress
and tries remaining candidates without pruning identities or notifying peers of a durable change.
An ordinary background merge stops before finalizing its last permissible output if
more rows would need another. A part finishing exactly at EOF still succeeds. Required
transformations can write as many parts as they need.
After four failed probes or 256 MiB of discarded column bytes in an aligned bucket, the
current inputs are parked for the effective writer limits. A new run can proceed if at
least half its stored bytes are from fresh inputs. Later failed probes park their inputs,
and exact failed combinations survive reopening the same part IDs. Idle ticks do not
renew speculative work. Observed rows per output guide the ranking of similar runs
within a bucket; the writer enforces the actual limit.

The shared `timebucket.CanCompact` predicate defers promotion of fine parts in a still-filling
larger bucket, but admits parts already too wide for the preceding level. Late records can make a
part arrive at the 6h or 24h level directly; such parts compact without waiting for a newer bucket's
data. The same scoring, count and memory bounds apply, and merging never crosses the chosen bucket.
The newest bucket comes from flushed data timestamps rather than elapsed wall time.

Retention drops fully expired parts on metadata alone. A part whose rows were trimmed receives a
process-local rewrite timestamp, carried through later merges. Background retention may force it
again after one hour; ordinary merges still trim every expired row they touch. Foreground merges
and `Force` bypass coalescing. Restarting permits one extra rewrite; no format changes are needed.
Expired rows may remain queryable during the interval because reads have no age clamp. Whole-part
expiry remains immediate. A retention-only background rewrite takes only due parts, so another
newly expired part cannot pull protected or unexpired neighbors into an unbalanced rewrite.
The oldest due part selects its finest aligned bucket; due work wins, then ordinary compaction,
then day-boundary straddlers. `internal/retention` shares the interval with the metrics engine.
Compression-only rewrites use that same forced selector when ordinary work has nothing to do,
including sealed and isolated singletons, but take only parts needing an upgrade. Already-compressed
neighbors join through balanced ordinary compaction: filling an upgrade with them bypasses its
growth guard and rewrites old data on each fresh flush. They compare persisted algorithms and levels;
constants need no rewrite, Zstd level zero means 3, and a stronger level alone does not cause rewriting.
AlgorithmNone disables the fallback. Every selected output uses the configured compression profile.

### Disk and resident memory have different units

`MaxPartBytes` splits flushes by measured decoded row bytes. `MergeCeilingBytes`, resolved from
`tenant.Limits.MaxMergePartSize`, sizes merged parts in stored bytes and is independent of flush
size and memory. Both engines derive their disk cutoff through `mergestream.PartCap`:

```
disk cap = min(configured ceiling, max(free space / writer fanout / 2, 8 MiB))
```

The default ceiling is 16 GiB; a negative ceiling disables disk sealing. Unknown free space leaves
the ceiling in force. The disk floor never raises an explicit smaller ceiling. A part at cap / 1.7
is excluded from ordinary compaction, since it cannot join a useful run below the cap. Retention
and compression rewrites can still select it. `part.sizeBytes` sums the manifest's stored column
sizes, present even on legacy parts; raw row estimates never enter disk selection.

Each output day writer checks `StreamWriter.EncodedBytes` after an append. It is a lower bound:
the final frame, staged granule, stream-id column, dictionaries and sidecars finish later, so the
completed part can exceed its disk target by that unfinished state and one append. Raw dictionary
bytes cannot stand in for compressed bytes without sealing compressible parts prematurely.
Profiles leave a day intact under the disk target because each fragment duplicates its symbol
sidecar; resident pressure still splits it.

The resident allowance is `MergeMemoryBytes / admitted concurrency`; zero derives the process
budget / 8, and negative opts out. The shared admission pool enforces concurrent reservations.
Half a share, divided among selected source columns, limits read-ahead to at most the configured
window. One append has an independent decoded limit of at most 1 MiB or share / 16, plus one row.
Neither quantity grows with the disk target or cumulative decoded rows.

Manifest sizing bounds source decoders before they open. Ordinary background jobs reserve
reader and encoder workspace, the writer finish floor and estimated output growth before starting
a build. The growth estimate uses dictionary and frame sizing, buffered output where applicable and input
Bloom sizes as a proxy for the writer's token tables. Smaller ranked runs get a chance when a grant
is refused. Once readers are open, the horizontal path checks the measured footprint against the
grant with the same writer allowance. Retention and required compression use the minimum workspace
to make progress, including the exclusive oversized-source path.

Sources and encoders leave the remaining grant to the day writers. The router seals writers on
measured resident state, including binding caches, Bloom builders and finish scratch. The finish
floor covers bounded stream-id scratch (up to share / 8), source sidecars, identities and capped
dictionaries. Sources with missing bounds are measured after opening and can top up their grant.
Background callers defer if that top-up fails. Before sealing an open writer, the router can
request another nonblocking top-up for measured growth and its next append. The job can use an idle
share when both the build and merge pools have room. If admission declines, it seals as usual.

An aligned horizontal merge that keeps every source row reuses complete body and attribute Bloom
sidecars when it can fit them in the bounded union. The output owns a bounded union of the original
filters. A reader hashes the token once and keeps the part if any member may contain it. A v1 reader
sees a saturated fallback Bloom and scans the part. Missing filters and unions that would exceed
four members use the normal builder. If the first output seals early, its union remains a safe
superset and later outputs build fresh filters. Attribute keys are still collected per output.

The stream union is `mergestream.Keys` over each part's sorted ranges, a k-way heap rather than a
set of every stream. Day writers share compressors, stream their frames to capable backends and
open their finished output parts only after releasing source readers. Buffered backends also charge
the retained encoded output and its serialization copy as resident state.
Attribute-key enumeration reuses decode scratch across rows, clearing references after each walk.
Streamed writers charge that scratch to resident memory, so reuse does not hide retained capacity.

Flush collects exact record keys during the attributes bloom walk, including each split output's
own rows. Dedup checks the original value after a hash match, so a collision cannot lose a key.
Timestamp bounds reuse the gathered columns' tracked extrema; split outputs inspect the endpoints
of their sorted stream runs. The run-boundary scratch is included in flush admission.

### Hybrid record compaction

On streaming, node-local backends, `RecordVerticalMergeSignals` selects log,
trace, and exemplar compaction by workspace. A nil list enables traces and
honors the legacy log switch. An explicit empty list opts out for every signal.
Horizontal jobs read all columns in one pass.
Eligible single-day, forward-readable groups can merge one column group at a
time when projected reads save enough workspace. The key pass produces a
checksummed source-row plan in the private output prefix. Each payload pass replays
it with projected cursors. The scratch object is removed before publication.
Horizontal log merges stage up to 8 MiB of values per byte chunk. Other hybrid
record merges stage up to 2 MiB.
A larger cell occupies its own chunk. Each column can therefore cut at different
rows while still using the same output row order. These parts use manifest
version 6 and independently seekable byte chunks. Bloom sidecars keep the existing
format.

Jobs reserve reader and writer workspace from the shared build and merge pools.
Vertical jobs borrow additional capacity without waiting. An unavailable top-up
defers background work. Unsupported groups and vertical jobs that exceed their
disk or workspace limits use horizontal compaction.

During background catch-up, record engines with streaming local backends and shared
memory admission can use spare maintenance slots to build several disjoint groups.
This applies to horizontal and hybrid configurations. Each job obtains its own
grant. The engine publishes in selection order under its normal catalog and tenure checks.
Retention rewrites and forced compaction keep a single job per turn.
`storage.merge.record.path` counts mode choices, starts, deferrals, fallbacks
and publications. `storage.merge.record.batch_size` tracks admitted jobs per turn.

Record merges accumulate distinct token hashes during the streaming pass and
write one Bloom sidecar per indexed output column. The merge workspace accounts
for both the hash table and the filter.

### Inspection and logical sizes

`MergeShape.CapBytes` reports the last measured disk cutoff, zero before the first merge, so polling
never reads free space. `Bytes` sums stored columns. `Candidates` and `ForceCandidates` use the real
selector, including retention drops and compression fallback. `BestMultiplier`, `IdleRounds` and
`WaiveAfter` expose scoring; the legacy tier counters remain descriptive rather than eligibility
conditions. Both candidate counts zero with unsealed parts means the ladder is resting or the
remaining runs have demonstrated no reduction under the current resource profile.

`PartStat.SizeBytes` remains the manifest's decoded footprint for compatibility; `DiskBytes` exposes
the selection size separately. Query admission and compression ratios use decoded bytes, with a
1024 B/row fallback only for old manifests without `RawBytes`. A short final source granule charges
its actual row count, keeping the prospective scan bound consistent with the opened decoder.

### Compaction measurement

`BenchmarkRetentionBoundary` advances 60 ten-second maintenance turns over 2,048 rows
with 4 KiB repeated bodies. Against v0.50.0, six 100 ms single-CPU samples on Linux/amd64,
Ryzen 9950X3D2, Go 1.27.3 (`nodwarf5`) reduce the boundary's forced rewrites from 60 to 1.
With 32 additional parts waiting, the final part count is 2 instead of 33: three ordinary
merges receive turns after the first retention rewrite. Rewritten column bytes fall
from 618.63 to 10.51 KiB (-98.3%), allocation from 22.22 to 0.91 MiB (-95.9%), and merge
time from 4.540 to 0.451 ms (-90.1%); each difference has p=0.002, n=6. Fixture ingestion
and close are excluded; logical throughput is per source dataset, not bytes rewritten.
These synthetic maintenance results do not establish live ingest capacity. Measurements
are recorded in the [performance commit](https://github.com/oteldb/storage/commit/b19bf67).

`BenchmarkResidentLimitedMergeRetries` makes 12 forced turns over three wide-dictionary flushes
at a 32 MiB resident target and 1 GiB disk cap. Six single-CPU, one-iteration samples on Linux/amd64,
Ryzen 5950X, leave 2–3 parts instead of 43, take 1.065 rather than 1.665 s (-36%, p=0.002), and
allocate 846 rather than 1485 MiB (-43%). Row digests and counts are unchanged. The ordinary disk
budget benchmark has no significant timing change. Selecting an untried 1024-part group takes
264 rather than 220 us (+20%, p=0.002), with unchanged allocations; the extra scoring is metadata
work outside the engine lock. Feedback lookups are skipped when there are no observations.

`BenchmarkMergeDiskBudget` drains 24 synthetic flushes of 2,048 rows, each body 4 KiB drawn from two
values, in one stream and hour. Fixture ingestion and final close are excluded; the memory backend,
32 MiB resident target and fast pure-Go Zstd isolate part selection and streaming. Six single-CPU
100 ms samples on Linux/amd64, Ryzen 5950X, Go 1.27.3 (`nodwarf5`), compared with v0.49.1, reach one
part instead of four for 192 MiB logical data. Allocated bytes fall from 13.61 to 8.81 MiB (35.2%),
allocations from 3,337 to 1,902 (43.0%); draining takes 3.04 rather than 2.82 ms (7.6% longer,
p=0.015) while achieving the smaller final part set. This corpus exercises the decoded-cap failure,
not production compression ratios.

A separate file-backed live-heap check admits the same logical corpus through a 32 MiB pool,
reaches one part and holds about 3 MiB above the baseline. The facade allocation guard uses a
separate multi-service corpus and caps total allocation volume at twice its 32 MiB pool; allocation
volume includes scratch that becomes garbage and is distinct from peak resident bytes.

## Query memory admission

Part reads resolve timestamp and predicate matches before opening projected payload columns.
An empty, non-nil granule selection skips all column reads. A nil selection leaves every granule
eligible, including on old parts without marks.

Ranged fetches over sized columns walk the matched stream ranges using one decoder per column. Timestamp marks skip granules and the timestamps are clipped before opening
the payload. The query charges the decoder working set for the current part and copies only
in-window cells into the result. Small parts selected in full can use bulk gather to size their
output in one pass. Layouts without bounded decoders use the bulk and sparse projection paths.

The plan charges its owned/adopted part references and per-stream metadata before allocating them.
Head and flushing rows are filtered under the read lock. Only matching in-window selected cells are
charged and copied. Part reads run off lock. `fetchDecodeBytes` charges full timestamp/int arrays,
dictionary IDs and entry tables, whole encoded objects, directories and decoder workspace from
`ColumnInputSize`; a legacy column without sizing falls back to its whole-part bound. Granule
pruning reduces work but does not pretend the row-aligned decode arrays are packed selections.

For sized filter and projection columns, budgeted predicate scans keep one granule per column
and skip time ranges using the timestamp marks. A part covered by the query window can run its
record predicates before reading timestamps when none of those predicates references the timestamp.
This defers opening and charging the timestamp decoder until the first hit. The filter memoizes
predicate results while the same dictionary is bound. Other projected columns open on the first
matching span and decode only its granules. Legacy layouts use the whole-column
predicate path, whose match indices are sized to the candidate rows within the window. Output grows only for actual
surviving projected/condition cells, charged before append: three copies of vector/blob data bound
append replacement and stable-sort permutation; byte views and filter/top-N indices are separate
terms. The watermark heap grows with observed rows, never with an arbitrary requested limit.
No record limit is introduced to approximate distinct values.

Budgeted reads use fresh decode/result buffers so a small query cannot import a larger retained
pool capacity without accounting for it. They do not return these fresh buffers to the unbudgeted
recycle pool; `Recycle` remains safe but does not promise reuse on this path. Compiled conditions and their dictionaries are dropped
before returning each part's temporary reservation. Results remain charged until Close; every
partial planning, decode or append failure releases the complete reservation and part references.
This is a structural working-memory bound, not an exact Go-heap measurement or a bound on memory
allocated by consumer-supplied predicates. Projected reads still materialize their matching result rows.

### Projected fetch measurement

`BenchmarkProjectedFetchBudget` reads 4,096 synthetic rows with 1 KiB bodies and two severity
columns from one memory-backed part. Both versions receive a 32 MiB query allowance; the fixture
is outside timing. Six 200 ms single-CPU samples on Linux/amd64, Ryzen 5950X, Go 1.27.3 (`nodwarf5`)
compare v0.49.2 with staged accounting:

| severity projection | v0.49.2 | staged | allocated bytes | peak reservation |
|---|---:|---:|---:|---:|
| all 4,096 rows | 102.9 µs | 112.7 µs (+9.5%) | 283.4 → 267.8 KiB (-5.5%) | 4.14 MiB → 718.5 KiB |
| one-row window | 60.23 µs | 43.06 µs (-28.5%) | 171.46 → 73.86 KiB (-56.9%) | 4.14 MiB → 142.6 KiB |

Both use 77 allocations rather than 88. All reported differences have p=0.002. Full-window reads
pay for explicit accounting and fresh bounded buffers; narrow windows avoid the whole-part output
allocation. Throughput reports selected logical bytes, not encoded column size. The synthetic
corpus demonstrates the projection/window failure and does not predict production query latency.

## Schema

```go
Schema of Column{Name, Kind(Int64|Bytes), Codec, Bloom(None|FullText|Attrs|Equality)}
```

The timestamp sort key and the int128 stream id are implicit. A signal projects its model into the
engine's column vectors; the engine treats the columns **opaquely**.

## Byte columns

Head buffers, fetch accumulators and the part read path use a contiguous **offsets+blob** layout
(`byteCol`: one `[]byte` blob + `[]int32` row end-offsets) rather than `[][]byte`. The GC then scans
two headers per column instead of one per row, and a scan walks one allocation with locality.

Cell views alias the blob under a **read-only-until-next-append** rule, since an append may move it; a
value retained past one is copied. A ts sort counts as one: it permutes into per-column scratch and
swaps, so the array a sort leaves behind is the one the next sort of that buffer writes into.
`fetch.NamedColumn` materializes views at the boundary, pooled across recycled fetches. Flush is a
**pass-through**: `block.Column` accepts blob+offsets directly, encoded byte-identically to the
per-row form, so writing a part never materializes a view per row.

**Every bulk accumulation is pre-sized.** A `byteCol` grown from nothing doubles its way to size,
re-copying its blob ~log₂(size) times and leaving each intermediate for the collector. So the flush
buffer is sized from the head's tracked per-stream byte counts, and re-armed after each part rather
than reallocated. On a durable node-local backend, the part takes the finalized manifest, stream
ranges, Bloom filters, and record keys from the writer. Its columns remain on disk and the
handoff retains no references to the flush buffers.

**Per-stream ts ordering is applied at copy time:** the flush computes each stream's ts permutation and
gathers rows into the flush buffer through it, never sorting the source. That is a correctness
requirement — the detached buffers stay fetchable through `e.flushing` while the part is written off
the lock, so a concurrent fetch is reading them (§ Flush failure). An already-ordered stream, the
common case, computes no permutation at all.

### Merge read side (`mergesource.go`)

```
source part ─ partCursor: ts, ints, bytes ┐   one granule per column,      per stream: k-way heap
source part ─ partCursor: ts, ints, bytes ┼→  one window per column     →  on (ts, source)          → day writers
source part ─ wholeSource (fallback)      ┘   (block.PartReader.OpenColumnScan)
```

Each source is a `mergeSource` the stream sweep asks for one stream's rows at a time, as a *run*:
the stream's rows at or after the retention cutoff, in (timestamp, row) order. A `partCursor` opens
every column through `block.PartReader.OpenColumnScan` with `defaultMergeReadWindow` (1 MiB) read-ahead
and decodes one granule at a time (`Decoder.DecodeInt64Into`, `Decoder.DecodeBytesBlock`), so a source
costs a window and a granule per column rather than its decoded columns. A constant column costs no
read. A column with no granules is read whole: the pre-framing layout, and — a *current* layout — a
dictionary column none of whose granules joined a shared dictionary, which the flush emits as one
unframed stream. Near-unique log columns (`trace_id`, `span_id`, high-cardinality bodies) are often
that shape, and the forward cursor cannot bound them; only the writer framing them can, which the
merge's own writer does (§ Merge write side).

**Forward is checked, not assumed.** `buildRanges` sorts the ranges of a part whose stream column
arrived unsorted, so its sorted ids can point backwards through the rows. `forwardReadable` walks
`p.ranges` once at open (`mergestream.CheckForward`); a part that fails is decoded whole
(`readForMerge`, `wholeSource`) and counted as `stream_order` corruption. The cursor addresses granules
by row, so a range stepping back would only cost it re-fetched frames; but it takes one range per
stream, and an unsorted stream column can hold a stream in two runs, adjacent after the sort. So
`forwardReadable` also requires strictly ascending ids, and the whole source gathers *every* run — a
lookup returning one of them loses the other's rows. A cursor serves a stream only when the sweep asks
for its id, so one the sweep skipped would strand every later stream of the part; `checkDrained` fails
the merge with `block.ErrCorrupt` before its last part is written rather than commit a part missing
them.

**Timestamp order is trusted, and checked.** Both writers leave each stream's rows ts-ascending, but
nothing checks it when a part opens, and a k-way merge must know a run is ordered before it writes the
run's first row. A cursor serves a stream in place on that premise and checks every row it passes,
skipped ones included. A run found out of order fails the attempt (`errRunDisorder`): rows already
written cannot be taken back, so the merge drops what it wrote and starts over with that part decoded
whole, which it remembers on the part handle (`part.tsDisorder`). A whole-decoded part checks every
stream up front (`decodedPart.tsSorted`) and serves an ordered one by binary search; one out of order,
or held in several runs, is gathered and stably sorted (`gatherRun`), so no row is lost and ties keep
their row order. Either way the part is logged and counted as `corruption.detected{component="stream_order"}`,
since its windowed fetches are already wrong. Reading the timestamp column ahead of the merge instead
would read it twice for every healthy part, which the conformance suite forbids (`SourceReadOnce`).

### Merge write side (`mergeheap.go`, `mergewriter.go`, `mergesink.go`)

**Rows are merged, not gathered.** A stream's runs, one per source holding it, are merged by a heap on
(timestamp, source index). That is the order of concatenating the sources in order and sorting
stably, so a stream is never held: the heap hands out spans — the root run's rows that order before
the next-best head — each at most one output granule, a quarter of the cap and one day. A span goes
to its day's `recordPartStreamWriter` in one call per column.

**A part is sealed between spans, inside a stream as readily as between two.** The writers are
checked against both bounds after every append (§ Straddlers), so either is overshot by at most one
append. A stream split by a seal is one contiguous, ts-ordered run in each part — all `part.lookup`,
`buildRanges` and `tsWindow` require — and the fragments take the split group's joint claim like any
split: `planMergeBlocks` sees block intervals, never a stream id
(`TestPlanMergeBlocksSameStreamBothSides`).

**The writer streams to the backend.** It is a `block.StreamWriter` from `NewStreamWriterTo`: a
column's frames go to the backend as they seal, and each column builds its own dictionary as it goes
(the trailer layout, `../block/ARCH.md`). Byte columns arrive as the sources' decoded granules with the
table their ids index, through a `block.Binding` per source and column — one bound once to the
source's shared dictionary (`BindStable`: referenced, never copied), one rebound to each self granule's
table (`Bind`: copied, since the next decode overwrites it) — so a row costs the writer a cached id,
not a hash. No union of the sources' dictionaries is built. On the real 8-part log merge that union was
408,552 `attrs` values (129 MiB); the dictionary the writer builds for a part is capped at 65,536
entries (17.8 MiB there).

**Writers are shed on everything they hold.** A writer's `residentBytes` is what dropping it gives
back: the block writer's frames, directories, output dictionaries and staged granules; the per-entry
caches of each source binding, 12 B for encoding and another 4 B on bloom/key columns; the sidecar state
below; and, over a backend that takes objects whole, the frames already handed over, at twice their
size for the buffer's growth. The bindings are what make a straddling merge expensive: every day's
writer binds every source's dictionaries, so they multiply with sources × columns × open days — 16
sources, 3 sidecar-bearing dictionary columns and 32 days at 65,536 entries is 1.5 GiB. A binding's
cache maps the source's entries into that writer's own dictionary and granule, so it cannot be shared across
writers; it is made only for a (source, column) the writer receives rows from, and the router sheds
the largest writer once the open ones leave less than one append's room in their budget.
`TestRecordPartWriterResidentTracksHeap` checks the figure against the heap a writer gives back when
dropped: 29.3 MiB reported, 22.1 MiB released over the memory backend, the difference being buffered
objects counted at twice their size.

**A merge reserves what it holds.** Before it opens anything, a merge bounds its sources from their
manifests (`sourceBound`): per column `block.PartReader.ScanBound` — read-ahead window, frame buffers,
shared dictionary, one granule — or a whole decode's columns plus the most a stream gathered and
sorted out of them can hold (`gatherBound`: five times the part's decoded size and 8 + 40 B a row per
byte column, from the copies, sort index, second column set and views the gather makes). Opening a
column also holds its tail as read and its dictionary decompressed into scratch beside the kept
copy; the sources open one column at a time and before any writer, so the need is the sources'
steady figures plus the larger of the biggest such open peak and the writers' share: the two
encoders' workspace (`compress.Compressor.EncodeWorkspace`, below) and the writers' floor: two
appends and `writerFinishFloor`: bounded stream-id scratch, the capped source dictionaries and
source sidecars/identities. Actual finish state is charged by each writer as it grows; the floor is
independent of the disk cutoff. Ordinary background compaction adds a writer growth estimate
before asking `Config.MergeAdmission` for the grant. The estimate covers granule Bloom state and
applies the byte staging cap only to chunks with a byte limit. File-backed horizontal rewrites
also use this estimate when it fits below the nominal share. Larger or unsized rewrites keep
the existing reservation path. If a measured append outgrows the writer's allowance, it can reserve the shortfall without waiting, including beyond its nominal
share while both shared pools have room. A refused top-up leaves the early-seal path available.
A manifest that cannot bound a source (no sizing stats, a leading dictionary) uses the nominal
share as its initial reader estimate. Once the sources are open and measured, the merge tops
the grant up without
waiting, since waiting while holding could deadlock two merges, and a merge that may wait otherwise
drops its sources, hands the grant back and queues for the whole (`openGranted`); a background merge
is deferred. `TestSourceBoundCoversOpened` holds the manifest bound at or above what the opened
sources report, and `TestScanBoundCoversOpenPeak` a large incompressible dictionary's open.

The writers get what the grant leaves beside the opened sources and the encoders
(`mergeWriterBudget`), less what it keeps of the parts sealed so far (the router's `Held`). That is
each part's prefix, bounds and row count (`sealedPart`) during the input scan. After the last input
row, durable node-local outputs may keep writer metadata up to 8 MiB in total, capped at one
sixteenth of the writer allowance when set. This keeps the handoff from forcing the router to seal
other parts during the scan. The other outputs open after all writers finish (`openSealed`).
Opening them, one stream id column read back at a time, is checked against the grant including
metadata already retained. The merge tops up without waiting and reports under
`merge.over_budget_bytes` when the grant cannot grow (`TestMergeSparseYearsHoldsItsGrant`: 700 days, 1,400
parts, heap 5.9 MiB within a 6.3 MiB grant). Of that the router keeps room for one append
(`timebucket.Router.ReserveRun`): a writer binding every source's shared and frame-backed tables, at most 16 B an entry, plus
one run and the least a writer charges for its finish, or the largest append so far if that is more.
A writer charges its own finish from the start (`finishBytes`, part of `residentBytes`): the block
writer's last seals and dictionary regions (`block.StreamWriter.FinishBytes` — the dictionary
serialized and the one buffer its region is compressed into), the stream id column decoded back as
the part opens and its ranges, each bloom built, encoded and read back, the record keys sorted,
encoded and read back, the watermarks, and the identity object as it is encoded. The router finishes
one writer at a time, so the one finishing is always inside what it counts
(`TestMergeFinishHoldsItsGrant`, `TestMergeGatherHoldsItsGrant`). A side store's finish also loads
every source's sidecars, decodes their union once and re-encodes what the part's refs keep of it;
that is charged once, beside the encoders, since finishes do not overlap: the sidecars' stored sizes
plus what the store reports its union, retain and re-encode hold for them (`SideStore.UnionBytes`,
shown each sidecar's size and head, and charged as if the refs keep everything), read at admission
(`TestMergeSidecarUnionHoldsItsGrant`). The refs themselves are the writer's, in its resident bytes.

`TestMergeWritersHoldAdmittedShare` (8 sources × 3 dictionary columns of ~14k entries × 8 days, ZSTD,
file backend, heap measured above the written sources): unbounded, the writers hold 93.4 MiB and the
merge adds 102–106 MiB to the heap; at a 32 MiB share the merge reserves 71.9 MiB, its writers get
27.2 MiB and report at most 27.0 MiB, and the merge adds 44.4 MiB. The charges are bounds: the windows are charged full before a
frame is read, a dictionary region as if it did not compress, and the manifest bounds a granule's
rows from the granule count. On a one-day, logs-shaped merge of four flushed parts (154 MiB decoded,
body columns flushed unframed, ~29k-entry attribute dictionaries, ZSTD best, 64 MiB cap) the merge
adds 159 MiB to the heap against a 237.3 MiB reservation, whatever the share: the sources read their
unframed body columns whole (~19 MiB each) and the two encoders take 40 MiB. Its writers get the
floor, 91.8 MiB, of which they use 52 MiB, and seal three parts of 65.8 / 65.8 / 22.6 MiB, as the cap
alone does. The body column, which no source wrote a dictionary for, is charged its last frame and
no region. Block-framing record body columns at flush would bound the
dominant term to a window per source, at the cost of the blocked-bytes full scan. A need past the
whole process budget reserves all of it (the pool clamps), runs alone, and counts the excess in
`merge.over_budget_bytes` with a warning (`TestMergeNeedingMoreThanTheBudgetCompletes`).

**Sidecars are built from the same rows.** Identities and watermarks are per stream. A bloom cannot be
sized before its column's last row, so `bloomAccum` keeps each distinct token as its probe hashes (16 B,
open-addressed) with the byte count, occurrence count and distinct sketch the flush build sizes by
(`filterItems`), and the filter is bit-identical to `bloomBuilder.build` over the same rows. Record
keys are collected once per distinct attribute blob. Both are O(distinct tokens) of the part, the one
output term that grows with the part.

Sidecar columns memoize token counts by source dictionary id, scoped to their binding generation
and output writer. The memo activates after emitting more than twice the table's entry count, so
mostly unique tables avoid its allocation. Only emitted entries are visited; zero-token values are
cached explicitly.
Repeated rows update byte and occurrence totals without hashing or decoding the value again, while
the value-hash cache deduplicates first visits across different source tables. Self-granule rebinding
clears the memo and flat input retains the row path. Admission reserves both the shared table and one
possible frame table; residency charges actual cache capacities. No sidecar or column format changes.

**What differs from the flush writer.** A merged part decodes identically to what `writePart` writes
over the same rows, and is byte-identical to it in every shared-dictionary column, the stream id
column, constant columns, equality blooms, record keys, watermarks and identities. Reused body
and attribute Blooms preserve token membership. Other framed columns hold the same frames behind
a trailing directory (`FuzzMergeStreamedMatchesBuffered`). For a dictionary column no granule of
which joined, the flush sees the whole column and
writes one unframed stream, the merge has handed its frames out and keeps a trailer column with an
empty dictionary — which the next merge then reads by granule.

**A merge shares its compressors.** Several day writers are open at once, and a zstd encoder holds
its tables and window history for as long as its pool keeps it, so the merge makes one compressor for
frames and one for whole objects and hands both to every day writer (`block.WithFrameCompressors`,
`block.WithCompressors`); each is used by one writer at a time. A pool
per writer held 193 MiB of encoders at the peak of the real 8-day log merge, with the default 8 MiB
window. The merge's compressor is `block.NewFrameCompressor`, whose window is 1 MiB: a frame is the
64 KiB block plus one granule's stream, so every frame whose granule stream is under 960 KiB
compresses to the bytes the default window gives (the merge goldens are unchanged), and a larger one
matches no further back than 1 MiB. Its encoder is charged at 5 / 7 / 13 MiB (fast / default / best)
against 19 / 21 / 27 MiB at the default window. A part's whole objects — its dictionary regions, a
column written unframed, the stream id column — are not bounded by a frame; their compressor's window
fits the largest the sources' manifests allow (`mergeObjectBytes`: a byte column's sources'
dictionaries and streams together, capped at the default 8 MiB), so an object within it compresses
to the bytes the default window gives, and a merge of small parts charges a smaller encoder. The
compressors are not shared wider than the merge: a compressor's coders must stay inside the
`testing/synctest` bubble they were built in (`../encoding/ARCH.md`).

**What it holds, measured.** `TestMergeResidentFlatInPartSize` (trace-shaped, file backend): growing
the sources 8× (28.5 → 227.8 MiB decoded) moves the peak live heap from 16.4 to 34.3 MiB when the
output is sealed at 4 MiB, and from 16.7 to 34.3 MiB when it is written as one part — which, buffered,
held 257 MiB. The growth is the read windows filling to 1 MiB. On real stores (`MaxPartBytes` 64 MiB,
ZSTD best; peak live heap above what the opened store held):

| merge | sources (decoded / disk) | buffered | streamed |
|---|---|---:|---:|
| 8 trace parts, one day | 527.8 / 78.3 MiB | 815 MiB | 301 MiB |
| 8 log parts, 8 days | 274.1 / 17.3 MiB | 424 MiB | 275 MiB |

What remains is the read side — the sources' decoded shared dictionaries (57 MiB) and read windows
(46 MiB) on the trace merge — and, per open day writer, the part's dictionaries (the log merge holds
eight). The output parts are the same size on disk.

## Flush failure

A flush detaches the head, then writes the part off the lock, so **every step after the detach must be
undoable**. Any error before the publish folds the detached buffers back into the head (merging with
whatever arrived meanwhile), restores the side-store snapshot via `SideStore.Restore`, and clears
`e.flushing`. Nothing else holds those records: the part was never published, and the WAL checkpoint
only runs on a successful publish, so without the fold-back the rows would be lost the moment the next
flush overwrote the in-flight buffer.

### Out of space is not a retryable flush failure

The fold-back above is what makes a *transient* failure survivable; it does nothing for a disk that
is full, where the next flush fails identically and the head grows without bound. The shared
`internal/diskguard` (design and rationale in [`../engine/ARCH.md`](../engine/ARCH.md)) checks free
bytes and free inodes before the detach and latches either verdict, so `AppendBatch`/`ApplyPrimary`
reject with `backend.ErrNoSpace` instead of buffering records that cannot be stored. The abort path
also latches an ENOSPC the write itself returned.

The inode axis is sized from the **schema**: a record part is one object per column plus its blooms,
footer, identities and sidecars, and a record schema is an order of magnitude wider than a metric
one — width is exactly what the inode axis spends.

## Stream identity is part-scoped

Each part carries the identities of the streams it holds (`{part}/identity`, format in
`index/identity`), written and deleted with its other objects — the same shape and the same three
properties as the metrics engine. Retention self-cleans; a flush persists only the identities it wrote
(88 B for one new stream, ~40 B/stream, against a whole-set `streams.bin` re-encoded and rewritten on
**every** flush and merge whether or not the set changed); every node derives its live set from its own
parts. An older build's `streams.bin` is read at open and deleted once every live part carries its own
identities.

**The WAL must carry its own identities.** A flush checkpoints it, so a stream record logged when the
identity was first seen is gone afterwards; a record is logged again whenever a stream starts a fresh
**record buffer** (`head.needsStreamRecord`), once per actively-appending stream per flush window.
Without it a record logged after a checkpoint would reference a stream the log no longer describes, and
with identity in the parts (which retention can drop) nothing else would name it.

## Identity prune

`PruneIdentities` drops the identities retention leaves behind, which otherwise accumulate for the
process' lifetime under stream churn: `instance.id`-shaped attributes turn ~24 stable streams into ~15k.

The **live set** is every live part's stream ids, resident already in `part.ranges` (so unlike the
metrics engine it costs no I/O), plus the head and the mid-flush detachment. Symbol ids are dense and
referenced by the postings, so survivors are **rebuilt** into fresh structures off the engine lock
against `series.Index.View()` — immutable compact arenas, which registration only extends — then
swapped in under the lock. The swap re-registers what changed meanwhile (entries past the snapshot's
end, and streams the prune found dead that regained buffered records) and drops the rest's
out-of-order watermarks by key.

It runs after a merge, on a replica after the refresh adopting a new part set, and only when parts
actually went away. No ownership rule: identity is scoped to the part, so a node's live set means
exactly what this node can still serve. `Admin.PruneIdentities` forces a sweep past the size and
dead-fraction thresholds.

## Publish ordering

**Flush** seals the WAL as it detaches the head, writes the part's objects — identity included —
first, the bucket index last, then checkpoints the WAL through the sealed sequence, keeping the
segments that hold records appended during the part write (`wal/ARCH.md`, "Epochs"). The bucket index carries the flush watermark replay starts from — one slot per
writer, since the index is shared and the watermark is not (`wal/ARCH.md`, "Epochs") — so
writing it is the commit point and only what is already durable may be committed — each part is
written deferred and synced once with `backend.SyncPrefix` after its last sidecar, including any
`sym-*.bin` side data. A committed part
whose identities were missing would be **unrecoverable**: it holds rows no matcher can name, while the
advanced watermark makes replay skip the WAL records that would have re-registered them. The reverse
leftover is harmless — an uncommitted part is an orphan a later open sweeps, its identities never
loaded.

**Merge** is identical to the metric engine: sources are retired only after the bucket index naming
their replacement is committed. See [`../engine/ARCH.md`](../engine/ARCH.md), "Publish ordering".

**A rebased commit opens what it adopts**, so the index this engine publishes and the parts it
serves stay the same set; the adopted parts are readable but not owned. See
[`../engine/ARCH.md`](../engine/ARCH.md), "Adopted parts".

**Block identity** is allocated the same way: a flush output takes a fresh `{n}` at level 0, a merge
that writes one part the union of the block sets its inputs covered at one level above them, and a
merge that splits a fresh contiguous run plus the joint `bucketindex.Claim` over it. Numbering runs
above the index's persisted high-water mark within the committing tenure's term, and every
assignment is made per CAS attempt and written onto the part only once the commit lands. The
planning and allocation are the metric engine's (`bucketindex.Plan`), and so is the tenure fence on
every commit ([`../engine/ARCH.md`](../engine/ARCH.md), "A clustered commit is fenced by tenure"). See [`../engine/ARCH.md`](../engine/ARCH.md),
"Block identity is allocated by the commit that publishes the part".

**Repair** is identical to the metric engine, down to `Config.Repair` and its `bucketindex` types, the satisfaction rule (the
exact part, the largest containing part at a higher level, or a split group whose members are all
present), the member rounds that complete such a group and commit it whole where a lone member would duplicate rows, and the
two gates a want must clear before its loss is acknowledged as a revocable hole — the pass itself is
one shared implementation, `internal/repair`. A group committed piecemeal costs this engine more than
the metric one: records do not collapse by timestamp, so a lone fragment re-committed every cycle is
a duplicate every cycle. See [`../engine/ARCH.md`](../engine/ARCH.md),
"Repair — a want is discharged by committing a part", "An unrepairable want becomes a revocable
hole" and "A store without a cluster layer is its own complete owner set".

## Part identity & orphans

Part prefixes are `<prefix>/{partid}`, a minted globally unique id, and `LoadParts` sweeps orphans at
open — exactly as in the metric engine ([`../engine/ARCH.md`](../engine/ARCH.md), "Lifecycle and part
identity"), including the `Config.OrphanGrace` age guard that spares another writer's in-flight part
(a record merge is bounded by `MaxPartBytes` and `MergeMemoryBytes` rather than a ceiling, well
inside the one-hour default), and the replica exception: `RefreshReplica` sweeps nothing, because the owner's
in-flight part is not in the index yet, and a part the store lacks becomes a *pending* want rather than
an error — counted and disclaimed over (`Stats.WantedParts`, `Engine.WantOverlaps`) until a refresh
finds it or this node commits as an owner. `LoadPartsReadOnly` reaches that same sweep-nothing load
directly, for a handle that must not mutate the prefix at all (`storage.WithReadOnly`).

Reuse would be unsound here for one extra reason: two of a part's objects are conditional — `keys.bin`
is skipped when the rows carry no record attributes, the `sym-*.bin` sidecars when there is no side
data — so a new part would silently adopt a failed attempt's.

A merge that fails after writing deletes its own outputs rather than leaving them to the sweep, which
runs only at open: a merge failing the same way every cycle would otherwise strand a full set of
outputs per cycle until the next restart. Every sealed part and the one being finished are deleted
best-effort on any failure before the commit — reading an output back, finishing a part, a source
left undrained. The deletes run after the merge has released `flushMu` and its grant, so a stalled
backend holds up no flush and no other merge, and past a canceled context but within a 30 s
deadline, so a backend that stops answering delays only the failed merge, and only that long. The
deadline is cooperative: like every backend call the merge makes, it relies on the backend honouring
its context. A failed index commit deletes them too, unless the save
failed without saying whether it landed (`commitUnknownError`, any non-conflict save error): then
the index may name them, and they wait for the sweep that reads it. A delete that fails is logged and
likewise waits for the sweep; it never replaces the merge's own error.

A part the owner cannot open is handled identically: only `backend.ErrNotExist` drops it from
`Entries` and records a `bucketindex.Want` in the same compare-and-swap, every other error still
fails the load, and the sweep spares a wanted part's remaining objects
([`../engine/ARCH.md`](../engine/ARCH.md), "A part the owner cannot read becomes a want, not a
removal"). `AdoptWants` is shared with it too: obligations partsync discovers for parts a peer
holds that this index never named, which survive a load because nothing in the index implies them.

A load is all-or-nothing and a failed one fences every commit until a load succeeds, retried by
`ReloadFenced` each maintenance cycle; a reload keeps a flushed part whose commit failed; a part
corrupt over three consecutive loads becomes a want. All of it is shared with the metric engine
([`../engine/ARCH.md`](../engine/ARCH.md), "A failed load changes nothing, and fences every commit"
and "Corruption that persists is a want"). A corrupt record-keys footer (`ErrCorruptKeys`) counts as
corruption here too.

## Lifecycle guards

One flush and one merge may build concurrently when `FlushAdmission` supplies a shared memory
reservation; nil keeps them serialized. Reset, prune and repair take the build barrier exclusively.
Flush column/bloom scratch belongs only to the flush slot and is released with its reservation.
Side-store flushes retain serialized builds and acquire the whole shared pool because their active
Encode/Stored workspace is opaque. Publication, WAL ordering, reload epochs and source pins follow
[`../engine/ARCH.md`](../engine/ARCH.md).
### Memory accounting

| bound | meters |
|---|---|
| `headByteCap` (2 GiB, hard) | the live plus detached buffers: a bound on the *next* part's blobs |
| `MaxInFlightBytes` | everything resident |
| `byteColCap` (2 GiB, hard) | one fetch accumulator's blob per byte column |

A flush concatenates every stream's cells into one blob per byte column, indexed by `byteCol`'s int32
offsets, so overflowing `headByteCap` would write **negative offsets** into a part; past the cap
records are rejected as backpressure. It meters both sides of `head.inFlightBytes`, not just the live
half: a failed flush folds the detached buffers back in (`head.reattach`), so bounding only the live
buffers would let a reattach restore ~2x the cap and the next flush write those negative offsets.

**Invariant: every accumulation into a `byteCol` is bounded by its caller.** A fetch accumulator is
the second one. It merges the head, the in-flight flush buffer and every part the stream appears in,
so neither `headByteCap` (one buffer) nor `MaxPartBytes` (one part) bounds it, and a wide window over
a hot stream can exceed 2 GiB. The append paths do not check, so all three of its
producers reject first: `appendColsWindow` on the head path and projected range gathers on part reads, plus
`appendLazyRow` per row on the two-phase filtered scan (`gatherHits`), which appends out of a lazily
decoded part and is otherwise bounded by nothing but the read budget, which may be off. An overflow is
silent at the append and surfaces as a slice-bounds panic in `byteCol.at` once the accumulator is
ts-sorted.

**"Resident" includes the detached buffers.** `head.detach` moves them aside, but they — and the flush
columns built from them — live until the part is published, so their size is parked in
`head.detachedBytes` and `head.inFlightBytes` (= `HeadBytes` = `Stats.HeadBytes`) keeps counting it,
cleared at the publish or handed back by `head.reattach` on a failed flush, never both. Otherwise the
measure would read zero for the whole duration of a slow flush and `MaxInFlightBytes` would admit a
second full head on top of the one still being written out.

Published generations may contribute idle head buffers to a per-engine free list, bounded by
1 MiB of full backing-array capacity and 1,024 buffers. Publication first excludes frozen-head
readers and installs the parts; failed flushes reattach without recycling. Buffers are acquired
only while applying accepted rows, leaving fresh-buffer WAL identity logging intact. A generation
replaces the previous idle pool, and buffers over four times their current payload (with a 4 KiB
floor) are dropped, so a large-to-small workload does not retain its high-water mark.
`Stats.ReusableBytes`, facade `SignalStats.ReusableBytes` and `storage.head.reusable_bytes` report
idle capacity separately from flushable `HeadBytes`. Admission includes it and evicts idle buffers
before rejecting records; idle capacity never triggers flush pressure.

**How long it has been waiting** is `head.since`, stamped when the head takes its first bytes after a
flush and cleared by `head.detach` (`Stats.HeadAge`). Wall time, not record timestamps: backfill puts
arbitrarily old records in a brand-new head, so data time cannot say how long a flush has stalled.

**Stream identity sits outside that measure:** `Stats.IdentityBytes` reports the symbol table, stream
index, postings and per-stream watermarks on their own, since a flush drains records but not identities
— they outlive the data they named, and only `Reset` reclaims them. `OOOWindow` is likewise
**per-stream** (`head.streamNewest`), so a fast or clock-skewed stream cannot shed the slower ones
sharing the head and a stream's first record is never late; the watermarks outlive a flush and are
cleared only with the head.

Every append is a *run* over one stream — a `Batch` is one stream, and so are WAL replay and the
replica apply — so `head.appenderFor` resolves the record buffer and the watermark once per run
(`streamAppender`) instead of per record, which costs two map reads and, on the common monotonic
path, a map write for every record. The run carries its own watermark, so a record is still measured
against the newest record ahead of it in the same run; `commit` publishes it. A run that admits
nothing leaves the head untouched, which is what keeps `needsStreamRecord` true for a stream whose
whole batch was rejected.

**A logged write decides, logs, then applies.** With a WAL, `AppendBatch` and `ApplyPrimary` run every
record through `streamAppender.admit` — the out-of-order and in-flight-byte checks, charged against
the bytes already admitted in the same write rather than the head's growth — then write the log, and
only then `apply` the admitted records and `commit` the watermark. Applying first would leave a failed
log write's records in the head un-logged while the caller, seeing the error, retried; records are
append-only, so the retry would store them twice. Deciding first admits exactly what applying first
did, because under the exclusive lock the head grows only by this write's own records. Replay and the
replica apply keep the one-pass `append`: their records are already durable.

The side delta goes to the log **before** the records, and `ApplyPrimary` puts every side frame ahead
of the records in its payload. A delta is content-addressed and absorbing it again is a dedup, so a
delta that reached the log without its records costs nothing on retry; records that reached it ahead
of a failed delta would be replayed and then logged again.

## Fetch

Heavily tuned around decoding as little as possible.

### Stream resolution (`part.ranges`)

A part's stream index is a **slice of `{rowRange, id}` sorted by id**, not a map: rows are
`(stream, ts)`-ordered so each part's stream set is already ascending and each stream one contiguous
run, and `openPart` only sorts when a column arrives out of order. Planning merge-joins the query's
once-sorted ids against it to select live parts. Only unbudgeted filtered reads pre-size their
accumulators from part counts. Other reads stop at the first match during planning. At read time, one reusable per-part match buffer
feeds both granule selection and row gathering, including filtered and budgeted reads. It holds at
most the requested stream count rather than a parts × streams cache, covered by the plan's
per-stream memory reservation. The joins cost `O(ids + streams)` sequential comparisons with no
hashing, plus an `O(1)` min/max reject for disjoint id spaces.
Point lookups (`part.lookup`, used by the merge and by `streamInRangeLocked`) binary-search it.

Planning is what a fragmented store's fetch spends its time on: a query over 664 parts × 16.7k streams
resolves in **22.6 ms against 1.12 s** of `map[SeriesID]rowRange` probes, and **11 µs against 170 ms**
when the parts' id spaces are disjoint from the request. Hashing a 16-byte key per (part, stream) pair
was 41% of `Engine.Fetch` on the real log corpus — as much as decoding the columns the query reads —
and it runs under the read lock, so it also widened the window flush and merge publishes contend with.

### Granule time pruning (`granule.go`)

Every column of a part is **block-framed**, so a reader decodes one granule at a time, and the marks
sidecar carries each granule's `[minTime, maxTime]`. A windowed fetch decodes only the granules its
rows occupy. Without it part span is the *only* time filter records have, and a 15-minute query against
a day-wide part decodes the day: **286× the rows needed** on a real log corpus.

Selection comes from the **requested streams'** row ranges, not the whole part. Rows are
`(stream, ts)`-ordered, so granule bounds are not monotonic across a part, but each stream owns one
contiguous ts-ascending run — which is what makes a service-filtered query touch a handful of granules.
Selection walks the resolved per-part stream ranges shared with row gathering, so granule pruning
does not repeat stream resolution. `nil` means
"decode everything", returned both when marks are unusable and when nothing pruned, keeping the
whole-column path on its simpler route. Decoded rows land at their **part row offsets**, pruned or not,
so the row-range index and `tsWindow` work unchanged; rows outside selected granules are *unspecified*.

Timestamp pruning is safe when the ranged reader searches within each decoded granule and its
intersection with the stream's row range. Bulk row selection searches the whole timestamp vector
for a stream, so it decodes the full timestamp column to keep that vector sorted and valid.
Fixed timestamp marks also serve parts with independently framed byte columns. Readers compare
the marks with physical row ranges when timestamp and byte boundaries differ.

The stream id column stays unframed: a fetch resolves streams through the row-range index and never
decodes it.

Dictionary-framed body and attribute columns report each granule's distinct values and their row
counts. One pass feeds the granule Bloom and the part Bloom with the same probe hashes. The body
contributes words, and each attribute contributes its exact key and rendered value as a pair. A flush uses its whole-column builder if the bounded
accumulator fills or the encoder does not report the full column. The checksummed granule sidecar
can omit filters with large vocabularies or leave the column's tail unindexed at its size cap.
Filtered reads intersect the rejected row ranges with their time and stream windows before decoding
the condition or payload columns. Old parts and unreadable sidecars keep their original scan path.

Compacted trace parts can write a paged equality Bloom for each raw trace-ID granule. The raw
writer feeds the granule and part filters in one pass. Equality reads skip fully rejected row
ranges and bypass the pages when the timestamp marks already leave a small scan. The sidecar
uses the existing per-part byte allowance, and query admission bounds the page workspace.

### The rest of the read path

An optional store-wide decode cache retains parsed column directories and decompressed frames.
Each ranged reader clones the directory's cursor state and uses its own request context. Cache
keys include the immutable reader's generation, so reopening a repaired part cannot reuse stale
data. Merge scans with read-ahead use their own working buffers.

For label-presence hints, a part lazily builds a Bloom filter from its record-key footer and
stream identities. Raw and normalized names share a token, so aliases can keep an extra part.
Parts without complete metadata remain candidates. This needs no additional backend object
and never uses a separate key-enumeration snapshot to decide whether to drop a part.

| optimization | what it does |
|---|---|
| lazy column decode | materialize only columns the conditions + projection reference |
| one decode per part | rows distributed to per-stream accumulators, pre-sized from row-range counts |
| bloom pruning | skip a part whose per-column bloom proves a required token or value absent |
| top-N pushdown (`fetchtopn.go`) | find the timestamp cutoff for an unfiltered limit before decoding part payloads |
| recycling | `Recycle` pools the per-stream accumulator via `Batch.SetReleaseState` |

Budgeted scans can decode inputs for one following part while gathering the current part. Filtered
scans read ahead only the timestamp and predicate columns. A fully covered small unfiltered part
can read ahead its projection. Callback evaluation and result assembly stay in original part order.
The read-ahead allowance is at most 16 MiB and one eighth of each remaining read budget. Foreground
allocations can reclaim the allowance. Ranged scans, fixed-width ID lookups, and top-N use their
selective reads.

Budgeted ranged filter scans can also read a consecutive group of large surviving parts together.
The estimated rows and stored predicate bytes in the time window determine eligibility. The fetch
starts extra readers only when the query and shared budgets have room for the decode workspaces.
The caller reads one part, with at most three additional readers under a process-wide slot limit.
Each reader owns its cursors, predicate memos and partial results, and prunes granules inside its
part. Assembly follows part order to preserve rows tied at the same timestamp. Uncommitted results
are released on an admission failure and the rest of the fetch continues serially.

The split read RPC reconstructs concurrency-safe predicate callbacks. Direct callers can declare
that property with `fetch.Request.ConcurrentConditions`.

A body search projecting body touches just `ts`+`body`. Distribution bulk-appends in-window ranges,
filters in place, and skips the sort when already ts-ordered. Bloom pruning re-checks per row after the
skip ([`../index/ARCH.md`](../index/ARCH.md)).

Top-N (`Limit`, newest-first with `Reverse` and oldest-first otherwise) first compares timestamps.
The live and flushing heads share a timestamp cutoff under the snapshot lock, so the head copy
contains their best N rows and ties. Ref-held immutable parts are visited in timestamp order
outside that lock. The heap can stop once a part lies strictly past its cutoff. The payload pass
clips the copied heads and projects only the qualifying ranges of the remaining parts. Strict
cutoff comparisons preserve ties for the caller's exact ordering. Requests with row conditions
continue to find survivors by evaluating their predicates before trimming.

Beyond `Recycle`, part-decode int columns are **always** pooled: copied by value into accumulators,
they are dead once a part is distributed. Conditions over a non-fixed column are per-record
**attributes**, resolved by the zero-allocation `signal.LookupAttribute` over the `attrs` column.

### Two-phase filtered fetch (`fetchlazy.go`)

Taken for `AllConditions` + conditions, the by-id lookups:

1. Decode only ts and the *condition* columns (byte columns as lazy `chunk.DictColumn`, O(1) `At`) and
   record the matching rows. A part with no match — a bloom false positive — never decodes its
   projected columns.
2. Decode the rest and gather the recorded rows.

**Each row is matched once:** phase 2 replays phase 1's hit list, and the post-scan `filterPrefix`
re-applies the conditions only to the head/flushing-seeded accumulator prefix, part rows passing by
construction.

**Compiled conditions** (`fetcheval.go`) resolve each condition to its column once per part, then
evaluate cheap-first: equality bitmap → dictionary memo → int-value memo → per-row call.

A dictionary column memoizes per *distinct entry* (≤ 65536, filled lazily so a high-selectivity scan
pays only per touched entry), keeping a regex — or an attribute lookup that re-parses the `attrs` blob
— off the per-row path. An int column memoizes per *distinct value* over a small fixed non-negative
domain, where enum-shaped columns live (`severity`, status codes); a value outside it costs only a
range check. The domain is fixed, not derived from the column's own min/max: a deriving pass costs more
than it saves, since a condition short-circuited by an earlier, more selective one may never be probed
at all, so a memo must cost nothing until its first use. Reordering is sound because conditions are an
AND of pure predicates; `Match` stays an opaque callback.

**Equality fast path.** A budgeted fetch with one exact 16-byte condition on a sized, framed raw
column walks one granule at a time. It compares the fixed-width bytes directly, with a local decode
for variable-width granules, and records only matching row offsets. Timestamps and payload are
projected from the hit granules, and every equality hit still passes the caller's predicate. Other
layouts use the existing two-phase scan. The older unframed equality and set-membership paths can
scan a contiguous raw blob without dictionary decode.

## Part sidecars

| object | contents |
|---|---|
| `bloom-{col}.bin` | full-text and fixed-column equality Blooms |
| `attrs-equality/bloom-{col}.bin` and `attrs-equality/granule-bloom-{col}.bin` | part and granule Blooms for exact attribute pairs |
| `keys.bin` (`OTKY`, magic+version+CRC32C) | the part's distinct per-record **attribute keys** |
| `sym-{name}.bin` (`OTSP`) | the optional **side store**, in the signal's format (`../signal/ARCH.md`) |

The attribute namespace keeps filters optional for older readers, which look up different keys.
The current reader can apply equality probes to older attribute filters. Compaction rebuilds old
attribute filters so their word tokens do not carry forward.

The blooms are **advisory**: they only ever remove parts the per-row re-check would have removed
anyway, so a sidecar that is absent *or fails to decode* degrades to "this column does not prune
this part" — the part is scanned and the exact predicate decides. Opening the part logs the
corruption and continues; failing recovery instead would take a whole prefix offline over a
structure that changes no result, and a merge rewrites the sidecar. This matches the metric
engine's derived sidecars (`../engine/ARCH.md`), which fall back on absent or corrupt alike.

`keys.bin` holds keys, not values: the schema does not bound values, while keys are tiny.
`Engine.Keys` enumerates them across head ∪ in-window parts tagged with a `KeyScope` bitset
(resource/scope/series/record), so an embedder can list and push down record-attribute labels that
`Series`-based resolution cannot see. It is the enumeration twin of `Engine.Series`.
The head's distinct-key cache is append-invalidated and filled under the engine write lock, so
concurrent enumerations share a complete cache. This snapshot uses only resident identities,
buffers, part ranges and loaded key footers; it performs no backend I/O. Sorting the copied result
runs after unlocking. Cold enumeration already excludes writers while scanning the head;
the write lock also serializes cache hits with other engine readers. On linux/amd64 (Ryzen 9 5950X,
GOMAXPROCS=2), concurrent warm-cache enumeration over 100 streams × 100 records costs
70.18 µs/op versus 38.34 µs/op with shared locking (+31.84 µs, six 200 ms runs, p=0.002);
allocations remain 19.34 KiB and 1,925 per call.

`KeysContext(ctx, start, end)` preserves `Keys` results while attaching enumeration to the caller's
trace; `Keys` uses a background context for compatibility. `recordengine.keys.lock` covers waiting
for `LockState`; sibling `streams`, `records`, `parts`, and `sort` spans cover the work after admission.
The fixed span count is independent of stream and part counts. Aggregate `storage.streams`,
`storage.streams_matched`, `storage.parts_scanned`, `storage.parts_live`, `storage.part_lookups`, and
`storage.keys` attributes describe the work; no keys or values are exported. Stream membership skips
non-overlapping parts before searching their ranges, preserving inclusive time bounds.

**Values** need no sidecar: `Engine.ColumnValues` (`values.go`) unions each in-window part's
**column dictionary** — already the part's distinct value set — with a scan of the unflushed head,
so tag/label autocomplete costs O(distinct values) instead of decoding every record. The flat
fallback (`IDWidth == 0`, one entry per row) reads the same way because the accumulator dedups. With
`ValuesRequest.AttrKey` set the cells are serialized attribute blobs and only that key's value is
kept: each *distinct blob* is decoded once, which is still far below per-row. Values project through
`signal.Value.AppendText`, the form the matching layer compares against.

Three contract points the callers depend on: the result is a **superset** for the window (an
overlapping part contributes its whole dictionary, matching the fetch contract); `Limit` truncates
the sorted union to its lexicographically smallest values and does not signal that it did; and
numeric columns are not enumerable — a signal's numeric enums are a static set the caller knows.
Backend reads happen off the engine lock: the head is drained and the in-window parts acquired under
it, then released after their dictionaries are read.

Log label names use a severity existence check. A constant unset number and empty text exclude a
part from its manifest. A constant set severity proves a match when an observed time bound falls
inside the window. Ambiguous parts use time marks and budgeted column cursors, stopping at the first
match without retaining a result row set.

The side store is a content-addressed auxiliary store a signal attaches per batch (`Batch.Side`),
riding the part lifecycle: absorbed into a live accumulator, written as sidecars on flush, **unioned**
on merge (content addressing makes the union a plain dedup with no id remap) and **retained** to what
the output part's rows reach, and **restored** into the accumulator when a flush fails. Profiles'
symbol store is the first user; nil for logs/traces.

`SideStore.UnionBytes` bounds what `Union` and then `Stored` hold at once over sidecars of given
sizes and heads, so a merge can reserve the union before loading a sidecar; it must not undercount,
and it holds whatever the refs keep, since it cannot see them.

`Encode` and `Union` return the in-memory form; `SideStore.Stored` converts to the
on-disk form, and the engine applies it only to what `writeSidecars` writes: the flush snapshot once
per flush (shared by every part a split produces) and each merge output's retained union. A store
that compresses its sidecars thus pays that encode at flush and merge, never on the query path.

**A merge keeps only what its rows reach.** Each output writer collects the distinct `RefColumn` cells
it writes (counted in its resident bytes, O(distinct stacks) of the part), and `SideStore.Union`
decodes the inputs once and encodes only their closure. The decoded union lives for one output part's
`finish`; a day split into several parts decodes it once per part rather than holding it across the
merge's writers. Without it a retention rewrite would carry the symbols of
every row it dropped, and a split day would copy the whole union into every part.

**Reads hand out the pieces, not a union.** `Engine.ReadSide(start, end, head)` calls `head` with the
live store under the read lock (the signal snapshots it in its own form), and returns the in-flight
flush's snapshot plus the parts overlapping the window, newest first, acquired like a fetch's parts
so a merge cannot reclaim them before `Release`. Sidecar reads happen off the lock. Each part's side
data is self-sufficient — flush writes the accumulator every one of its records' batches was absorbed
into, and merge writes the closure of each output part's own rows — so a window's parts plus the
head and the flush snapshot hold every entry the window's records reference. A `SidePart.Key` is the
part prefix: unique and immutable, it keys a cache of the decoded side data without invalidation. The engine never unions on
the read path; merging N parts' tables per query is exactly the cost a signal-side cache avoids.

**Symbols follow their records' visibility.** A record is in exactly one of head / `e.flushing` / a
published part, and `Engine.ReadSide` must return the side data of all three the same way a fetch
reads all three. The flush's `Encode`+`Reset` at detach hands the accumulator's snapshot to
`e.flushingSide`, cleared under the same lock that publishes the part (whose sidecars now carry it) or
that restores it into the accumulator on abort. Without that hop the snapshot lives only in a
flush-local variable, and for the length of an object-store flush the detached records resolve their
symbols against an empty set — wrong answers, not an error.

**A replica's accumulator is bounded by its head.** A non-owning replica absorbs every replicated
delta and never flushes, so no `Reset` drains it. `RefreshReplica` calls `SideStore.Retain` with the
`RefColumn` cells of the records left in the head; the store keeps what they reach and drops the rest.
Correctness rests on two facts:

- **Trimmed records resolve from the parts that cover them.** The owner wrote those parts' sidecars
  from an accumulator that had absorbed the records' deltas. The sidecars are durable before the part
  is committed, and partsync copies a part's manifest after its other objects, so a part a replica
  loads has them.
- **Promotion stays complete.** Every head record's entries survive the rebuild, so the promoted node's
  first flush writes sidecars that cover its parts.

The rebuild derives liveness from the head because nothing else records it: a record carries no link
to the delta that brought its symbols. It costs one pass over the head's reference cells plus the kept
entries, and runs only when a trim dropped rows or a delta landed since the accumulator was last reset
or rebuilt.

**Rejected writes leave deltas behind.** A delta is absorbed before admission decides, and
`ApplyPrimary` forwards it even when every record is rejected, so the accumulator grows with no row to
trim or flush. Every absorb goes through `absorbSideLocked`, which marks the accumulator dirty; the
mark covers both roles. A replica, or a primary demoted before its next flush, rebuilds on refresh. An
owner whose head stays empty resets the store in the flush that finds nothing to detach: an empty head
references nothing, so a plain `Reset` is exact and needs no walk.

A non-empty flush would drain rejected deltas into its sidecars, and they would stay until a merge
retains the part's symbols to its rows. A second mark, `sideStray`, is
set when a write that absorbed a delta rejected any record, or failed after the absorb. It is also
set on every replayed delta (WAL restart, `ApplyReplicated`), which arrives without its write's
admission decision. A flush that finds the mark set runs the replica's `Retain` over the head before
the snapshot. A flush whose writes were all accepted skips that walk: a signal's delta carries only
what its batch's records reference (profiles resolve no stack for a dropped zero observation), so
the accumulator is already exact. The primary still forwards the rejected write's delta, so replicas
receive it. Their own refresh or flush retains it away the same way.

Log parts store `body_len` as an additional integer column. Flush derives it from byte offsets,
and compaction derives it from the payload already passing through the merge writer. It is part
metadata and leaves the ingest batch, replication payload, and WAL layout unchanged.

The byte-volume scan folds head offsets and persisted lengths into per-stream windows. Old parts
use a body cursor to get lengths and release their read reservation before advancing to the next
part. The storage owner ships window totals with stream identities for matcher rechecks.

## Cost attribution

`Engine.StreamCost` (`streamcost.go`) attributes the live parts to streams — or to a label's values
— with rows, decoded bytes, an apportioned compressed share, and per-column distinct estimates.
Three decisions shape it:

- **It reads, it does not accumulate.** Every input exists at write time, so accumulating it there
  looks free — it is not. Measured on real log bodies, the per-row work (one value hash, the digit
  collapse, one collapsed hash) costs 350 ns/row against a 2288 ns/row record merge: **+15% on the
  merge**, for one column, where bloom construction already takes ~21%. A write-time figure would
  also have to be *persisted* to survive a restart or describe parts this process did not write,
  which means a new sidecar and a format addition. Reading instead makes the report a decode the
  operator pays for once, on data of any age, and leaves flush and merge byte-for-byte unchanged.
- **Only byte columns are decoded.** An int column's rows are a fixed width, so its raw share
  follows from the row ranges alone; the same is true of the implicit ts and stream columns. The
  `(stream, ts)` sort order is what makes the whole pass tractable: a stream is one contiguous run,
  so the row ranges and the columns' compression frames (`block.ColumnReader.Frames`) both tile
  `[0, rows)` and one merged walk covers them.
- **The plan locks per part, not once.** Resolving streams to groups is proportional to the store's
  total stream count, so one lock over the whole plan stalls writers for as long as that takes
  (102 ms at 337k streams, growing linearly); per part it is 1.7 ms. Sorting happens off lock, and an
  identity pruned mid-plan falls back to the stream id, as it already does after a retention prune.

`DiskBytes` is an estimate and says so: a frame's compressed size is split across the streams whose
rows it holds by their raw-byte share, because compression is per column per frame and the frame is
the floor of what is separable. Distinct counts reuse `bloom.Sketch` — the same estimator the bloom
builder sizes its filters with, not a second one — held one pair per group for one column at a time
and bounded by `MaxSketchGroups`, so the sketch state is a budget rather than groups × columns.

## WAL & cluster

The WAL frame is signal-agnostic — an opaque engine-encoded payload plus an optional side frame.
`recordengine` owns the codec and `EncodeWAL`, the cluster write form, which appends the side frame so
the profile symbol store replicates. The accepted payload `ApplyPrimary` returns leads with the side
frames instead (see "A logged write decides, logs, then applies"); replicas apply either order. `ApplyPrimary`/`ApplyReplicated` mirror the metric engine's
primary-authoritative contract, and so does `RefreshReplica`'s **per-stream** trim watermark
([`../engine/ARCH.md`](../engine/ARCH.md), "Cluster surface"): a stream absent from every part keeps
its whole head, one present keeps every record past *its own* newest flushed timestamp — the bucket
index records time bounds per part only, and a part-wide figure is another stream's flush, which says
nothing about this one's durability.

`writePart` writes those watermarks beside the part as the `{prefix}/smax` sidecar
(`internal/watermark`, framing in [`../engine/ARCH.md`](../engine/ARCH.md)), so a refresh resolves them
without decoding the timestamp column. A part without the sidecar — or with one that does not pair
with its stream ranges — falls back to that decode. The result is held on the part handle, and
`loadPartsLocked` reuses handles by prefix across an index reload exactly as the metric engine does,
so the blooms, record keys, stream ranges and identities a part carries are read once rather than per
maintenance tick; a reused handle is probed with `block.PartPresent` so a part whose objects went away
still becomes a want. As there, a published part is never written. A handle is reused only while its
entry is unchanged, and a changed entry gets a fresh handle. `MergeShape` (through the ladder
selector's `fitsLevel`), `PartsDetailed` and the top-N scan (`orderPartsForLimit`, `beyondWatermark`)
read part fields after releasing the engine lock. Merge planning selects only committed handles, after retrying any pending publication, so
concurrent flushes cannot change source block metadata.

**A stream's identity frame is logged when the head registers the stream**, not when it first has an
accepted record. A stream is new exactly once, and replay drops records it cannot attribute to a
registered stream, so a first batch rejected in full (OOO window, in-flight bytes) would otherwise
strand every later record of that stream. The identity is written *before* the head commits the
registration (`head.admitStream` decides, `head.ensureStream` commits), so a failed write never leaves a
registered stream claiming a durability it does not have. An identity frame for a stream that never
gets rows is cheap and harmless.

## Flush compression measurement

`BenchmarkFlushCompression` measures encoding, identity/bloom sidecars and part read-back over the
memory backend; head preparation, WAL, index commits and disk latency are excluded. Its companion
`BenchmarkFlushCompressionFetch` reads all columns and recycles query batches. Both report logical
uncompressed column throughput. Stored bytes include every part object.

The deterministic synthetic corpora cover 16,384 templated log rows over 16 streams (repeated or
near-unique bodies), and 360 or 16,384 exemplar rows over 46 streams with random binary ids. They
exercise compression trade-offs, not a replay of deployment records. On Linux/amd64, Ryzen 5950X,
Go 1.27.3 (`nodwarf5`), six single-CPU samples give these stored bytes per item at `LevelFast`:

| corpus | codec-only | pure-Go Zstd | `gozstd` |
|---|---:|---:|---:|
| logs, repeated | 82.47 | 45.12 | 28.94 |
| logs, near-unique | 223.90 | 67.65 | 50.41 |
| exemplars, 360 | 50.15 | 50.17 | 49.33 |
| exemplars, 16,384 | 37.82 | 36.98 | 36.91 |

Flush remains codec-only: fast Zstd saves substantial log space, but brings negligible savings for
small high-entropy exemplars while increasing sealing and fetch cost. Pure-Go compressed sealing
also allocates substantially more memory; `gozstd`'s Go allocation counts omit its native workspace.
A single compression default across signals therefore hides materially different trade-offs.

Reproduce with `go test -run '^$' -bench '^BenchmarkFlushCompression' -benchmem -cpu=1 -count=6
-benchtime=500ms ./recordengine`; add `-tags gozstd` for the native backend. `LevelFast` maps to
klauspost's fastest preset in the default build and level 1 in the native build.

## Retention observability

Each authorized merge request records its cutoff and attribution as one tenure-scoped snapshot,
including when cleanup later defers or fails. Stats zero that snapshot when its claim is absent or
its term changed. This is requested policy, not a claim that physical cleanup completed.

Confirmed publication counts whole-part expiry drops and merges rewriting retention straddlers.
Drop bytes use the existing recorded stored-byte estimate, excluding unrecorded sidecars; retirement
may precede physical deletion while readers hold pins. Failed and unconfirmed commits count nothing.

## Batch ingestion

Admission visits rows in arrival order, preserving per-stream lateness and soft byte-cap semantics.
Unlogged writes apply contiguous accepted runs directly from the batch columns. Logged writes retain
accepted row indices until the records frame succeeds, then apply those runs; a failed write never
raises the head's watermark or stores unlogged rows. Both copy byte cells into head-owned blobs.

## Retention admission

Optional append timestamp floors reject expired rows before stream registration and record WAL
staging. `EnforceMinTimestamp` distinguishes a disabled limit from a zero or negative floor. Primary
admission filters first and replicates its accepted rows verbatim; replicas and WAL replay do not
recompute retention against a later clock.

With timestamp admission enabled, primary side deltas are queued until record admission finishes.
A transaction whose data rows are all rejected discards its associated side deltas; accepted rows
validate and absorb their deltas before WAL/head application. Pure side-only transactions remain
valid. Partial rejection retains the existing side-stray cleanup for unreferenced symbols.

## Physical integer range pruning

Under `AllConditions`, `Condition.Int64Range` rejects non-overlapping parts using existing
whole-column `ColumnDesc` extrema before opening timestamp or condition columns. Missing columns,
unsupported kinds and invalid statistics retain candidates. Heads still evaluate `Match`; flush and
merge maintain the same persisted extrema. No granule metadata or part format is added.

Merge scan handles close on success, partial open, retry and budget regrant, after output writers
release their borrowed granules. File sources reuse pooled raw read windows; their sizes and native
handle memory stay within the source admission bound. Backends without priced handles retain the
existing ranged/whole-object reads.
