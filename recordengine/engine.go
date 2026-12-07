package recordengine

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/diskguard"
	"github.com/oteldb/storage/internal/engineguard"
	"github.com/oteldb/storage/internal/mergeplan"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/internal/repair"
	"github.com/oteldb/storage/internal/retention"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

// Config configures an [Engine].
type Config struct {
	// Tenant labels engine telemetry with the public tenant ID.
	Tenant string
	// Schema is the per-record column set this engine stores (required; the signal supplies it).
	Schema *Schema
	// OOOWindow is a per-stream lateness bound: a record older than OOOWindow (nanoseconds) behind
	// the stream's own newest admitted record is rejected. 0 disables.
	OOOWindow int64
	// WAL, when non-nil, durably logs streams and records for crash recovery. nil ⇒ ephemeral.
	WAL *wal.SegmentWriter
	// Backend stores flushed parts. Required for [Engine.Flush]; nil ⇒ head-only.
	Backend backend.Backend
	// Prefix is the backend key prefix under which this engine's parts are written.
	Prefix string
	// OrphanGrace is how long after its id was minted a part no index entry names is spared by the
	// orphan sweep a load runs. A part's objects are written before the index commit that names them,
	// so over a shared store an unnamed part younger than this may be another writer's flush or merge
	// still in flight. It must outlast the longest write-to-commit window, a merge sized by
	// [Config.MaxPartBytes] and [Config.MergeMemoryBytes] written at the backend's sustained
	// throughput, plus the clock skew between the writers of the prefix. 0 ⇒ one hour.
	OrphanGrace time.Duration
	// Now is the clock for orphan grace, background retention rewrites, and merge scheduling metrics. nil ⇒ [time.Now].
	Now func() time.Time
	// Term reports this writer's current ownership term for Prefix — which tenure of the shard
	// this engine is writing as. It is stamped into every bucket index written, so a reader can
	// order two indexes of the same prefix even when neither the part names nor FlushedEpoch
	// moved; see [github.com/oteldb/storage/backend/bucketindex.Generation]. nil is a writer with
	// no cluster, whose generation is then a plain local counter.
	Term func() uint64
	// WriterID is this writer's stable identity — the cluster node id — under which its WAL flush
	// watermark is kept in the bucket index. It matters because that index is *shared*: over a
	// shared object store every replica of a shard commits one index object under one prefix, and
	// the watermark is a per-node count of that node's own flushes, so one scalar in a shared
	// object is meaningless to whichever node did not write it (see
	// [github.com/oteldb/storage/backend/bucketindex.WriterEpoch]).
	//
	// Empty is the anonymous writer: a single-writer engine, which keeps the sole pre-v4 slot.
	// Leaving it empty where two engines do share a prefix makes them share one slot, which is
	// the defect the slots exist to prevent.
	WriterID string
	// SideStore, when non-nil, is a signal-supplied content-addressed auxiliary store (e.g. the
	// profiles symbol store) that the engine persists as part sidecars on flush and unions on merge.
	// nil ⇒ no side data (logs, traces).
	SideStore SideStore
	// Obs is the observability handle (spans + metrics). nil ⇒ a no-op handle.
	Obs *obs.Obs
	// Signal is the signal label for this engine's metrics ("log"/"trace"/"profile"); the facade
	// sets it per signal. Empty ⇒ "record".
	Signal string
	// MaxPartBytes bounds flushed parts in decoded bytes. Zero disables flush splitting.
	MaxPartBytes int64
	// MergeCeilingBytes bounds merged parts in stored bytes, independently of flush size and memory.
	// Zero derives the cap from free space, up to 16 GiB; negative disables disk sealing.
	MergeCeilingBytes int64
	// LogMerge optionally tunes horizontal log output by input size.
	LogMerge LogMergeConfig
	// MergeMemoryBytes bounds resident merge state. Zero derives a process share; negative is unbounded.
	MergeMemoryBytes int64
	// ReadAdmission caps reads across engines sharing this budget. A nil budget adds no shared cap.
	ReadAdmission *readbudget.Budget
	// ScanCache shares immutable read-path data across queries and engines.
	ScanCache *block.ScanCache
	// MergeConcurrency reports how many merges may run concurrently in this process — the caller's
	// fan-out, which *caps* how many the memory budget admits rather than dividing it. nil or ≤ 1 ⇒
	// no cap beyond one.
	//
	// [MergeMemoryBytes] is what divides the allowance: it decides how many merges each get a usable
	// share, and taking the divisor from a number that tracks the core count instead would price a
	// memory quantity in CPUs. Nothing here enforces the division — that is [Config.MergeAdmission].
	MergeConcurrency func() int

	// MergeAdmission gates a merge on the memory it intends to hold: it is called once a merge has
	// selected its sources, with the bytes that merge may hold resident, and returns the function
	// that hands them back. A division of one budget across concurrent merges is only real if
	// something stops more than that many from starting.
	//
	// wait reports whether this caller may block for the budget. Every caller waits except the
	// maintenance loop's own merges ([MergeOptions.Background]), which run on goroutines the loop
	// must reclaim before it can service flush pressure — they take what is free and defer to the
	// next cycle otherwise. ok=false with a nil error is that deferral, not a failure.
	//
	// It is called *after* selection, so a cycle with nothing to compact never consults it at all.
	// nil admits every merge, which is the single-engine and test default.
	MergeAdmission func(ctx context.Context, bytes int64, wait bool) (release func(), ok bool, err error)
	// VerticalMerge lets eligible local compactions choose between horizontal and vertical streaming.
	VerticalMerge bool
	// FlushAdmission reserves the estimated resident flush working set. A non-nil callback enables
	// one flush build alongside one merge build; nil retains serialized maintenance. An oversized
	// flush must run alone, and the callback must release its reservation on every error.
	FlushAdmission func(ctx context.Context, bytes int64) (release func(), err error)

	// MergeCompression block-compresses the columns of merged (compacted) parts on top of their chunk
	// codecs — the cold, long-lived data. Flushed parts stay codec-only so ingest is cheap; the
	// background merge is where recompression is amortized. Record byte columns are dict-coded but not
	// entropy-coded, so ZSTD here is a large on-disk win (≈10× on log-shaped data). AlgorithmNone (the
	// default) keeps the legacy uncompressed behavior. When ordinary compaction has no work, parts
	// below this compression profile are rewritten in a bounded group, including sealed singletons.
	MergeCompression compress.Algorithm
	// MergeCompressionLevel is the level for MergeCompression (ZSTD only). 0 ⇒ the algorithm default.
	MergeCompressionLevel compress.Level
	// MinFreeBytes is the headroom the engine leaves unused on a backend that reports its free
	// space: a flush is refused, and the ingest path starts rejecting, once the medium holds less
	// than the pending part plus this. It leaves a merge room for its output — a merge must write
	// before it can retire the inputs it frees. 0 ⇒ [diskguard.DefaultReserveBytes]; negative ⇒ the
	// byte axis is not checked.
	MinFreeBytes int64
	// MinFreeInodes is the same headroom on the object-count axis, for a backend that reports free
	// inodes. It is checked separately because a part is many small objects: an inode table can
	// exhaust with the disk half empty, and byte accounting cannot see it. 0 ⇒
	// [diskguard.DefaultReserveInodes]; negative ⇒ the inode axis is not checked.
	MinFreeInodes int64
	// Repair pulls a part this engine holds in its index but cannot read back from a peer that
	// still has it, and says whether the part is gone from every owner. The cluster layer supplies
	// it over its transport; a single-node store supplies one that fetches nothing and answers for
	// an owner set of one. nil concludes nothing, so an outstanding want stays outstanding. See
	// [PartFetcher].
	Repair PartFetcher
}

// PartFetcher is the repair seam to the cluster; see [bucketindex.PartFetcher].
type PartFetcher = bucketindex.PartFetcher

// FetchResult is one want's outcome from a [PartFetcher].
type FetchResult = bucketindex.FetchResult

// Engine is one tenant's record store for a signal. Safe for concurrent use.
type Engine struct {
	retentionState retention.State
	cfg            Config
	mu             engineguard.Mutex
	// The build barrier excludes reset, prune and repair; admitted flush/merge builds take read slots.
	// Identity lifecycle precedes catalog -> writer -> reader-visible state (see ARCH.md).
	flushMu        sync.RWMutex
	identityMu     sync.RWMutex
	activeBuilds   atomic.Int32
	flushRun       sync.Mutex
	mergeRun       sync.Mutex
	mergePlanner   mergeplan.Planner
	promotionSince [len(mergeTierNames)]time.Time
	head           *head
	parts          []*part
	// repairs is what repair keeps across passes: its single-flight gate, absence evidence and
	// lifetime counts.
	repairs repair.State
	// mergeRunning counts callers while a [Engine.Merge] is executing (introspection liveness; see
	// [Engine.MergeRunning]). Set/cleared around the merge, not held during it.
	mergeRunning atomic.Int32

	// mergeDeferred records that the last merge selected a run and could not get the memory budget
	// to compact it. The facade reads it to order such an engine first next cycle — task order is by
	// head bytes, which the highest-ingest engines keep winning, so without this a quiet tenant
	// could be declined every cycle while its part count grew.
	mergeDeferred     atomic.Bool
	mergeFeedback     mergeFeedback
	nonReducingMerges atomic.Uint64
	// mergeReadWindow is how much of each source column a merge reads ahead per request
	// ([block.PartReader.ColumnScan]).
	mergeReadWindow int64
	// readCompressors is the one set of decompressors every part this engine opens reads through.
	readCompressors block.ReadOption
	// mergeGranule is the granule a merge writes its output at ([mergeGranuleRows]).
	mergeGranule int
	// mergeFrameBytes overrides frame packing for small split fixtures.
	mergeFrameBytes int
	// mergeCap overrides the disk cap in tests.
	mergeCap int64

	// lastMergeCap keeps introspection free of backend I/O.
	lastMergeCap atomic.Int64
	// idleMerges lets settled, uneven runs converge after fruitless selection rounds.
	idleMerges atomic.Int64
	// retiring holds parts removed from the live set by flush/merge, pending backend deletion once
	// their in-flight fetch readers drain (deferred reclamation; see reclaim.go).
	retiring []*part
	// flushing holds the record buffers detached from the head by an in-progress flush, kept readable
	// by fetch until the flushed part is published (then cleared, atomically with adding the part). It
	// closes the visibility gap a flush would otherwise open between draining the head and the part
	// becoming live. nil when no flush is in flight.
	flushing map[signal.SeriesID]*recordCols
	// flushingSide holds the side-store snapshot an in-progress flush took at detach, kept visible to
	// [Engine.ReadSide] until the part's sidecars are published (then cleared, atomically with
	// adding the part) or the flush aborts and restores it into the live accumulator. It closes the
	// symbol-visibility gap that mirrors the record gap [Engine.flushing] closes. nil when no flush is
	// in flight or the engine has no side store.
	flushingSide map[string][]byte
	// sideAbsorbed reports that the accumulator may hold entries no head record references: a delta
	// is absorbed before admission decides, so one whose records were all rejected adds no row for a
	// trim to drop or a flush to write. Set by [Engine.absorbSideLocked] and a flush's restore, cleared
	// when the accumulator is reset or retained.
	sideAbsorbed bool
	// sideStray reports that the accumulator may hold entries no head record references even on an
	// owner: a delta absorbed by a write that rejected records, or replayed without its write's
	// admission decision. The next flush retains the accumulator to the head before snapshotting it.
	sideStray bool
	// space latches disk pressure: a flush that finds the backend short of bytes or inodes (or one
	// that gets ENOSPC anyway) closes the ingest path until a later flush finds room. Without it a
	// full disk is invisible — the write is acked, the flush fails, and the head grows behind it.
	space *diskguard.Guard
	// identityDirty is set when a merge dropped rows or parts, or when a refresh adopted a part set
	// that lost one, so identities may now be dead and an identity prune
	// ([Engine.PruneIdentities]) has something to look for. Identities die no other way, so an
	// engine whose data has only grown skips the work entirely.
	identityDirty bool

	// flushBuf is the part-column buffer the last flush used, kept for the next one: the engine has a
	// single flusher and a part is fully written before the next flush begins, so its arrays can be
	// re-armed instead of reallocated and re-zeroed each time.
	flushBuf *flushColumns
	// bloomBuf is the scratch the bloom build of the last written part used, kept for the next one.
	// A part is written by a flush or a merge, both of which run under flushMu, so the same
	// single-writer argument as flushBuf applies — see [Engine.blooms].
	bloomBuf *bloomBuilder
	// walBuf and admitRows are the WAL payload and admitted-row scratch of [Engine.appendLogged], which
	// runs under the exclusive lock. The WAL copies a payload before returning, so the next write may
	// reuse it; one larger than walBufKeepBytes is dropped rather than kept resident.
	walBuf    []byte
	admitRows []int
	// flushedEpoch is the WAL flush watermark: the generation of the most recently flushed head
	// (persisted in the bucket index, under this writer's [Config.WriterID] slot). Current head
	// records are written to the WAL at flushedEpoch+1,
	// so on recovery the engine replays only WAL segments past flushedEpoch — exactly-once.
	flushedEpoch uint64
	// epochs are the named writers' WAL flush watermarks as of the index this engine last read or
	// committed, carried across its own commits so a peer's slot is never dropped by a rewrite
	// this engine makes. anonEpoch is the same for the anonymous slot, which this engine owns only
	// when [Config.WriterID] is empty.
	epochs    []bucketindex.WriterEpoch
	anonEpoch uint64
	// generation is the commit generation of the last bucket index this engine wrote, advanced on
	// every write. It is deliberately *not* reset by Reset: dropping the data does not entitle the
	// engine to write an index a replica would refuse as stale.
	generation bucketindex.Generation
	// indexed is the part set of the last bucket index this engine wrote, and removals the
	// tombstones it carried. Together they turn the next write's diff into a statement: a part
	// that was indexed and is not any more was removed *by this writer*, which is what lets a
	// replica tell a compaction from a loss.
	indexed  map[string]struct{}
	removals []bucketindex.Removal
	// wants are the repair obligations the last bucket index this engine wrote carried: parts it
	// holds an entry for but cannot read. They ride every commit like removals, and are discharged
	// only by committing a part that satisfies them (see repair.go).
	wants []bucketindex.Want
	// holes are the acknowledged losses carried in this engine's index: wants no owner could
	// supply, committed as entries with [bucketindex.Entry.Hole] set so a read, an operator and
	// the next repair pass all see them. They are kept out of e.parts — a hole names no objects
	// and there is nothing to open.
	holes []bucketindex.Entry
	// lostParts is the index's monotone data-loss counter, carried across commits and raised to a
	// rival's on rebase, so it is a cluster-visible fact and not a level a restart clears.
	lostParts uint64
	// allocated is the block high-water mark this engine last committed, carried across commits
	// and raised to a rival's on rebase for the same reason: identity must stay unique over the
	// shard's whole life, and the live set it could otherwise be derived from shrinks.
	allocated bucketindex.Block
	// established is the ownership term whose first commit has landed: until it equals the current
	// term, no commit of that tenure is allowed. See [Engine.establishTenureLocked].
	established uint64
	// catalog is the lineage catalog this engine last committed or adopted
	// ([bucketindex.Index.Catalog]): every split group's claim, kept after its members are gone.
	catalog []bucketindex.Claim
	// lineageWarned makes the warning that the catalog outgrew its target a once-per-engine one.
	lineageWarned atomic.Bool
	// pendingHoles are the losses the next commit must acknowledge. Like pendingWants they are
	// held rather than applied on the spot, so a commit that never lands leaves the want
	// outstanding instead of half-discharged.
	pendingHoles []bucketindex.Want
	// pendingWants are the ones a load discovered and the next commit must add. Keeping the
	// discovery pending rather than committing it on the spot is what makes dropping the entry and
	// recording the want one CAS commit instead of two.
	pendingWants []bucketindex.Want
	// adoptedWants are obligations handed in from outside (cluster/partsync, for parts a peer holds
	// that this index never named). Unlike pendingWants they survive a load: nothing in the index
	// implies them, so a reload would drop them before any commit could publish them.
	adoptedWants []bucketindex.Want
	// pendingBlocks are the block identities the index under construction chose for the parts that
	// do not have one yet. Applied only by the commit that lands — see [blockAssignment].
	pendingBlocks []blockAssignment
	// indexVersion is the backend version of the bucket index this engine last read or committed —
	// the token its next commit conditions on, so a rewrite that another writer got in front of is
	// refused rather than silently overwriting it (#392).
	indexVersion backend.Version
	// foreign are index entries a *concurrent* writer committed over this prefix, learned when a
	// commit lost the race and reloaded. They are carried into every later commit: this engine
	// knows nothing about those parts but must not drop them, because the entry is all that keeps
	// the part reachable. Empty for the single-writer case, which never reloads.
	foreign []bucketindex.Entry
	// foreignParts are the adopted entries' parts, opened so a query can read what the committed
	// index names. Keyed by prefix, they are deliberately *not* in e.parts: this engine does not
	// own them — it never merges, removes or deletes them — and treating them as its own would let
	// its next commit resurrect a part their writer had removed.
	foreignParts map[string]*part
	// loadErr is the error of the last index load that failed, nil once one succeeds. While it is
	// set the engine's view of the index is not the stored one, and every commit is refused.
	loadErr error
	// corruptLoads counts, per part prefix, the consecutive failed loads that found the part corrupt;
	// reaching [corruptLoadsBeforeWant] turns the part into a repair want.
	corruptLoads map[string]int

	// recPool recycles per-stream fetch accumulators (*recordCols) when a caller opts into batch
	// reuse via fetch.Request.Recycle and releases each batch. The accumulator's columns back the
	// returned batch, so they can only be pooled once the consumer signals it is done (see recycle).
	// Empty unless Recycle is requested — the default path never touches it.
	recPool sync.Pool
	// recycle is the single shared batch-release hook (one closure for every batch, so installing it
	// costs no per-batch allocation). It recovers the accumulator from the batch's release state and
	// returns it to recPool for the next fetch to re-arm.
	recycle func(*fetch.Batch)
	// i64Pool recycles the part-decode int columns (timestamp + int values). A part's decoded int
	// columns are copied by value into the per-stream accumulators (appendRange/appendRow), so they
	// are dead once a part is distributed and can always be reused — independent of Recycle and the
	// byte columns (which the accumulators alias and so must not be pooled here).
	i64Pool sync.Pool
}

var _ fetch.Fetcher = (*Engine)(nil)

// New returns an engine with an empty head over cfg.Schema.
func New(cfg Config) *Engine {
	if cfg.Obs == nil {
		cfg.Obs = obs.NewNop()
	}

	if cfg.Signal == "" {
		cfg.Signal = "record"
	}

	e := &Engine{
		cfg: cfg, head: newEngineHead(cfg), mergeReadWindow: defaultMergeReadWindow, mergeGranule: mergeGranuleRows,
		readCompressors: block.NewReadCompressors(),
	}
	if cfg.ScanCache != nil {
		compressors := e.readCompressors
		cache := block.WithScanCache(cfg.ScanCache)
		e.readCompressors = func(r *block.PartReader) {
			compressors(r)
			cache(r)
		}
	}
	e.space = diskguard.New(diskguard.Reserve{Bytes: cfg.MinFreeBytes, Inodes: cfg.MinFreeInodes})
	e.recycle = func(b *fetch.Batch) {
		if c, ok := b.ReleaseState().(*recordCols); ok {
			e.recPool.Put(c)
		}
	}

	if cfg.WAL != nil {
		cfg.WAL.SetEpoch(e.flushedEpoch + 1) // first head generation
	}

	return e
}

// Batch is one stream's projected records in the engine's column layout: the primary timestamps
// plus the int and byte column vectors in the schema's per-kind order. The signal package builds
// it; the engine treats the columns opaquely. Byte slices may alias the source batch (the head
// clones them on append).
type Batch struct {
	Stream   signal.SeriesID
	Identity func() signal.Series // materialized only when the stream is newly seen
	Ts       []int64
	Ints     [][]int64  // len == schema int count; Ints[k][row]
	Bytes    [][][]byte // len == schema byte count; Bytes[k][row]
	// Side is an optional encoded side-store delta (the content-addressed symbols this batch's
	// records reference, and nothing else: a fully accepted batch's delta is flushed without a
	// reachability walk) absorbed by [Config.SideStore]. nil when the engine has no side store.
	Side []byte
}

// Len returns the number of records in the batch.
func (b *Batch) Len() int { return len(b.Ts) }

// ByteSize returns the in-flight memory the batch's records occupy (timestamps, int columns, and
// the lengths of the byte columns) — the size a caller charges against an ingest-rate budget.
func (b *Batch) ByteSize() int64 {
	n := int64(8 * len(b.Ts))
	for k := range b.Ints {
		n += int64(8 * len(b.Ints[k]))
	}

	for k := range b.Bytes {
		for _, v := range b.Bytes[k] {
			n += int64(len(v))
		}
	}

	return n
}

// AppendBatch ingests one stream's records: it registers the stream on first sight, appends each
// record through the admission limits (OOO window, cardinality, in-flight bytes), and logs accepted
// records to the WAL. It returns an [AppendResult] breaking accepted/rejected down by reason, so the
// caller can report an exact OTLP partial-success. Safe for concurrent use.
func (e *Engine) AppendBatch(b *Batch, limits AppendLimits) (AppendResult, error) {
	if err := e.refuseWrite(); err != nil {
		return AppendResult{}, err
	}

	e.mu.LockWriter()
	defer e.mu.UnlockWriter()

	expired := 0
	if limits.EnforceMinTimestamp {
		for _, ts := range b.Ts {
			if ts < limits.MinTimestamp {
				expired++
			}
		}
		if expired == len(b.Ts) {
			return AppendResult{RejectedRetention: expired}, nil
		}
	}
	// Cardinality is a per-batch decision (a batch is one stream): if this stream is new and the
	// head is at the cap, the whole batch is rejected and the stream is not registered.
	isNew, ok := e.head.admitStream(b.Stream, limits.MaxSeries)
	if !ok {
		return AppendResult{RejectedCardinality: len(b.Ts) - expired, RejectedRetention: expired}, nil
	}

	// The stream's identity is logged when the stream is registered — not when it first has an
	// accepted record: a stream reports as new exactly once, so a first batch rejected in full (OOO
	// window, in-flight bytes) would leave the head holding a stream with no durable identity, and
	// replay drops records it cannot attribute to a registered stream — and again whenever it starts
	// a fresh record buffer, which is what keeps the log self-contained across the checkpoint a flush
	// performs (see [head.needsStreamRecord]). The record is written before the head commits the
	// registration, so a failed write leaves no stream claiming a durability it does not have; a
	// series record for a stream that never gets rows is cheap and harmless.
	identity := b.Identity
	if isNew || e.head.needsStreamRecord(b.Stream) {
		s := b.Identity()
		identity = func() signal.Series { return s }

		if e.cfg.WAL != nil {
			if err := e.mu.WithReaders(func() error { return e.cfg.WAL.WriteSeries(b.Stream, s) }); err != nil {
				return AppendResult{}, errors.Wrap(err, "log stream identity")
			}
		}
	}

	e.head.ensureStream(b.Stream, identity, limits.MaxSeries)

	if e.cfg.WAL == nil {
		return e.appendUnlogged(b, limits)
	}

	return e.appendLogged(b, limits)
}

// MergeDeferred reports whether the last merge selected parts but could not claim the process merge
// budget, so it compacted nothing. The maintenance loop schedules such an engine ahead of the
// others on its next pass; it is also the signal an operator wants when part counts climb while
// merges look idle.
func (e *Engine) MergeDeferred() bool { return e.mergeDeferred.Load() }

// HeadBytes returns the engine's buffered record bytes — the in-flight memory measure for
// [AppendLimits.MaxInFlightBytes]. It counts the live head plus the buffers an in-flight flush has
// detached but not yet published: those stay resident, so the measure must not dip to zero (and let
// a second head in) for the duration of a slow flush.
func (e *Engine) HeadBytes() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.head.inFlightBytes()
}

// IdentityBytes returns the resident bytes of the engine's identity state — the symbol table, the
// stream index, the postings lists and the per-stream out-of-order watermarks. It is reported
// separately from [Engine.HeadBytes] because a flush does not drain it: identities outlive their
// records and are cleared only by [Engine.Reset], so this number tracks the engine's all-time
// stream count, not its buffered data.
func (e *Engine) IdentityBytes() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.head.identityBytes()
}

// Stats is an in-memory snapshot of a record engine's state for introspection (no backend I/O).
type Stats struct {
	// RetainFrom is the last authorized requested cutoff; cleanup may still be pending.
	RetainFrom int64
	// RetentionBoundBy identifies the bound behind RetainFrom.
	RetentionBoundBy RetentionBound
	Streams          int64 // distinct streams ever seen (index span: head ∪ flushed)
	HeadRecords      int64 // records currently buffered in the head (unflushed)
	HeadBytes        int64 // buffered record bytes, head + in-flight flush (the in-flight memory measure)
	// ReusableBytes is idle head-buffer capacity, evicted before it can block record admission.
	ReusableBytes int64
	// HeadAge is how long the head has been accumulating since its last flush (0 when empty) —
	// the flush lag, which no data-time field here reports (backfill makes record timestamps
	// useless as a measure of it).
	HeadAge time.Duration
	// IdentityBytes is the resident identity state (symbols + stream index + postings + OOO
	// watermarks) — memory a flush does not drain, and which no other counter here reports.
	IdentityBytes int64
	Parts         int   // flushed immutable parts
	MinTime       int64 // oldest flushed record time (unix ns); 0 when no parts
	MaxTime       int64 // newest record time across parts and the head (unix ns); 0 when empty
	// OutOfSpace is set while the engine refuses writes because its backend is out of bytes or
	// inodes. Reads still answer from what is on disk; it clears when a flush finds room again.
	OutOfSpace bool
	// WantedParts is the repair obligations outstanding right now: parts the index names that this
	// node cannot read and has not yet got back. Non-zero means the shard is not fully repaired.
	WantedParts int
	// Holes is the index entries that stand for an acknowledged loss rather than a part (see
	// [bucketindex.Entry.Hole]). A read overlapping one is short by whatever that part held, so a
	// hole is reported apart from Parts and never counted among them.
	Holes int
	// LostParts is the shard's monotone data-loss count as its index records it: the holes its
	// writers have ever committed, including ones since revoked. It never decreases, and every
	// owner of the shard reads the same number.
	LostParts uint64
	// IndexFenced is set while the last index load failed: the engine refuses every commit, so
	// flushes keep their records in the head, and it retries the load until one succeeds.
	IndexFenced bool
	// IndexLoadErr is the error of the failed load behind IndexFenced, nil while not fenced.
	IndexLoadErr error
	// TenureUnestablished is set while this clustered engine holds the shard's claim but its
	// tenure's first commit has not landed: it commits nothing, so flushes keep their rows in the
	// head, and every flush and merge tries again.
	TenureUnestablished bool
}

// Stats returns an in-memory snapshot of the engine's state under a single read lock (no backend
// I/O, no decode), safe to poll at dashboard cadence. Part byte sizes are not included.
func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()

	request := e.retentionRequest()
	s := Stats{
		RetainFrom: request.Cutoff, RetentionBoundBy: request.Bound,
		Streams:       int64(e.head.series.Len()),
		OutOfSpace:    e.space.Exhausted(),
		HeadBytes:     e.head.inFlightBytes(),
		ReusableBytes: e.head.reusableSize(),
		HeadAge:       e.head.age(),
		IdentityBytes: e.head.identityBytes(),
		Parts:         len(e.parts),
		WantedParts:   len(e.wants) + len(e.pendingWants) + len(e.adoptedWants),
		Holes:         len(e.holes),
		LostParts:     e.lostParts,
		IndexFenced:   e.loadErr != nil,
		IndexLoadErr:  e.loadErr,

		TenureUnestablished: e.tenureUnestablishedLocked(),
		MaxTime:             e.head.newest,
	}

	for _, buf := range e.head.records {
		s.HeadRecords += int64(buf.len())
	}

	for i, p := range e.parts {
		if i == 0 || p.minTime < s.MinTime {
			s.MinTime = p.minTime
		}

		if p.maxTime > s.MaxTime {
			s.MaxTime = p.maxTime
		}
	}

	return s
}

// Fetch implements [fetch.Fetcher] over head ∪ flushed parts: it resolves matchers to streams,
// gathers each stream's in-window records (decoding only the referenced columns), applies the
// column conditions and projection, and returns one batch per stream sorted by timestamp.
func (e *Engine) Fetch(ctx context.Context, r fetch.Request) (_ fetch.Iterator, rerr error) {
	// admitted flips once the reservation is handed to the returned iterator; until then every exit
	// path returns it.
	var admitted bool
	ctx = e.cfg.Obs.Base(obs.WithTenant(ctx, e.cfg.Tenant))
	defer func() {
		e.cfg.Obs.Fetch.ReadBudget(ctx, e.cfg.Signal, readbudget.From(ctx).Peak(), errors.Is(rerr, readbudget.ErrExceeded))
	}()

	ctx, span := e.cfg.Obs.Tracer.Start(ctx, "recordengine.fetch",
		trace.WithAttributes(attribute.String("storage.prefix", e.cfg.Prefix)))
	defer span.End()

	ctx, pf := profile.Begin(ctx, "recordengine.fetch")
	defer pf.End()

	startNs := time.Now()
	log := zctx.From(ctx)
	log.Debug("fetch start",
		zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
		zap.Int("matchers", len(r.Matchers)), zap.Int("conditions", len(r.Conditions)))

	// The label index sorts lazily on first read after a write; do that one-time sort under the
	// exclusive lock so concurrent fetches never race on it.
	e.mu.RLock()
	for !e.head.indexSorted() {
		e.mu.RUnlock()
		e.mu.LockState()
		e.head.ensureIndexSorted()
		e.mu.UnlockState()
		e.mu.RLock()
	}

	_, rpf := profile.Begin(ctx, "resolve-matchers")
	ids := e.head.resolve(r.Matchers)
	rpf.Add("series_matched", int64(len(ids)))
	rpf.End()

	partsScanned := len(e.parts)

	// plan is set once planFetch runs (nil when len(ids)==0 short-circuits before it); record reads
	// its per-prune-reason counts when available so the EXPLAIN ANALYZE / pprof-visible counters
	// (parts_pruned_time, parts_pruned_bloom, parts_live) reflect this fetch even on the empty path.
	var plan *fetchPlan

	record := func(rows int) {
		pf.Add("series_matched", int64(len(ids)))
		pf.Add("parts_scanned", int64(partsScanned))
		pf.Add("rows", int64(rows))
		span.SetAttributes(
			attribute.Int("storage.series_matched", len(ids)),
			attribute.Int("storage.parts_scanned", partsScanned),
			attribute.Int("storage.rows", rows),
		)

		if plan != nil {
			pf.Add("parts_pruned_time", int64(plan.partsPrunedTime))
			pf.Add("parts_pruned_bloom", int64(plan.partsPrunedBloom))
			pf.Add("parts_pruned_range", int64(plan.partsPrunedRange))
			pf.Add("parts_live", int64(len(plan.liveParts)))
			pf.Add("parts_read_ahead", int64(plan.partsReadAhead))
			pf.Add("parts_filtered_ranged", int64(plan.partsFilteredRanged))
			pf.Add("ranged_filter_rows", plan.rangedFilterRows)
			pf.Add("granule_bloom_rows_skipped", plan.granuleBloomRowsSkipped)
			pf.Add("parts_skipped_limit", int64(plan.partsSkippedLimit))
			pf.Add("rows_total", plan.rowsTotal)
			pf.Add("rows_live", plan.rowsLive)
			span.SetAttributes(
				attribute.Int("storage.parts_pruned_time", plan.partsPrunedTime),
				attribute.Int("storage.parts_pruned_bloom", plan.partsPrunedBloom),
				attribute.Int("storage.parts_pruned_range", plan.partsPrunedRange),
				attribute.Int("storage.parts_live", len(plan.liveParts)),
				attribute.Int("storage.parts_filtered_ranged", plan.partsFilteredRanged),
				attribute.Int64("storage.ranged_filter_rows", plan.rangedFilterRows),
				attribute.Int64("storage.granule_bloom_rows_skipped", plan.granuleBloomRowsSkipped),
				attribute.Int("storage.parts_skipped_limit", plan.partsSkippedLimit),
				attribute.Int64("storage.rows_total", plan.rowsTotal),
				attribute.Int64("storage.rows_live", plan.rowsLive),
			)
		}

		span.SetAttributes(attribute.Int64("storage.read_budget_peak_bytes", readbudget.From(ctx).Peak()))
		e.cfg.Obs.Fetch.Record(ctx, e.cfg.Signal, time.Since(startNs), int64(len(ids)), int64(partsScanned), int64(rows))
		log.Debug("fetch done",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
			zap.Int("series_matched", len(ids)), zap.Int("parts_scanned", partsScanned),
			zap.Int("rows", rows), zap.Duration("took", time.Since(startNs)))
	}

	if len(ids) == 0 {
		e.mu.RUnlock()
		record(0)

		return fetch.NewSliceIterator(nil), nil
	}

	// Plan under the read lock: seed each stream's accumulator from the head, select and acquire the
	// live parts to read, and capture stream identities. Releasing the lock before the backend reads
	// lets appends and flush/merge proceed concurrently — the acquired parts can't be reclaimed until
	// we release them, so the lock-free reads never race a delete.
	plan, planErr := e.planFetch(ctx, ids, r)
	e.mu.RUnlock()

	defer plan.releaseParts()

	defer func() {
		if rerr != nil || !admitted {
			plan.releaseBudget()
		}
	}()
	if planErr != nil {
		span.RecordError(planErr)
		return nil, planErr
	}

	if err := plan.readParts(ctx); err != nil {
		span.RecordError(err)

		return nil, err
	}

	// Pass 1: filter and ts-sort each matched stream's accumulator, collecting the non-empty
	// survivors and the running total row count (for the limit pushdown).
	survivors := make([]matchedStream, 0, len(plan.accs))
	total := 0

	for i, id := range ids {
		acc := plan.accs[id]
		if acc == nil {
			continue
		}

		if plan.headRows != nil {
			// Only the head/flushing-seeded prefix needs filtering: the part rows appended after it
			// were matched during the scan itself (fetchlazy.go).
			acc.filterPrefix(r.Conditions, plan.headRows[id])
		}

		if acc.len() == 0 {
			continue
		}

		acc.sortByTs()
		survivors = append(survivors, matchedStream{id: id, acc: acc, identityRef: plan.identityRefs[i]})
		total += acc.len()
	}

	// Limit pushdown: trim the survivors to the global top-N records by timestamp (newest when
	// Reverse, else oldest), keeping boundary ties so the result is a correct superset.
	if plan.limit <= 0 && r.Limit > 0 && total > r.Limit {
		limitTrim(survivors, r.Limit, r.Reverse, plan.memory == nil)
	}

	// Pass 2: materialize the (trimmed) survivors into batches.
	var (
		batches []*fetch.Batch
		rows    int
	)

	for _, sv := range survivors {
		if sv.acc.len() == 0 {
			continue
		}

		var identity signal.Series
		if sv.identityRef >= 0 {
			identity = plan.identities.At(sv.identityRef, nil)
		}
		b := sv.acc.toBatch(sv.id, identity, r.Projection)

		if r.SecondPass != nil && !r.SecondPass(b) {
			continue
		}

		if r.Recycle && plan.memory == nil { // budgeted buffers do not retain unaccounted pool capacity
			b.SetReleaseState(sv.acc)
			b.SetRelease(e.recycle)
		}

		batches = append(batches, b)
		rows += len(b.Timestamps)
	}

	record(rows)

	admitted = true

	return &budgetedIterator{Iterator: fetch.NewSliceIterator(batches), release: plan.releaseBudget}, nil
}

// matchedStream pairs a matched stream's id with its accumulated, ts-sorted records during a fetch.
type matchedStream struct {
	id          signal.SeriesID
	acc         *recordCols
	identityRef int
}

// limitScratch pools the []int64 scratch limitTrim uses to find the boundary timestamp, so the
// per-query selection allocates nothing in steady state.
var limitScratch = sync.Pool{New: func() any { s := make([]int64, 0, 4096); return &s }}

// limitTrim trims the ts-sorted survivor accumulators in place to the global top-N records by
// timestamp: the newest `limit` when reverse, else the oldest. It keeps every row tying at the
// boundary timestamp — so the kept set is a superset of the exact top-N (≥ limit rows), and a caller
// applying its own ordering+limit never loses a boundary row. Each acc is already ascending by ts.
// The caller guarantees the survivors hold more than `limit` rows in total.
func limitTrim(survivors []matchedStream, limit int, reverse, pooled bool) {
	// Find the boundary timestamp: the limit-th value from the kept end across all survivors. A
	// pooled scratch holds every timestamp; sorting int64s is allocation-free and reflection-free.
	bufp := new([]int64)
	if pooled {
		bufp = limitScratch.Get().(*[]int64)
	}
	all := (*bufp)[:0]

	for _, sv := range survivors {
		all = append(all, sv.acc.ts...)
	}

	slices.Sort(all)

	var threshold int64
	if reverse {
		threshold = all[len(all)-limit] // limit-th largest ts
	} else {
		threshold = all[limit-1] // limit-th smallest ts
	}

	*bufp = all
	if pooled {
		limitScratch.Put(bufp)
	}

	for _, sv := range survivors {
		ts := sv.acc.ts
		if reverse {
			// Keep the suffix ts >= threshold: find the leftmost index at or past threshold by
			// never reporting equality, forcing the search past every smaller element.
			lo, _ := slices.BinarySearchFunc(ts, threshold, func(t, target int64) int {
				if t < target {
					return -1
				}

				return 1
			})
			sv.acc.keep(lo, len(ts))
		} else {
			// Keep the prefix ts <= threshold: find the leftmost index strictly past threshold,
			// same never-equal trick as above but on the other side of the boundary.
			hi, _ := slices.BinarySearchFunc(ts, threshold, func(t, target int64) int {
				if t <= target {
					return -1
				}

				return 1
			})
			sv.acc.keep(0, hi)
		}
	}
}

// Series returns the identities of the streams matching matchers that hold at least one record in
// [start, end] — the enumeration primitive behind profile-type / label listing. A zero start AND
// end disables the time filter (return every matching stream). The time filter is part-overlap
// granular (a returned stream is guaranteed to match the matchers; its in-window records are a
// superset check). Safe for concurrent use.
func (e *Engine) Series(matchers []fetch.Matcher, start, end int64) []signal.Series {
	e.mu.RLock()
	for !e.head.indexSorted() {
		e.mu.RUnlock()
		e.mu.LockState()
		e.head.ensureIndexSorted()
		e.mu.UnlockState()
		e.mu.RLock()
	}

	defer e.mu.RUnlock()

	ids := e.head.resolve(matchers)

	out := make([]signal.Series, 0, len(ids))
	for _, id := range ids {
		if !e.streamInRangeLocked(id, start, end) {
			continue
		}

		if s, ok := e.head.series.Get(id); ok {
			out = append(out, s)
		}
	}

	return out
}

// appendWindowRows appends rows of cols in [rng.start, rng.end) whose timestamp is in [start, end]
// to acc, bulk-appending the whole range when it falls entirely in the window. It errors rather than
// overflowing a byte column's int32 offsets, which would otherwise surface as a slice-bounds panic
// once the accumulator is sorted or read.
func appendWindowRows(acc, cols *recordCols, rng rowRange, start, end int64) error {
	// A stream's range is ts-ascending (rows are (stream, ts)-sorted), so binary-search the [start,end]
	// sub-range and append it in one contiguous copy — instead of a per-row timestamp compare over the
	// whole range, which is O(range) even when the window selects only a slice of it. This mirrors the
	// filtered path's [fetchPlan.scanMatches], which already narrows via [tsWindow].
	w := tsWindow(cols.ts, rng, start, end)
	if w.start < w.end {
		if name, over := acc.appendRangeOverflows(cols, w.start, w.end); over {
			return errors.Errorf("fetch result too large: column %q exceeds %d bytes for one stream; "+
				"narrow the time window or set a limit", name, byteColCap)
		}

		acc.appendRange(cols, w.start, w.end)
	}

	return nil
}

// Flush writes the head's buffered records to a new immutable part and clears the buffers. No-op if
// the head is empty. Requires a [Config.Backend].
func (e *Engine) Flush(ctx context.Context) error {
	ctx = e.cfg.Obs.Base(obs.WithTenant(ctx, e.cfg.Tenant))
	ctx, span := e.cfg.Obs.Tracer.Start(ctx, "recordengine.flush",
		trace.WithAttributes(attribute.String("storage.prefix", e.cfg.Prefix)))
	defer span.End()

	startNs := time.Now()
	log := zctx.From(ctx)
	log.Debug("flush requested", zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix))

	rows, written, err := e.flush(ctx)
	if err != nil {
		span.RecordError(err)
		log.Error("flush failed",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix), zap.Error(err), zap.Duration("elapsed", time.Since(startNs)))

		return err
	}

	if rows > 0 {
		span.SetAttributes(attribute.Int("storage.rows", rows), attribute.Int64("storage.flush.bytes", written))
		e.cfg.Obs.Flush.Record(ctx, e.cfg.Signal, time.Since(startNs), int64(rows), written)
		log.Debug("flushed head to part",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
			zap.Int("rows", rows), zap.Int64("bytes", written),
			zap.Duration("took", time.Since(startNs)))
	} else {
		log.Debug("flush no-op (empty head)",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix))
	}

	return nil
}

// Reset discards all data (head + parts, including the records an in-flight flush detached) and
// deletes this engine's objects, returning it to the empty state without reallocating. It waits for
// an in-flight flush or merge to finish first, so that operation cannot publish its part into the
// reset engine. Objects of parts a concurrent fetch is still reading are left for the deferred
// reclaim ([reclaimRetired], run by the next flush/merge cycle) rather than deleted underneath the
// reader. Safe for concurrent use.
func (e *Engine) Reset(ctx context.Context) error {
	e.flushMu.Lock() // drain an in-flight flush/merge; it would otherwise publish into the empty engine
	defer e.flushMu.Unlock()

	e.mu.Lock()
	if e.cfg.Backend != nil {
		err := e.mu.WithReaders(func() error {
			ix, err := bucketindex.Load(ctx, e.cfg.Backend, e.indexKey())
			if err != nil {
				return err
			}
			if len(ix.SeriesRoots) > 0 || len(ix.RetiredSeriesRoots) > 0 {
				return errors.New("recordengine: separate series catalogs are unsupported")
			}
			return nil
		})
		if err != nil {
			e.mu.Unlock()
			return err
		}
	}
	e.mergeFeedback.prune(nil)
	e.clearPromotionWaits(obs.WithTenant(ctx, e.cfg.Tenant))
	e.head = newEngineHead(e.cfg)
	e.flushing = nil // discarded with the head: Reset drops the records, it does not flush them
	e.flushingSide = nil

	if e.cfg.SideStore != nil {
		e.cfg.SideStore.Reset()
	}

	e.sideAbsorbed, e.sideStray = false, false

	if e.cfg.Backend == nil {
		e.parts, e.retiring = nil, nil
		e.mu.Unlock()

		return nil
	}

	e.retireLocked(e.parts)
	e.parts = nil
	for _, p := range e.foreignParts {
		p.closeReaders()
	}
	// Adopted parts are dropped, not retired: this engine does not own their objects. Reset wipes
	// the whole prefix below, which is what makes it destructive.
	e.foreign, e.foreignParts = nil, nil
	e.mu.Unlock()

	// Delete the drained parts' objects (and re-queue the ones still being read), then sweep whatever
	// is left under the prefix — the index, the stream index, and any part with no live reader.
	e.reclaimRetired(ctx)

	e.mu.RLock()
	pending := make([]string, 0, len(e.retiring))

	for _, p := range e.retiring {
		pending = append(pending, p.prefix+"/")
	}

	e.mu.RUnlock()

	keys, err := e.cfg.Backend.List(ctx, e.cfg.Prefix+"/")
	if err != nil {
		return errors.Wrap(err, "list parts")
	}

	for _, k := range keys {
		if slices.ContainsFunc(pending, func(p string) bool { return strings.HasPrefix(k, p) }) {
			continue // a fetch still holds this part; reclaimRetired deletes it once the reader drains
		}

		if err := e.cfg.Backend.Delete(ctx, k); err != nil && !errors.Is(err, backend.ErrNotExist) {
			return errors.Wrapf(err, "delete %q", k)
		}
	}

	return nil
}

// Replay rebuilds the head (and side store) from the WAL segments in dir (durable restart). It skips
// segments at or below the flush watermark recovered by [Engine.LoadParts] (call LoadParts first), so
// records already in a flushed part are not re-applied — exactly-once recovery.
// A damaged segment does not fail it: the unreadable regions are skipped, counted and logged.
func (e *Engine) Replay(ctx context.Context, dir string) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	return wal.ReplayDirFrom(dir, e.flushedEpoch, e.salvageHandlers(ctx, dir))
}

// PartCount returns the number of flushed parts (introspection).
func (e *Engine) PartCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return len(e.parts)
}

// StreamCount returns the number of distinct streams in the head.
func (e *Engine) StreamCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.head.series.Len()
}

// HeadRecordCount returns the number of records buffered in the head across all streams.
func (e *Engine) HeadRecordCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	n := 0
	for _, buf := range e.head.records {
		n += buf.len()
	}

	return n
}

// settleSideLocked drops the accumulated entries no head record references before a flush snapshots
// the accumulator: every entry when the head is empty, and whatever a retain walk does not reach when
// a rejected or replayed delta may have left strays. Caller holds e.mu.
func (e *Engine) settleSideLocked() error {
	if e.cfg.SideStore == nil {
		return nil
	}

	if !e.head.hasRows() {
		if e.sideAbsorbed {
			e.cfg.SideStore.Reset()
			e.sideAbsorbed = false
			e.sideStray = false
		}

		return nil
	}

	if e.sideStray {
		return e.retainSideLocked()
	}

	return nil
}

// absorbSideLocked is the only way a delta enters the side store. Caller holds e.mu.
func (e *Engine) absorbSideLocked(delta []byte) error {
	e.sideAbsorbed = true

	return e.cfg.SideStore.Absorb(delta)
}

// logWAL durably logs a batch's accepted records and — when present — its side-store delta, so a WAL
// replay reconstructs the head and the symbols those records reference. The stream's identity is
// logged separately, at registration time (see [Engine.AppendBatch]).
func (e *Engine) logWAL(b *Batch, records []byte) error {
	if len(b.Side) > 0 {
		if err := e.cfg.WAL.WriteSide(b.Side); err != nil {
			return err
		}
	}

	return e.cfg.WAL.WriteRecords(b.Stream, records)
}

// replayHandlers builds the WAL handlers that rebuild the head and side store from a record log
// verbatim (no OOO re-check). Shared by [Engine.Replay] (durable restart) and
// [Engine.ApplyReplicated] (cluster secondary). The caller holds the lock.
func (e *Engine) replayHandlers() wal.Handlers {
	return wal.Handlers{
		OnSeries: func(_ signal.SeriesID, s signal.Series) error {
			e.head.registerStream(s)

			return nil
		},
		OnRecords: func(id signal.SeriesID, blob []byte) error {
			recs, err := decodeRecs(blob, e.cfg.Schema.numInts(), e.cfg.Schema.numBytes())
			if err != nil {
				return err
			}

			e.head.replayRecords(id, recs)

			return nil
		},
		OnSide: func(payload []byte) error {
			if e.cfg.SideStore == nil {
				return nil
			}

			e.sideStray = true

			return e.absorbSideLocked(payload)
		},
	}
}

// streamInRangeLocked reports whether stream id has any record in [start, end] (head ∪ in-flight
// flush buffers ∪ parts). A zero start AND end disables the filter. Caller holds the lock.
func (e *Engine) streamInRangeLocked(id signal.SeriesID, start, end int64) bool {
	matched, _ := e.streamInRangeLookupsLocked(id, start, end)
	return matched
}

func (e *Engine) streamInRangeLookupsLocked(id signal.SeriesID, start, end int64) (matched bool, lookups int) {
	if start == 0 && end == 0 {
		return true, 0
	}

	if bufInRange(e.head.records[id], start, end) || bufInRange(e.flushing[id], start, end) {
		return true, 0
	}

	for _, p := range e.readablePartsLocked() {
		if !partInWindow(p, start, end) {
			continue
		}
		lookups++
		if rng, ok := p.lookup(id); ok && rng.start < rng.end {
			return true, lookups
		}
	}

	return false, lookups
}

// fetchPlan is the lock-free-readable plan a fetch builds under the engine read lock: per-stream
// accumulators already seeded from the head, the acquired (ref-held) live parts still to read, and the
// captured stream identities. Its [fetchPlan.readParts] does the backend I/O off the lock.
type fetchPlan struct {
	memory *fetchMemory
	// releaseBudget returns the plan's memory reservation. Always non-nil after planFetch, including
	// on an unbudgeted read, so no caller needs a nil check on an error path.
	releaseBudget func()

	e            *Engine
	sel          colSel
	ids          []signal.SeriesID
	accs         map[signal.SeriesID]*recordCols
	identities   series.View
	identityRefs []int
	seedCells    []int64
	liveParts    []*part
	start, end   int64

	// Per-prune-reason counts from the [planFetch] part scan (EXPLAIN ANALYZE / pprof
	// instrumentation): how many of e.parts were dropped by the time window, dropped by the
	// AllConditions equality/full-text bloom, or kept as live (len(liveParts)). Together with
	// liveParts' row counts these answer "how much did pruning actually cut, and how big are the
	// parts that survived" — e.g. whether a part is too small for a whole-column SIMD scan to
	// matter relative to per-part fixed costs (decompression, bloom decode, stream setup).
	partsTotal, partsPrunedTime, partsPrunedBloom, partsPrunedRange int
	partsReadAhead                                                  int
	partsFilteredRanged                                             int
	rangedFilterRows                                                int64
	granuleBloomRowsSkipped                                         int64

	// rowsTotal/rowsLive sum every scanned part's [block.PartReader.RowCount] (cheap: cached from
	// the manifest at part-open, no extra backend I/O) — rowsTotal over every part considered,
	// rowsLive over just the ones that survived pruning. The ratio and rowsLive/len(liveParts)
	// (mean live-part size) are what actually answer "are parts too small for a whole-column scan
	// to pay off" — a few-hundred-row part amortizes a SIMD kernel's dispatch/setup poorly; a
	// several-thousand-row one does not.
	rowsTotal, rowsLive int64

	// Filtered path (AllConditions with conditions): conds are applied during the part scan so only
	// matching rows materialize; condSel is the columns those conditions read (see fetchlazy.go).
	conds      []fetch.Condition
	bloomHints []fetch.BloomHint
	condSel    colSel

	// headRows is each stream's head/flushing-seeded prefix length, captured before the part scan
	// appends to the accumulator. The post-scan filter applies the conditions to that prefix only —
	// the part rows below it were matched during the scan and pass by construction.
	headRows map[signal.SeriesID]int

	// Filtered-scan scratch, reused across parts (valid only within one part's scan): hits/hitRuns
	// carry phase 1's matching row indices to phase 2's gather, evalScratch the per-part compiled
	// conditions, and memoScratch each condition's per-dictionary-entry memo (see fetcheval.go).
	hits        []int
	hitRuns     []hitRun
	evalScratch []condEval
	memoScratch [][]uint8

	// sortedIDs is ids in ascending id order, sorted once per query: every per-part stream resolution
	// is a merge-join against the part's own sorted stream list (see [part.heldStreams]).
	sortedIDs []signal.SeriesID

	// matched is shared by granule pruning and row gathering, reused across parts.
	matched []streamRange
	// windowed holds the timestamp-clipped ranges for the current unfiltered part.
	windowed []streamRange

	// Top-N scan (see limitscan.go): limit/reverse mirror the request, and partsSkippedLimit counts
	// the live parts the watermark let the scan stop before reading.
	limit             int
	reverse           bool
	partsSkippedLimit int
	// The heap spans the head snapshot and the immutable timestamp-only pass.
	wm           *tsHeap
	watermarkMem int64
}

// planFetch builds the fetch plan: it selects and acquires the live parts that may hold a requested
// stream in-window (time + bloom + stream prune), seeds each stream's accumulator from the head
// buffer, and captures stream identities — all under the lock, so the subsequent part reads run
// lock-free. Caller holds e.mu (read lock). The acquired parts must be released with releaseParts.
// getRecordCols returns a fetch accumulator pre-sized to n rows for the given selection, reusing a
// pooled buffer when one is available (recycled by a prior released batch). Used only on the opt-in
// Recycle path; otherwise [newRecordCols] allocates fresh.
func (e *Engine) getRecordCols(n int, sel colSel) *recordCols {
	if v := e.recPool.Get(); v != nil {
		c, _ := v.(*recordCols)
		c.prepare(e.cfg.Schema, n, sel)

		return c
	}

	return newRecordCols(e.cfg.Schema, n, sel)
}

func (e *Engine) planFetch(ctx context.Context, ids []signal.SeriesID, r fetch.Request) (*fetchPlan, error) {
	memory := newFetchMemory(ctx, e.cfg.ReadAdmission)
	p := &fetchPlan{memory: memory, releaseBudget: memory.done}
	if err := memory.reserve(fetchPlanBytes(len(ids), len(e.parts)+len(e.foreignParts), len(r.Conditions))); err != nil {
		return p, err
	}
	*p = fetchPlan{
		memory: memory, releaseBudget: memory.done,

		e:            e,
		sel:          selectColumns(e.cfg.Schema, r),
		ids:          ids,
		accs:         make(map[signal.SeriesID]*recordCols),
		identities:   e.head.series.View(),
		identityRefs: make([]int, len(ids)),
		start:        r.Start,
		end:          r.End,
	}

	for i, id := range ids {
		ref, ok := e.head.series.Ref(id)
		p.identityRefs[i] = -1
		if ok {
			p.identityRefs[i] = int(ref)
		}
	}

	if r.AllConditions && len(r.Conditions) > 0 {
		// Normalized once per fetch, before the bloom prune below and the per-part scan both read
		// the sets: an embedder that hands over an unsorted set then pays a sort, not wrong rows.
		r.Conditions = fetch.NormalizeConditions(r.Conditions)
		p.conds = r.Conditions
		p.memoScratch = make([][]uint8, len(r.Conditions))
	}

	p.condSel = conditionSel(e.cfg.Schema, p.conds)
	p.bloomHints = r.BloomHints

	// The top-N scan needs to know a part's contribution the moment it is read, which conditions
	// defer to the filter pass — so it applies only to unfiltered requests (see limitscan.go).
	if len(p.conds) == 0 && len(r.BloomHints) == 0 {
		p.limit, p.reverse = r.Limit, r.Reverse
	}
	if p.limit > 0 || p.memory != nil {
		p.seedCells = make([]int64, len(p.sel.bytes))
	}

	// Sorting once lets each part's planning join establish liveness.
	p.sortedIDs = slices.Clone(ids)
	slices.SortFunc(p.sortedIDs, signal.SeriesID.Compare)
	partRows := p.selectParts(e.readablePartsLocked(), r)

	if p.limit > 0 {
		err := p.seedLimitedHead()
		return p, err
	}

	if p.memory != nil {
		err := p.seedBudgetedHead()
		return p, err
	}

	if len(p.conds) > 0 {
		p.headRows = make(map[signal.SeriesID]int, len(ids))
	}

	for k, id := range p.sortedIDs {
		n := e.head.recordCount(id)
		if partRows != nil {
			n += partRows[k]
		}
		if buf := e.flushing[id]; buf != nil {
			n += buf.len()
		}

		var acc *recordCols
		if r.Recycle {
			acc = e.getRecordCols(n, p.sel) // reuse a pooled accumulator; released back on Batch.Release
		} else {
			acc = newRecordCols(e.cfg.Schema, n, p.sel)
		}

		// Seed from the live head under the lock, and from records mid-flush (not yet a part). The
		// plan is returned even on error so the caller's deferred release still runs.
		if err := e.head.appendWindow(id, acc, r.Start, r.End); err != nil {
			return p, err
		}

		if buf := e.flushing[id]; buf != nil {
			if err := appendColsWindow(buf, acc, r.Start, r.End); err != nil {
				return p, err
			}
		}

		p.accs[id] = acc
		if p.headRows != nil {
			p.headRows[id] = acc.len() // everything seeded so far; the part scan appends past it
		}
	}

	return p, nil
}

// selectParts holds the live parts while the engine state is locked. Unfiltered accumulators
// grow from the actual ranges read, which can be much smaller than their streams' part rows.
func (p *fetchPlan) selectParts(readable []*part, r fetch.Request) []int {
	p.partsTotal = len(readable)
	var requiredLabels [][]byte
	if r.Signal == signal.Log {
		requiredLabels = logLabelTokens(r.RequiredLogLabels)
	}
	var partRows []int
	if p.memory == nil && len(p.conds) != 0 {
		partRows = make([]int, len(p.sortedIDs))
	}

	for _, part := range readable {
		rows := int64(part.reader.RowCount()) // cached from the manifest at part-open; no extra I/O
		p.rowsTotal += rows

		switch {
		case part.maxTime < r.Start || part.minTime > r.End: // time-prune
			p.partsPrunedTime++
		case r.AllConditions && !part.rangesMayMatch(r.Conditions):
			p.partsPrunedRange++
		case !part.bloomHintsMayMatch(r.BloomHints) || (r.AllConditions && !part.mayContain(r.Conditions)),
			!p.logLabelsMayMatch(part, requiredLabels):
			p.partsPrunedBloom++
		case p.sizeStreams(part, partRows):
			part.acquire()
			p.liveParts = append(p.liveParts, part)
			p.rowsLive += rows
		}
	}

	return partRows
}

// sizeStreams merge-joins the plan's sorted ids against part's stream list, adding each held
// stream's row count to rows (indexed by position in [fetchPlan.sortedIDs]), and reports whether the
// part holds any requested stream. A nil rows slice requests only liveness, stopping at the first
// match. A part that holds none leaves rows untouched.
func (p *fetchPlan) sizeStreams(part *part, rows []int) bool {
	rs := part.ranges
	if len(rs) == 0 || len(p.sortedIDs) == 0 {
		return false
	}

	if disjointIDs(p.sortedIDs, rs) {
		return false
	}

	held, j := false, 0

	for k, id := range p.sortedIDs {
		for j < len(rs) && rs[j].id.Compare(id) < 0 {
			j++
		}

		if j == len(rs) {
			break
		}

		if rs[j].id == id {
			if rows == nil {
				return true
			}
			rows[k] += rs[j].end - rs[j].start
			held = true
		}
	}

	return held
}

// readParts decodes each acquired part (only the referenced columns — lazy decode) and appends its
// in-window rows to the per-stream accumulators. Runs lock-free: the parts are immutable and ref-held.
func (p *fetchPlan) readParts(ctx context.Context) error {
	if p.limit > 0 {
		return p.readLimitedParts(ctx)
	}
	if p.memory != nil {
		return p.readBudgetedParts(ctx)
	}
	if len(p.conds) > 0 {
		return p.readPartsLazy(ctx) // filtered path: materialize only matching rows (fetchlazy.go)
	}

	for _, part := range p.liveParts {
		p.matched = part.heldStreams(p.matched[:0], p.sortedIDs)
		if err := p.readUnfilteredPart(ctx, part, p.memory.reserve); err != nil {
			return err
		}
	}

	return nil
}

// releaseParts releases the fetch's hold on its acquired parts, letting a retired part be reclaimed.
func (p *fetchPlan) releaseParts() {
	for _, part := range p.liveParts {
		part.release()
	}
}

// flush drains the head to a new immutable part, returning the number of records flushed (0 ⇒ empty
// head). It is phased so the part's column/bloom/footer write and read-back happen off the engine lock
// — appends and fetches proceed concurrently — while the head drain, the side-store snapshot, and the
// metadata publish run under it. Only the background maintenance task (or Close) calls flush, so the
// parts mutation has a single writer.
func (e *Engine) flush(ctx context.Context) (rows int, written int64, err error) {
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", e.cfg.Signal))
	phaseDone := obs.ShutdownPhase(ctx, log, "flush_admission")
	unlock, err := e.admitFlushWork(ctx)
	phaseDone(err)
	if unlock == nil {
		return 0, 0, err
	}
	defer unlock()
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_snapshot")
	defer func() { phaseDone(err) }()

	// Plan (under lock): detach the head's record buffers (keeping them readable via e.flushing so a
	// concurrent fetch never loses them), snapshot the side-store delta atomically with the detach (so
	// a concurrent append's symbols aren't lost by the Reset). Part ids are minted per part below, as
	// the parts are written.
	e.mu.Lock()

	if err := e.settleSideLocked(); err != nil {
		e.mu.Unlock()

		return 0, 0, err
	}

	if err := e.establishTenureLocked(ctx); err != nil {
		e.mu.Unlock()

		return 0, 0, err
	}

	detached, detachedBytes := e.head.detach()
	if detached == nil {
		e.mu.Unlock()
		e.reclaimRetired(ctx) // nothing to flush, but still sweep pending deletions

		return 0, 0, nil
	}

	// Checked after the detach so an empty head flushes as a no-op even while fenced, and before any
	// I/O so a writer without its tenure writes no part it could not commit.
	err = e.fenceLocked()
	if err == nil {
		err = e.tenureLocked(e.term())
	}

	if err != nil {
		e.head.reattach(detached, detachedBytes)
		e.mu.Unlock()

		return 0, 0, err
	}

	e.flushing = detached

	// Seal the WAL at the detach point, atomically with it: the part about to be written holds
	// exactly the records logged so far, so the checkpoint that publishes it must discard only those
	// segments. An append landing during the off-lock part write logs into a later segment at the
	// next generation, which this flush neither deletes nor makes replay skip.
	checkpointSeq := -1
	epoch := e.flushedEpoch + 1
	if e.cfg.WAL != nil {
		// An aborted flush may have reattached records logged in a newer generation.
		epoch = max(epoch, e.cfg.WAL.Epoch())
		var seq int
		serr := e.mu.WithReaders(func() (err error) {
			seq, err = e.cfg.WAL.Seal(epoch + 1)
			return err
		})
		if serr != nil {
			e.mu.Unlock()

			return 0, 0, e.abortFlush(ctx, detached, detachedBytes, nil, errors.Wrap(serr, "seal wal"))
		}

		checkpointSeq = seq
	}

	var side map[string][]byte
	if e.cfg.SideStore != nil {
		side = e.cfg.SideStore.Encode()
		e.cfg.SideStore.Reset()
		e.sideAbsorbed = false
		e.sideStray = false
		e.flushingSide = side
	}

	e.mu.Unlock()

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_memory_admission")
	release, err := e.reserveFlush(ctx, detached, detachedBytes, side)
	if err != nil {
		return 0, 0, e.abortFlush(ctx, detached, detachedBytes, side, err)
	}
	defer release()
	idents := e.identitiesOf(detached)

	// Build off-lock: write the detached buffers as part columns with their sidecars.
	// Concurrent fetches still read the detached buffers until the parts are published.
	defer e.releaseFlushScratch()
	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_build_columns",
		zap.Int("detached_series", len(detached)), zap.Int64("detached_bytes", detachedBytes))
	f := buildFlushColumns(e.cfg.Schema, detached, e.flushBuf)
	e.flushBuf = f // reused by the next flush; only this single flusher touches it
	rows = f.len()

	// Split the flushed rows into parts of at most MaxPartBytes (a single part when unlimited), so a
	// long flush interval or a large head cannot produce one oversized part — which would distort the
	// size-tiered selection (sealing on arrival, or pairing into a ~2× cap merge input) and unbound
	// the merge working set that tiering exists to keep at O(part size).
	ranges := byteRanges(f, e.cfg.MaxPartBytes)

	newParts := make([]*part, 0, len(ranges))
	published := false
	defer func() {
		if !published {
			for _, p := range newParts {
				p.closeReaders()
			}
		}
	}()

	var storedSide map[string][]byte

	if side != nil {
		var err error
		if storedSide, err = e.cfg.SideStore.Stored(side); err != nil {
			return 0, 0, e.abortFlush(ctx, detached, detachedBytes, side, err)
		}
	}

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_write_parts",
		zap.Int("detached_series", len(detached)), zap.Int64("detached_bytes", detachedBytes))
	for _, rg := range ranges {
		sub := f
		if len(ranges) > 1 {
			sub = f.slice(rg[0], rg[1])
		}

		p, err := e.writeFlushedPart(ctx, e.newPartPrefix(), sub, idents, storedSide)
		if err != nil {
			return 0, 0, e.abortFlush(ctx, detached, detachedBytes, side, err)
		}
		newParts = append(newParts, p)
	}

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_publish_checkpoint")
	// Commit the candidate while the frozen head stays readable, then install both sides of the swap.
	// A WAL checkpoint follows only a confirmed catalog commit.
	e.mu.Lock()

	// A load that failed while the part was being written fenced the engine: the rows go back to
	// the head rather than into a part set the next reload would not keep.
	if err := e.fenceLocked(); err != nil {
		e.mu.Unlock()

		return 0, 0, e.abortFlush(ctx, detached, detachedBytes, side, err)
	}

	err = e.publishFlushLocked(ctx, newParts, epoch, checkpointSeq)
	published = true
	e.mu.Unlock()

	written = partsBytes(newParts)

	if err != nil {
		return rows, written, err
	}

	phaseDone(nil)
	phaseDone = obs.ShutdownPhase(ctx, log, "flush_reclaim")
	e.reclaimRetired(ctx)

	return rows, written, nil
}

// abortFlush undoes the plan phase of a flush that failed before publishing a part: the detached
// buffers are folded back into the head and the side-store snapshot restored into the live
// accumulator, so the records are retried by the next flush instead of being stranded in e.flushing
// (which the next flush overwrites). It returns cause, so callers can `return e.abortFlush(…, err)`.
func (e *Engine) abortFlush(
	ctx context.Context,
	detached map[signal.SeriesID]*recordCols,
	bytes int64,
	side map[string][]byte,
	cause error,
) error {
	if ctx.Err() != nil {
		ctx = obs.WithShutdown(ctx)
	}
	log := e.cfg.Obs.Logger(ctx).With(zap.String("prefix", e.cfg.Prefix), zap.String("signal", e.cfg.Signal))
	done := obs.ShutdownPhase(ctx, log, "flush_rollback")
	var rollbackErr error
	defer func() { done(rollbackErr) }()
	e.space.Observe(cause)

	e.mu.Lock()
	defer e.mu.Unlock()

	e.head.reattach(detached, bytes)
	e.flushing = nil
	e.flushingSide = nil

	if side != nil && e.cfg.SideStore != nil {
		e.sideAbsorbed = true

		if err := e.cfg.SideStore.Restore(side); err != nil {
			rollbackErr = err
			// The rows are back in the head but their side data is not: report it rather than let the
			// next flush write a part whose sidecars are missing entries the records reference.
			zctx.From(ctx).Error("restore side store after failed flush",
				zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix), zap.Error(err))

			return errors.Wrapf(err, "restore side store after failed flush (%v)", cause)
		}
	}

	return cause
}

// checkpointLocked retires only the prefix sealed by a durably committed flush. Caller holds e.mu.
func (e *Engine) checkpointLocked(checkpointSeq int) error {
	if e.cfg.WAL != nil && checkpointSeq >= 0 {
		return e.mu.WithReaders(func() error { return e.cfg.WAL.CheckpointThrough(checkpointSeq) })
	}
	return nil
}

// getI64 returns a recycled int64 buffer (length 0), or nil when the pool is empty (the caller then
// decodes into a fresh slice). Used for part-decode int columns on the fetch path.
func (e *Engine) getI64() []int64 {
	if v := e.i64Pool.Get(); v != nil {
		return (*v.(*[]int64))[:0]
	}

	return nil
}

func (e *Engine) putI64(s []int64) {
	if cap(s) > 0 {
		e.i64Pool.Put(&s)
	}
}

// term is this writer's ownership term, or 0 with no cluster to ask.
func (e *Engine) term() uint64 {
	if e.cfg.Term == nil {
		return 0
	}

	return e.cfg.Term()
}
