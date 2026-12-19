package engine

import (
	"cmp"
	"slices"
	"sync/atomic"
	"time"

	"github.com/oteldb/storage/index/postings"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/index/symbols"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// Reserved label keys: scope identity fields are indexed as labels so a query can match
// them (the metric name/unit/etc. are already folded into the series attributes by
// signal/metric).
var (
	labelScopeName    = []byte(signal.LabelScopeName)
	labelScopeVersion = []byte(signal.LabelScopeVersion)
)

// head is the in-memory, mutable write buffer: the index (symbols + series + postings)
// plus per-series sample buffers in arrival order (sorted on read). It is not safe for
// concurrent use; the [Engine] holds the lock.
type head struct {
	frozen                       *head
	retiring                     atomic.Pointer[retiredWatermarks]
	buildRetained                int64
	snapshotBytes                int64
	registryAtRotation           int64
	disk                         *diskHeadState
	sym                          *symbols.Table
	series                       *series.Index
	post                         *postings.Dense
	nonStringLabels              map[uint32]struct{}
	valueScratch                 []byte
	encodedRefs                  []uint32
	descriptorProofs             descriptorProofs
	replicaBindings              replicaBindingProofs
	replicaSlabs                 replicaBatchSlabs
	primaryCovered               primaryReplicaCoverage
	maxEncodedDescriptor         int
	samples                      map[signal.SeriesID]*sampleBuf
	sampleRefs                   []uint32 // Non-nil tracks the ordinals belonging to this sample generation.
	newest                       int64    // newest timestamp across every series (reported as Inspect.MaxTime)
	bufferedMin, detachedMin     int64
	bufferedKnown, detachedKnown bool

	stateRefs            []uint32
	slots                headSlots
	buffers              headBuffers
	memory, frozenMemory sampleArena
	replicaTrimmedBytes  int64
	replicaRetired       replicaRetiredIdentities
	replicaTrim          replicaTrimStamp

	bytes         int64 // active buffered sample bytes (SampleBytes each)
	detachedBytes int64 // resident samples held by the single in-flight flush
	// since is when the head took its first bytes after the last flush (zero while empty). It is
	// the only wall-clock the head keeps: sample timestamps are data time, which backfill makes
	// unusable as a measure of how long data has been sitting unflushed.
	since time.Time
}

// grow accounts n newly buffered bytes, stamping the head's start when it takes its first bytes
// since the last flush.
func (h *head) grow(n int64) {
	h.replicaTrim.dirty = true
	if h.bytes == 0 {
		h.since = time.Now()
	}

	h.bytes += n
}

// age is how long the head has been accumulating since its last flush. 0 is reserved for an empty
// head, so a live one floors at a tick: a coarse clock (Windows moves in ~15ms steps) otherwise
// reports a head that has just taken its first bytes as having none.
func (h *head) age() time.Duration {
	if h.bytes == 0 || h.since.IsZero() {
		return 0
	}

	return max(time.Since(h.since), time.Nanosecond)
}

type sampleBuf struct {
	ts     []int64
	values []float64
	sf     *[]float64 // Allocated only for series with non-unit sampling weights.
}

// appendSample appends one (ts, value, sf). The sf slice stays nil — and the common path
// allocation-free — until the first non-unit weight arrives, at which point prior weights are
// backfilled to 1.
func (b *sampleBuf) appendSample(ts int64, value, sf float64) {
	b.ts = append(b.ts, ts)
	b.values = append(b.values, value)

	switch {
	case b.sf != nil:
		*b.sf = append(*b.sf, sf)
	case sf != 1:
		weights := make([]float64, len(b.ts))
		for i := range weights[:len(weights)-1] {
			weights[i] = 1
		}
		weights[len(weights)-1] = sf
		b.sf = &weights
	}
}

func (b *sampleBuf) weights() []float64 {
	if b.sf == nil {
		return nil
	}
	return *b.sf
}

// setWeights takes ownership of the slice header.
func (b *sampleBuf) setWeights(weights []float64) {
	switch {
	case weights == nil:
		b.sf = nil
	case b.sf == nil:
		b.sf = new(weights)
	default:
		*b.sf = weights
	}
}

func (b *sampleBuf) clone() sampleBuf {
	out := sampleBuf{ts: slices.Clone(b.ts), values: slices.Clone(b.values)}
	out.setWeights(slices.Clone(b.weights()))
	return out
}

func newHead() *head {
	return newHeadWithContexts(nil)
}

func newHeadWithContexts(contexts *series.Contexts, templates ...*series.AttributeTemplates) *head {
	var pool *series.AttributeTemplates
	if len(templates) > 0 {
		pool = templates[0]
	}
	return &head{
		sym:     symbols.New(),
		series:  series.NewWithAttributeTemplates(contexts, pool),
		post:    postings.NewDense(),
		samples: make(map[signal.SeriesID]*sampleBuf),
	}
}

// identityBytes includes resident identity metadata and separately bounded historical caches.
func (h *head) identityBytes() int64 {
	n := h.residentIdentityBytes()
	if h.disk != nil {
		n += h.disk.bloom.sizeBytes() + h.disk.cache.sizeBytes()
	}
	return n
}

func (h *head) residentIdentityBytes() int64 {
	n := h.ownedIdentityBytes()
	if retired := h.retiring.Load(); retired != nil {
		n += retired.bytes
		if retired.cache != h.disk.cache {
			n += retired.cache.sizeBytes()
		}
	}
	if h.frozen != nil {
		// Pressure generations retain the ordinal pages until their sample parts publish.
		n += h.frozen.residentIdentityBytes() + h.frozen.buffers.sizeBytes()
	}
	return n
}

func (h *head) ownedIdentityBytes() int64 {
	n := h.buildRetained + h.snapshotBytes + h.sym.SizeBytes() + h.series.SizeBytes() + h.post.SizeBytes() +
		memsize.Slice(h.stateRefs) + memsize.Slice(h.encodedRefs) + memsize.Slice(h.descriptorProofs.bits) +
		memsize.Slice(h.replicaBindings.bits) + memsize.Slice(h.replicaRetired.bits) +
		h.slots.sizeBytes() + memsize.Slice(h.valueScratch)
	if h.nonStringLabels != nil {
		n += memsize.Map(h.nonStringLabels)
	}
	return n + h.sampleRegistrationBytes() + h.replicaSlabs.bytes + h.primaryCovered.sizeBytes()
}

// rebuildIdentity returns fresh symbol, series and postings structures holding only the identities
// of snap that are in live — the identity prune (see prune.go). It is a rebuild rather than a
// deletion because symbol ids are dense and referenced by the postings lists, so removing one
// symbol would renumber every id above it.
//
// It reads nothing but its arguments, so it runs **off the engine lock**: snap is the series index's
// append-only entry log, which registration only extends. The caller installs the result and
// replays whatever was registered meanwhile ([head.adopt]).
//
// An id in live whose identity snap does not hold is simply absent: it is already unresolvable
// (only a lost or truncated identity object can produce one), and inventing an entry for it would
// be worse than leaving the postings without it.
func rebuildIdentity(snap series.View, live map[signal.SeriesID]struct{}, slots []uint32) *head {
	return rebuildIdentityWithPools(snap, live, slots, nil, nil)
}

func rebuildIdentityWithPools(
	snap series.View, live map[signal.SeriesID]struct{}, slots []uint32,
	contexts *series.Contexts, templates *series.AttributeTemplates,
) *head {
	out := newHeadWithContexts(contexts, templates)

	var attrs signal.Attributes
	for i := range snap.Len() {
		if _, ok := live[snap.ID(i)]; !ok {
			continue
		}

		ident := snap.At(i, attrs)
		attrs = ident.Attributes
		out.registerIndex(series.Entry{ID: snap.ID(i), Series: ident})
		out.stateRefs = append(out.stateRefs, slots[i])
	}

	// Sort now, while the index is still private: a reader would otherwise trigger the lazy in-place
	// sort under the engine's read lock.
	out.post.EnsureSorted()

	return out
}

// swapIdentity installs the rebuilt identity structures, and is where the prune becomes atomic
// against ingest. Two sets of identities must survive a rebuild that decided without them:
//
//   - tail — registered after the snapshot was taken, so they are past its end in the same
//     append-only log and are live by construction.
//   - revived — snapshot entries the prune found dead that hold buffered samples again. A series
//     whose identity the *old* index still had is not re-registered when a sample arrives, so it
//     leaves no tail entry; dropping it would strand samples the next flush would then write into a
//     part with no identity naming them.
//
// Every other dead series loses its out-of-order watermark here: it means nothing without an
// identity, while a live series must keep its own or a late sample slips back in. The sample
// buffers, the byte measure and the head-global watermark are untouched — they describe live data.
//
// Caller holds the engine lock.
func (h *head) swapIdentity(rebuilt *head, snap, tail series.View, dead []int32) {
	var attrs signal.Attributes
	for i := snap.Len(); i < tail.Len(); i++ {
		ident := tail.At(i, attrs)
		attrs = ident.Attributes
		rebuilt.registerIndex(series.Entry{ID: tail.ID(i), Series: ident})
		rebuilt.stateRefs = append(rebuilt.stateRefs, h.stateRefs[i])
	}

	for _, pos := range dead {
		id := snap.ID(int(pos))
		if _, revived := h.samples[id]; revived {
			ident := snap.At(int(pos), attrs)
			attrs = ident.Attributes
			rebuilt.registerIndex(series.Entry{ID: id, Series: ident})
			rebuilt.stateRefs = append(rebuilt.stateRefs, h.stateRefs[int(pos)])

			continue
		}

		h.slots.release(h.stateRefs[int(pos)])
	}

	h.sym, h.series, h.post = rebuilt.sym, rebuilt.series, rebuilt.post
	h.nonStringLabels = rebuilt.nonStringLabels
	h.valueScratch = rebuilt.valueScratch
	h.encodedRefs, h.maxEncodedDescriptor = nil, 0
	h.descriptorProofs = descriptorProofs{}
	h.replicaBindings = replicaBindingProofs{}
	h.stateRefs = rebuilt.stateRefs
}

// register records and indexes an identity known not to be present.
func (h *head) register(entry series.Entry) {
	id := entry.ID
	historical := h.seriesState(id)
	h.registerIndex(entry)
	for len(h.stateRefs) < h.series.Len() {
		h.stateRefs = append(h.stateRefs, h.slots.alloc())
	}
	if h.disk != nil {
		if !historical.historical && h.disk.complete {
			h.disk.count++
			h.disk.note(id)
		}
		if historical.seen {
			ref, _ := h.series.Ref(id)
			h.slots.set(h.stateRefs[ref], historical.newest)
		}
	}
}

// Returning identities already count toward historical cardinality.
func (h *head) registerEncoded(id signal.SeriesID, raw []byte) uint32 {
	ref, inserted := h.series.InternEncoded(id, raw)
	if !inserted {
		return ref
	}
	h.encodedRefs = append(h.encodedRefs, ref)
	h.maxEncodedDescriptor = max(h.maxEncodedDescriptor, len(raw))
	h.stateRefs = append(h.stateRefs, h.slots.alloc())
	return ref
}

func (h *head) registerIndex(entry series.Entry) {
	h.series.AddEntry(entry)
	h.indexLabels(entry.ID, entry.Series)
}

// noteTS advances series id's own watermark and the head-global one after a sample is admitted.
func (h *head) noteTS(id signal.SeriesID, ts int64) {
	ref, ok := h.series.Ref(id)
	if !ok {
		panic("engine: timestamp for unregistered series")
	}
	h.noteTSRef(ref, ts)
}

func (h *head) noteBufferedTS(ts int64) {
	if !h.bufferedKnown || ts < h.bufferedMin {
		h.bufferedMin, h.bufferedKnown = ts, true
	}
}

// append adds one sample for series s, registering and indexing it on first sight. A
// sample more than oooWindow behind that series' own newest admitted sample is rejected. It returns
// the series id, whether the sample was accepted, and whether the caller must log a series record
// to the WAL (see [head.needsSeriesRecord]).
func (h *head) append(s signal.Series, ts int64, value float64, oooWindow int64) (id signal.SeriesID, accepted, logSeries bool) {
	id = s.Hash()
	state := h.seriesState(id)
	if oooWindow > 0 && state.seen && ts < state.newest-oooWindow {
		return id, false, false
	}
	logSeries = !state.hasBuffer()
	ref := state.ref
	if !state.known {
		h.register(series.Entry{ID: id, Series: s})
		ref, _ = h.series.Ref(id)
	}
	buf := h.bufForRef(id, ref)
	h.memory.initColumns(buf, len(buf.ts)+1)
	buf.appendSample(ts, value, 1)
	h.grow(SampleBytes)
	h.noteTSRef(ref, ts)

	return id, true, logSeries
}

// needsSeriesRecord explains when an append tells its caller to write a WAL series record: not on a
// new *identity*, but whenever a series starts a new sample buffer.
//
// The WAL has to be self-contained, because a flush checkpoints it — every segment written before
// the flush is discarded. A series record logged when the identity was first seen is therefore gone
// after the next flush, while the identity itself survives in the resident index, so a later sample
// for that series would log samples referencing a series the log no longer describes. It went
// unnoticed while a whole-set identity object was rewritten at the engine prefix on every flush:
// replay resolved such a reference through that object. With identity scoped to the parts, an
// identity whose parts retention has dropped exists nowhere durable but the log — so the log must
// carry it.
//
// A buffer is created once per series per flush window (a flush detaches them all), so this costs
// one series record per actively-appending series per flush, and nothing on the repeat-sample path.

// appendByID adds one sample for the series whose content id is already computed. The full
// identity is materialized lazily — materialize() is called only on first sight, when the
// series must be registered and indexed — so the hot path for a repeat series never builds
// or hashes a [signal.Series]. It enforces limits (OOO window, in-flight bytes, cardinality,
// and the optional soft-budget overflow routing) and returns the per-sample outcome, the
// *effective* id the sample landed under (the original id, or the overflow series' id), whether
// the caller must log a series record ([head.needsSeriesRecord]), and the identity to log.
func (h *head) appendByID(
	id signal.SeriesID, ts int64, value, sf float64, oooWindow int64, limits AppendLimits, materialize func() signal.Series,
) (out admitOutcome, effID signal.SeriesID, logSeries bool, s signal.Series) {
	if limits.EnforceMinTimestamp && ts < limits.MinTimestamp {
		return rejectRetention, id, false, signal.Series{}
	}
	state := h.seriesState(id)
	if oooWindow > 0 && state.seen && ts < state.newest-oooWindow {
		return rejectOOO, id, false, signal.Series{}
	}

	// Memory backpressure applies to every sample (known or new): once the head is at the
	// in-flight cap, shed until a flush drains it.
	zero := limits.restartZero(ts, value, state.newest, state.seen)
	if limits.MaxInFlightBytes > 0 && !limits.hasSampleRoom(h.inFlightBytes(), zero) {
		return rejectBytes, id, false, signal.Series{}
	}

	buf, ref := state.buffer, state.ref
	if buf == nil {
		if !state.known {
			var done bool
			if out, effID, logSeries, s, done = h.admitNew(id, ts, value, sf, state.historical, limits, materialize); done {
				return out, effID, logSeries, s
			}
			ref, _ = h.series.Ref(id)
		} else if !state.hasBuffer() {
			s = h.series.View().At(int(ref), nil)
		}
		logSeries = !state.hasBuffer()
		buf = h.bufForRef(id, ref)
	}

	if zero != 0 {
		h.memory.initColumns(buf, len(buf.ts)+2)
		buf.appendSample(zero, 0, 1)
		h.grow(SampleBytes)
	} else {
		h.memory.initColumns(buf, len(buf.ts)+1)
	}
	buf.appendSample(ts, value, sf)
	h.grow(SampleBytes)
	h.noteTSRef(ref, ts)

	return admitted, id, logSeries, s
}

// admitNew decides admission for a series not yet in the index. done=true means the returned outcome
// is final — a hard cardinality reject, or a soft-budget overflow that already appended the sample;
// done=false means the series was registered normally and the caller should buffer the sample under
// id (isNew and s are then set).
func (h *head) admitNew(
	id signal.SeriesID, ts int64, value, sf float64, historical bool, limits AppendLimits, materialize func() signal.Series,
) (out admitOutcome, effID signal.SeriesID, isNew bool, s signal.Series, done bool) {
	cardinality := h.cardinality()

	// Hard ceiling: reject a new series that would exceed MaxSeries. Existing series are never
	// blocked, so a query keeps returning what is already admitted.
	if !historical && limits.MaxSeries > 0 && cardinality >= limits.MaxSeries {
		return rejectCardinality, id, false, signal.Series{}, true
	}

	// Soft budget: between MaxSeriesSoft and MaxSeries a new series is routed to a caller-built
	// overflow series instead of registered, bounding cardinality while keeping the tenant's
	// aggregates approximately right. Only on the degraded path — no steady-state hot-path cost.
	if !historical && limits.Overflow != nil && limits.MaxSeriesSoft > 0 && cardinality >= limits.MaxSeriesSoft {
		o, oid, oNew, oS := h.appendOverflow(limits.Overflow(materialize()), ts, value, sf)

		return o, oid, oNew, oS, true
	}

	s = materialize()
	h.register(series.Entry{ID: id, Series: s})

	return admitted, id, true, s, false
}

// appendOverflow appends a sample to the overflow series ov (the soft-budget redirect target). The
// overflow series is exempt from the cardinality cap — there are few of them (one per metric name) —
// so it is registered on first sight regardless. Returns the overflow id so the caller logs the WAL
// under the overflow identity, matching the head.
func (h *head) appendOverflow(ov signal.Series, ts int64, value, sf float64) (admitOutcome, signal.SeriesID, bool, signal.Series) {
	oid := ov.Hash()

	state := h.seriesState(oid)
	buf, ref := state.buffer, state.ref
	logSeries := !state.hasBuffer()
	if buf == nil {
		if !state.known {
			h.register(series.Entry{ID: oid, Series: ov})
			ref, _ = h.series.Ref(oid)
		}
		buf = h.bufForRef(oid, ref)
	}

	h.memory.initColumns(buf, len(buf.ts)+1)
	buf.appendSample(ts, value, sf)
	h.grow(SampleBytes)
	// The sample lands under the overflow identity, so that is the series whose lateness bound it
	// advances — the shed series never gets one.
	h.noteTSRef(ref, ts)

	return admittedOverflow, oid, logSeries, ov
}

// trimBelowCovered drops every buffered sample at or below its own series' watermark — the newest
// timestamp that series has in a flushed part — bounding a replica's head to the still-unflushed
// window; each buffer is compacted in place. A series absent from covered keeps its whole head:
// trimming it would leave the primary as the sole holder of quorum-acked data until the next flush.
//
// The watermark is per series, never one figure across the head: a high-rate series flushed up to
// t=100 says nothing about a low-rate one, and trimming the latter at 100 deletes a late sample that
// is legal under its own out-of-order bound and durable nowhere yet — invisible until the owner's
// next flush, and lost outright if this replica is promoted first.
func (h *head) trimBelowCovered(covered map[signal.SeriesID]int64) {
	h.replicaTrim.dirty = true
	for id, buf := range h.samples {
		t, ok := covered[id]
		if !ok {
			continue
		}

		ts := buf.ts[:0]
		vs := buf.values[:0]

		for i := range buf.ts {
			if buf.ts[i] > t {
				ts = append(ts, buf.ts[i])
				vs = append(vs, buf.values[i])
			}
		}

		buf.ts, buf.values = ts, vs
	}

	h.recountBytes()
}

// recountBytes resets the in-flight byte measure from the current buffers (used after a bulk
// mutation like trimBelow that does not track per-sample deltas).
func (h *head) recountBytes() {
	h.bufferedKnown = false
	var n int64
	for _, run := range h.sampleRuns {
		buf := run.view()
		n += int64(len(buf.ts))
		for _, ts := range buf.ts {
			if !h.bufferedKnown || ts < h.bufferedMin {
				h.bufferedMin, h.bufferedKnown = ts, true
			}
		}
	}

	h.bytes = n * SampleBytes
	if h.bytes == 0 {
		h.since = time.Time{}
	}
}

// bufFor returns the (created-on-demand) sample buffer for an already-registered series.
func (h *head) bufFor(id signal.SeriesID) *sampleBuf {
	ref, ok := h.series.Ref(id)
	if !ok {
		panic("engine: buffer for unregistered series")
	}
	return h.bufForRef(id, ref)
}

// registerSeries records and indexes a series identity without samples (used by WAL
// replay, where the series record precedes its sample records).
func (h *head) registerSeries(s signal.Series) {
	id := s.Hash()
	if !h.series.Has(id) {
		h.register(series.Entry{ID: id, Series: s})
	}
}

// replaySamples appends a run of samples to an already-registered series (WAL replay; no
// OOO rejection — logged samples are authoritative).
func (h *head) replaySamples(id signal.SeriesID, ts []int64, values []float64) {
	ref, known := h.series.Ref(id)
	if !known {
		return // series record missing; ignore (defensive)
	}

	buf := h.bufForRef(id, ref)
	h.memory.initColumns(buf, len(buf.ts)+len(ts))
	buf.ts = append(buf.ts, ts...)
	buf.values = append(buf.values, values...)
	// The WAL does not yet carry scale factors, so replayed samples take weight 1; keep the sf
	// slice aligned if it was already materialized.
	if buf.sf != nil {
		for range ts {
			*buf.sf = append(*buf.sf, 1)
		}
	}

	h.grow(int64(len(ts)) * SampleBytes)

	for _, t := range ts {
		h.noteTSRef(ref, t)
	}
}

// replaySamplesSF restores samples that carried lossy-sampling scale factors (WAL recovery), so a
// crash recovers unflushed *sampled* data at its representative weight rather than weight 1. It
// appends per sample through appendSample, which materializes the buffer's sf slice on the first
// non-unit weight.
func (h *head) replaySamplesSF(id signal.SeriesID, ts []int64, values, sf []float64) {
	ref, known := h.series.Ref(id)
	if !known {
		return // series record missing; ignore (defensive)
	}

	buf := h.bufForRef(id, ref)
	h.memory.initColumns(buf, len(buf.ts)+len(ts))
	for i := range ts {
		buf.appendSample(ts[i], values[i], sf[i])
		h.noteTSRef(ref, ts[i])
	}

	h.grow(int64(len(ts)) * SampleBytes)
}

// indexLabels interns and registers every queryable label of the series — resource and
// scope attributes, the scope name/version, and the (folded) point attributes — into the
// postings index under id.
func (h *head) indexLabels(id signal.SeriesID, s signal.Series) {
	ref, _ := h.series.Ref(id)
	h.post.AddSeries(ref)
	for i := range s.Resource.Attributes {
		h.addLabel(ref, s.Resource.Attributes[i].Key, s.Resource.Attributes[i].Value)
	}

	for i := range s.Scope.Attributes {
		h.addLabel(ref, s.Scope.Attributes[i].Key, s.Scope.Attributes[i].Value)
	}

	if len(s.Scope.Name) > 0 {
		h.addLabel(ref, labelScopeName, signal.StringValue(s.Scope.Name))
	}

	if len(s.Scope.Version) > 0 {
		h.addLabel(ref, labelScopeVersion, signal.StringValue(s.Scope.Version))
	}

	for i := range s.Attributes {
		h.addLabel(ref, s.Attributes[i].Key, s.Attributes[i].Value)
	}
}

func (h *head) internValue(v signal.Value) uint32 {
	h.valueScratch = signal.AppendValue(h.valueScratch[:0], v)
	return uint32(h.sym.Intern(h.valueScratch))
}

func (h *head) addLabel(id uint32, name []byte, v signal.Value) {
	nameID := uint32(h.sym.Intern(name))
	valueID := h.internValue(v)
	if v.Kind() != signal.KindStr {
		if h.nonStringLabels == nil {
			h.nonStringLabels = make(map[uint32]struct{})
		}
		h.nonStringLabels[nameID] = struct{}{}
	}
	h.post.Add(id, nameID, valueID)
}

// indexSorted reports whether the label index is sorted (so a read will not mutate it).
func (h *head) indexSorted() bool {
	return h.post.Sorted() && (h.frozen == nil || h.frozen.indexSorted())
}

// ensureIndexSorted sorts the label index in place. The engine calls it while holding the
// exclusive lock so that later concurrent [head.resolve] reads never trigger the lazy sort.
func (h *head) ensureIndexSorted() {
	h.post.EnsureSorted()
	if h.frozen != nil {
		h.frozen.ensureIndexSorted()
	}
}

// resolve intersects matchers' postings, seeking string hints when the label's types permit it.
//
// A series that does not carry the label at all is offered [signal.EmptyValue], the same contract
// [fetch.Condition] has per row: the matcher is operator-free, so only the language knows whether
// absence satisfies it (a negation or an is-unset matcher does). Such a matcher unions the value
// scan with the series lacking the label ([postings.Dense.WithoutName]).
func (h *head) resolveLocal(matchers []fetch.Matcher) []signal.SeriesID {
	ids := h.resolvePostings(matchers)
	if len(h.encodedRefs) == 0 {
		return ids
	}
	view := h.series.View()
	var identity signal.Series
	for _, ref := range h.encodedRefs {
		if h.replicaRetired.has(ref) {
			continue
		}
		if len(matchers) != 0 {
			raw := view.EncodedDescriptor(int(ref))
			if _, err := signal.DecodeSeriesInto(&identity, raw); err != nil {
				panic("engine: invalid owned WAL descriptor")
			}
			if !seriesindex.MatchesSeries(identity, matchers) {
				continue
			}
		}
		ids = append(ids, view.ID(int(ref)))
	}
	slices.SortFunc(ids, signal.SeriesID.Compare)
	return ids
}

func (h *head) resolvePostings(matchers []fetch.Matcher) []signal.SeriesID {
	if len(matchers) == 0 {
		return h.canonicalIDs(drain(h.post.All()))
	}

	if len(matchers) > 1 {
		if plan := h.planHeadPostings(matchers); plan.anchor >= 0 {
			return h.resolvePositivePostings(matchers, plan)
		}
	}

	its := make([]postings.Postings, len(matchers))
	for i := range matchers {
		match := matchers[i].Match
		absent := match(signal.EmptyValue())

		nameID, ok := h.sym.Lookup(matchers[i].Name)
		if !ok {
			// No series carries this label, so every series is an absent one.
			if !absent {
				return nil
			}

			its[i] = h.post.All()

			continue
		}

		if selected, ok := h.stringPostings(uint32(nameID), matchers[i]); ok {
			its[i] = selected
		} else {
			its[i] = h.selectLabelPostings(uint32(nameID), match)
		}

		if absent {
			its[i] = postings.Merge(its[i], h.post.WithoutName(uint32(nameID)))
		}
	}

	return h.canonicalIDs(drain(postings.Intersect(its...)))
}

func (h *head) selectLabelPostings(nameID uint32, match func(signal.Value) bool) postings.Postings {
	return h.post.Select(nameID, func(valueID uint32) bool {
		raw, ok := h.sym.Get(symbols.ID(valueID))
		if !ok {
			return false
		}
		v, _, err := signal.DecodeValue(raw)
		return err == nil && match(v)
	})
}

func (h *head) canonicalIDs(refs []signal.SeriesID) []signal.SeriesID {
	if h.replicaRetired.count != 0 {
		refs = slices.DeleteFunc(refs, func(ref signal.SeriesID) bool {
			return h.replicaRetired.has(uint32(ref.Lo))
		})
	}
	for i := range refs {
		refs[i] = h.series.ID(uint32(refs[i].Lo))
	}
	slices.SortFunc(refs, signal.SeriesID.Compare)
	return refs
}

func drain(p postings.Postings) []signal.SeriesID {
	out, _ := postings.ToSlice(p) // memory postings never errors

	return out
}

// bufBatch builds a fetch batch from one sample buffer within [start, end] (with the given identity),
// or nil if buf is nil or has no samples in the window. Used for both the live head and the buffers a
// flush has detached but not yet published as a part. When e is non-nil the per-series ts/value
// buffers are drawn from its pool (and recycled in [enginePlan.releaseParts]); a nil e allocates
// fresh — the flush path, whose buffers outlive any one fetch.
func bufBatch(buf *sampleBuf, id signal.SeriesID, s signal.Series, start, end int64, e *Engine) *fetch.Batch {
	if buf == nil {
		return nil
	}

	ts, values, sf := sortedWindow(buf, start, end, e)
	if len(ts) == 0 {
		return nil
	}

	return &fetch.Batch{ID: id, Series: s, Timestamps: ts, Values: values, ScaleFactors: sf}
}

// winBuffers returns reusable, length-0 ts/value buffers for a head-window copy. When e has a warm
// pool the buffers come from it — recycled by [enginePlan.releaseParts] once the merge has copied
// their samples out — so the hot fetch path stops allocating a fresh pair per series (the single
// largest read-path allocator). A cold pool or a nil e (the flush path) makes fresh slices pre-sized
// to n, exactly the original behavior.
func winBuffers(e *Engine, n int) ([]int64, []float64) {
	var (
		ts   []int64
		vals []float64
	)

	if e != nil {
		ts, vals = e.getI64(), e.getF64()
	}

	if ts == nil {
		ts = make([]int64, 0, n)
	}

	if vals == nil {
		vals = make([]float64, 0, n)
	}

	return ts, vals
}

// detach moves the head's sample buffers aside for a flush and installs fresh empty buffers, so new
// appends are unaffected, returning the detached buffers (nil if no series holds a sample) together
// with the byte count and accumulation start they carried away. The series index is retained —
// identities outlive a flush. The caller keeps the detached buffers readable until the flushed part
// is published, so a concurrent fetch never loses sight of the samples mid-flush, and hands the two
// bookkeeping values back to [head.reattach] if the flush fails before publishing.
func (h *head) detach() (map[signal.SeriesID]*sampleBuf, int64, time.Time) {
	hasRows := false
	for _, buf := range h.samples {
		if len(buf.ts) > 0 {
			hasRows = true

			break
		}
	}

	if !hasRows {
		return nil, 0, time.Time{}
	}

	detached, bytes, since := h.samples, h.bytes, h.since
	h.replicaTrim.clear()
	h.replicaTrim.dirty = true
	h.frozenMemory, h.memory = h.memory, sampleArena{}
	h.replicaTrimmedBytes = 0
	h.primaryCovered = primaryReplicaCoverage{}
	h.replicaSlabs = replicaBatchSlabs{}
	h.samples = make(map[signal.SeriesID]*sampleBuf)
	h.buffers = headBuffers{}
	h.bytes = 0
	h.detachedBytes = bytes
	h.detachedMin, h.detachedKnown = h.bufferedMin, h.bufferedKnown
	h.bufferedKnown = false
	h.since = time.Time{}

	return detached, bytes, since
}

// reattach folds the buffers of a flush that failed before publishing back into the head, undoing
// what [head.detach] took away. The detached samples precede everything appended since, so the live
// buffers are appended onto the detached ones rather than the reverse, and the merged buffer
// replaces the live one.
func (h *head) reattach(detached map[signal.SeriesID]*sampleBuf, bytes int64, since time.Time) {
	h.restoreFrozenIdentity()
	h.memory.adopt(&h.frozenMemory)
	if len(detached) > len(h.samples) {
		h.samples = reuseDetachedSamples(detached, h.samples)
	} else {
		h.samples = reuseActiveSamples(detached, h.samples)
	}

	h.memory.abandon()
	h.resetBuffers()
	if !h.detachedKnown || h.bytes > 0 && !h.bufferedKnown {
		h.bufferedMin = minInt64
	} else if !h.bufferedKnown || h.detachedMin < h.bufferedMin {
		h.bufferedMin = h.detachedMin
	}
	h.bufferedKnown = true
	h.grow(bytes)
	h.detachedBytes = 0
	h.detachedKnown = false

	// grow stamps since at now for a head that was empty; the samples coming back are older than
	// that, so the earlier start wins and the flush interval keeps measuring from it.
	if !since.IsZero() && (h.since.IsZero() || since.Before(h.since)) {
		h.since = since
	}
}

func reuseActiveSamples(detached, active map[signal.SeriesID]*sampleBuf) map[signal.SeriesID]*sampleBuf {
	for id, live := range active {
		if older := detached[id]; older == nil || len(older.ts) == 0 {
			active[id] = cloneLiveSamples(live)
		}
	}
	for id, buf := range detached {
		if len(buf.ts) == 0 {
			if buf != active[id] {
				*buf = sampleBuf{}
			}
			continue
		}
		if live := active[id]; live != nil {
			appendLiveSamples(buf, live)
		}
		active[id] = buf
	}
	return active
}

func reuseDetachedSamples(detached, active map[signal.SeriesID]*sampleBuf) map[signal.SeriesID]*sampleBuf {
	for id, buf := range detached {
		if len(buf.ts) == 0 {
			delete(detached, id)
			*buf = sampleBuf{}
		}
	}
	for id, live := range active {
		if older := detached[id]; older != nil {
			appendLiveSamples(older, live)
		} else {
			detached[id] = cloneLiveSamples(live)
		}
	}
	return detached
}

func cloneLiveSamples(live *sampleBuf) *sampleBuf {
	out := live.clone()
	*live = sampleBuf{}
	return &out
}

func appendLiveSamples(older, live *sampleBuf) {
	for i := range live.ts {
		older.appendSample(live.ts[i], live.values[i], bufSF(live, i))
	}
	if older != live {
		*live = sampleBuf{}
	}
}

type tsv struct {
	ts  int64
	val float64
	sf  float64
}

// sortedWindow returns the buffer's samples within [start, end], sorted by timestamp. The
// returned sf slice is nil when every weight is 1 (the unsampled common case), else len == len(ts).
func sortedWindow(buf *sampleBuf, start, end int64, e *Engine) ([]int64, []float64, []float64) {
	// Fast path: head samples are usually ingested in order, so the buffer is already ascending —
	// skip the sortable scratch and the sort, window-copying directly.
	if ascendingInt64(buf.ts) {
		return windowCopy(buf, start, end, e)
	}

	pairs := make([]tsv, len(buf.ts))
	for i := range buf.ts {
		pairs[i] = tsv{ts: buf.ts[i], val: buf.values[i], sf: bufSF(buf, i)}
	}

	slices.SortFunc(pairs, func(a, b tsv) int { return cmp.Compare(a.ts, b.ts) })

	var (
		ts        []int64
		values    []float64
		sf        []float64
		allocated bool
	)

	for _, p := range pairs {
		if p.ts < start || p.ts > end {
			continue
		}

		if !allocated {
			ts, values = winBuffers(e, len(buf.ts))
			allocated = true
		}

		ts = append(ts, p.ts)
		values = append(values, p.val)

		if p.sf != 1 && sf == nil {
			sf = make([]float64, len(ts)-1, len(pairs))
			for i := range sf {
				sf[i] = 1
			}
		}

		if sf != nil {
			sf = append(sf, p.sf)
		}
	}

	return ts, values, sf
}

// bufSF returns sample i's weight from a sample buffer, defaulting to 1 when the buffer carries
// no weights.
func bufSF(buf *sampleBuf, i int) float64 {
	if buf.sf == nil {
		return 1
	}

	return (*buf.sf)[i]
}

// ascendingInt64 reports whether s is non-decreasing — the common case for a head buffer ingested
// in time order, letting sortedWindow skip its sortable scratch and sort.
func ascendingInt64(s []int64) bool {
	for i := 1; i < len(s); i++ {
		if s[i] < s[i-1] {
			return false
		}
	}

	return true
}

// windowCopy copies the buffer's [start, end] samples in order (the buffer is already ascending),
// pre-sizing the result to the buffer length. The sf slice stays nil until the first non-unit weight.
func windowCopy(buf *sampleBuf, start, end int64, e *Engine) ([]int64, []float64, []float64) {
	var (
		ts        []int64
		values    []float64
		sf        []float64
		allocated bool
	)

	for i := range buf.ts {
		t := buf.ts[i]
		if t < start || t > end {
			continue
		}

		// Draw the result buffers lazily on the first in-window sample, so a series with no samples
		// in the window costs no pool traffic (and returns nil, exactly as before).
		if !allocated {
			ts, values = winBuffers(e, len(buf.ts))
			allocated = true
		}

		ts = append(ts, t)
		values = append(values, buf.values[i])
		sf = appendWeight(sf, bufSF(buf, i), len(ts), len(buf.ts))
	}

	return ts, values, sf
}

func (h *head) inFlightBytes() int64 { return h.bytes + h.detachedBytes }
