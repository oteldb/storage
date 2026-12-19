package engine

import (
	"bytes"
	"time"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

const maxWALIdentityAttributes = 4096

// walBatch is a logged write staged before it touches the head: its admitted samples grouped by the
// series they land under, with what admitting them would have done to the head. A durable write is
// decided into it ([walBatch.admit]), logged from it ([Engine.flushWALLocked]), and only then applied
// ([walBatch.apply]), so a write whose log fails leaves the head as it found it.
//
// Applying first — what [head.appendByID] does for an engine with nothing to log — would leave a
// failed log write's samples in the head and, for a series seen for the first time, its buffer: the
// retry would then see a buffered series, skip the identity record, and log samples replay drops.
//
// It groups samples so the engine logs one samples frame per series (and one series record per series
// starting a buffer) rather than one frame per sample, and it is reused across writes under the engine
// lock, keeping its buffers' capacity, so a steady-state durable append allocates nothing here.
type walBatch struct {
	assignedWAL obs.AssignedWALWrite
	lookupErr   error
	order       []signal.SeriesID       // series in first-admitted order; order[k] ↔ accs[k]
	pos         map[signal.SeriesID]int // id → its index in order/accs (for this write only)
	accs        []walSeriesAcc
	attrs       signal.Attributes

	// samples is the admitted sample count and registered counts globally new identities; both
	// are what [head.appendByID] would have added to the head's in-flight bytes and series count.
	samples            int
	registered         int
	loggedReferences   int
	loggedPackedBlocks int
	relog              bool

	// first is when the write staged its first sample: the head's age starts there if the write is the
	// first to fill it, as it would had the sample been applied on admission, not once the log returns.
	first time.Time

	assignedScratch      [512]byte // Staged comparison buffer, separate from the incoming descriptor.
	descriptors          []byte    // Canonical descriptors for first samples referring to the catalog.
	localFrames          []byte    // Primary WAL frames with same-segment descriptors omitted.
	frames               bytes.Buffer
	fw                   *wal.Writer
	walSegment           int
	walRegistrationScope uint64
}

type walSeriesAcc struct {
	historical         bool
	encodedHead        bool
	descriptorRef      bool
	assignedRegistered bool
	descriptorLineage  uint64
	rawInDescriptors   bool
	rawStart, rawSize  int
	isNew              bool // the series starts a buffer, so its identity record is logged
	register           bool // the identity is not in the head's index yet
	knownRef           bool
	series             signal.Series // the identity, set when isNew
	newest             int64         // the newest admitted timestamp
	buffer             *sampleBuf
	priorNewest        int64
	hadNewest          bool
	identityRef        uint32
	ts                 []int64
	values             []float64
	sf                 []float64 // per-sample scale factors (aligned with ts)
	sampled            bool      // true once any sf != 1 — selects the sf-carrying WAL frame on flush
}

func newWALBatch() *walBatch {
	b := &walBatch{pos: make(map[signal.SeriesID]int)}
	b.fw = wal.NewWriter(&b.frames)

	return b
}

// walAdmissionRef carries a successful identity lookup within one staged write.
type walAdmissionRef struct {
	descriptorLineage uint64
	staged            int // Accumulator index plus one, zero if absent.
	headRef           uint32
	resident          bool // headRef belongs to the active head.
}

// admit decides one sample exactly as [head.appendByID] would, as if every sample admitted into b so
// far had already been applied, and stages it when admitted. The head is not touched.
func (b *walBatch) admit(
	h *head, id signal.SeriesID, ts int64, value, sf float64, oooWindow int64, limits AppendLimits,
	materialize func() signal.Series,
) admitOutcome {
	return b.admitWithRef(h, id, walAdmissionRef{}, ts, value, sf, oooWindow, limits, materialize)
}

func (b *walBatch) admitWithRef(
	h *head, id signal.SeriesID, ref walAdmissionRef, ts int64, value, sf float64, oooWindow int64,
	limits AppendLimits, materialize func() signal.Series,
) admitOutcome {
	if limits.EnforceMinTimestamp && ts < limits.MinTimestamp {
		return rejectRetention
	}
	k, staged := ref.staged-1, ref.staged != 0
	if !staged && !ref.resident {
		k, staged = b.pos[id]
	}
	var state headSeriesState
	var newest int64
	var seen bool
	if staged {
		newest, seen = b.accs[k].admissionNewest(), true
	} else {
		if ref.resident {
			state = h.knownSeriesState(ref.headRef)
		} else {
			state = h.seriesState(id)
		}
		newest, seen = state.newest, state.seen
	}
	if oooWindow > 0 && seen && ts < newest-oooWindow {
		return rejectOOO
	}

	zero := limits.restartZero(ts, value, newest, seen)
	if limits.MaxInFlightBytes > 0 && !limits.hasSampleRoom(h.inFlightBytes()+int64(b.samples)*SampleBytes, zero) {
		return rejectBytes
	}

	if staged {
		b.addWithReset(k, zero, ts, value, sf)
		return admitted
	}

	acc := walSeriesAcc{
		buffer: state.buffer, priorNewest: newest, hadNewest: seen,
		identityRef: state.ref, knownRef: state.known, historical: state.historical,
		descriptorLineage: max(ref.descriptorLineage, state.descriptorLineage),
	}
	if acc.buffer != nil {
		b.addWithReset(b.start(id, acc), zero, ts, value, sf)
		return admitted
	}
	acc.isNew = true
	if acc.knownRef {
		b.addWithReset(b.start(id, acc), zero, ts, value, sf)
		return admitted
	}

	cardinality := h.cardinality() + int64(b.registered)
	if !state.historical && limits.MaxSeries > 0 && cardinality >= limits.MaxSeries {
		return rejectCardinality
	}

	if !state.historical && limits.Overflow != nil && limits.MaxSeriesSoft > 0 && cardinality >= limits.MaxSeriesSoft {
		return b.admitOverflow(h, ts, value, sf, limits.Overflow(materialize()), limits)
	}

	acc.register, acc.series = true, materialize()
	b.addWithReset(b.start(id, acc), zero, ts, value, sf)

	return admitted
}

func (b *walBatch) admitOverflow(h *head, ts int64, value, sf float64,
	identity signal.Series, limits AppendLimits,
) admitOutcome {
	id, err := limits.overflowID(identity)
	if err != nil {
		b.lookupErr = err
		return rejectCardinality
	}
	if k, found := b.pos[id]; found {
		b.add(k, ts, value, sf)
		return admittedOverflow
	}
	state := h.seriesState(id)
	a := walSeriesAcc{
		buffer: state.buffer, priorNewest: state.newest, hadNewest: state.seen,
		identityRef: state.ref, knownRef: state.known, historical: state.historical,
		isNew: state.buffer == nil,
	}
	if a.isNew {
		a.register, a.series = !a.knownRef, identity
	}
	b.add(b.start(id, a), ts, value, sf)
	return admittedOverflow
}

func (a *walSeriesAcc) admissionNewest() int64 {
	if a.hadNewest {
		return max(a.newest, a.priorNewest)
	}
	return a.newest
}

func (b *walBatch) start(id signal.SeriesID, acc walSeriesAcc) int {
	k := len(b.order)
	b.order = append(b.order, id)
	b.pos[id] = k
	if k < len(b.accs) {
		acc.ts, acc.values, acc.sf = b.accs[k].ts[:0], b.accs[k].values[:0], b.accs[k].sf[:0]
		b.accs[k] = acc
	} else {
		b.accs = append(b.accs, acc)
	}
	if acc.register && !acc.historical {
		b.registered++
	}
	b.relog = b.relog || (acc.isNew && !acc.register)
	return k
}

func (b *walBatch) add(k int, ts int64, value, sf float64) {
	if b.samples == 0 {
		b.first = time.Now()
	}

	a := &b.accs[k]
	if len(a.ts) == 0 {
		a.newest = ts
	} else {
		a.newest = max(a.newest, ts)
	}
	a.ts = append(a.ts, ts)
	a.values = append(a.values, value)
	a.sf = append(a.sf, sf)

	if sf != 1 {
		a.sampled = true
	}

	b.samples++
}

func (b *walBatch) addWithReset(k int, zero, ts int64, value, sf float64) {
	if zero != 0 {
		b.add(k, zero, 0, 1)
	}
	b.add(k, ts, value, sf)
}

// empty reports whether the batch staged no samples (so the engine can skip the WAL write).
func (b *walBatch) empty() bool { return len(b.order) == 0 }

func (e *Engine) flushWALLocked(everySeries bool) error {
	return e.flushBatchWALLocked(e.walB, everySeries)
}

func (e *Engine) flushBatchWALLocked(b *walBatch, everySeries bool) error {
	return e.mu.WithReaders(func() error {
		return e.encodeWriteBatch(b, everySeries)
	})
}

func (e *Engine) encodeWriteBatch(b *walBatch, everySeries bool) error {
	if b.lookupErr != nil {
		return b.lookupErr
	}
	if e.uses64BitMetricIDs() {
		return e.encodeAssignedWriteBatch(b, everySeries)
	}
	view := b.encodingView(e.head, everySeries)
	dictionary := e.compactWALDictionaryLocked(everySeries)
	defer dictionary.release()
	if err := e.encodeBatch(b, view, everySeries, e.packedWALEnabled(), dictionary); err != nil {
		return err
	}
	if e.cfg.WAL == nil {
		return nil
	}
	return e.cfg.WAL.WritePackedMetricFrames(b.frames.Bytes(), b.loggedReferences, b.loggedPackedBlocks)
}

func (e *Engine) encodeAssignedWriteBatch(b *walBatch, everySeries bool) error {
	if err := e.encodeAssignedBatch(b, everySeries); err != nil {
		return err
	}
	writer := e.cfg.WAL
	if writer == nil {
		return nil
	}
	if err := writer.WriteFrames(b.frames.Bytes()); err != nil {
		return err
	}
	if e.assignedWALReuse() {
		b.walRegistrationScope = writer.RegistrationScope()
	}
	e.cfg.Obs.WAL.AssignedAppend(b.assignedWAL)
	return nil
}

// encodeBatch prepares compact head descriptors without framing unlogged writes.
func (e *Engine) encodeBatch(b *walBatch, view series.View, everySeries, packed bool, dictionary compactWALDictionary) error {
	if e.cfg.WAL != nil || everySeries {
		if dictionary.root != nil {
			return dictionary.root.run.WithCachedIDs(func(ids []signal.SeriesID) error {
				return b.encodeWithCompactReferences(view, everySeries, packed, ids, dictionary.first)
			})
		}
		return b.encode(view, everySeries, packed)
	}
	b.frames.Reset()
	b.descriptors = b.descriptors[:0]
	b.loggedReferences, b.loggedPackedBlocks = 0, 0
	for i := range b.order {
		a := &b.accs[i]
		if a.encodedHead {
			b.stageHeadDescriptor(a)
		}
	}
	return nil
}

func (b *walBatch) encodingView(h *head, everySeries bool) series.View {
	if !b.relog && !everySeries {
		return series.View{}
	}
	if everySeries {
		for k, id := range b.order {
			a := &b.accs[k]
			if !a.isNew && !a.knownRef {
				a.identityRef, a.knownRef = h.series.Ref(id)
			}
		}
	}
	return h.series.View()
}

// encode frames the staged write into b.frames, one samples frame per series, each preceded by its
// series record when the series starts a buffer — or always, with everySeries, for frames read by a
// replica whose head may not hold the identity the primary's does.
func (b *walBatch) encode(view series.View, everySeries, packed bool) error {
	return b.encodeWithCompactReferences(view, everySeries, packed, nil, 0)
}

func (b *walBatch) encodeWithCompactReferences(
	view series.View, everySeries, packed bool, ids []signal.SeriesID, first uint64,
) error {
	b.resetFrameBuffers()

	for k := 0; k < len(b.order); {
		end := k + 1
		if packed && !everySeries && b.accs[k].packedReference() {
			end = b.packedRunEnd(k)
			written, err := b.encodePackedReferences(k, end, ids, first)
			if err != nil {
				return err
			}
			if written {
				k = end
				continue
			}
		}
		for ; k < end; k++ {
			if err := b.encodeSeries(view, everySeries, b.order[k], &b.accs[k]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) packedWALEnabled() bool {
	return e.cfg.PackedWAL && e.cfg.WAL != nil && e.metricFeatures&bucketindex.MetricFeaturePackedWAL != 0
}

func (a *walSeriesAcc) packedReference() bool {
	return a.descriptorRef && !a.sampled && len(a.ts) == 1
}

func (b *walBatch) packedRunEnd(start int) int {
	end := start + 1
	maxEnd := min(start+wal.MaxPackedReferences, len(b.order))
	for end < maxEnd && b.accs[end].packedReference() {
		end++
	}
	return end
}

func (b *walBatch) encodePackedReferences(start, end int, ids []signal.SeriesID, first uint64) (bool, error) {
	sample := func(i int) (int64, float64) {
		a := &b.accs[start+i]
		return a.ts[0], a.values[0]
	}
	written, err := b.writeCompactWALReferences(start, end, ids, first, sample)
	if err == nil && !written {
		written, err = b.fw.WritePackedReferences(b.order[start:end], sample)
	}
	if err != nil || !written {
		return written, err
	}
	for i := start; i < end; i++ {
		if a := &b.accs[i]; a.register {
			b.stageHeadDescriptor(a)
		}
	}
	b.loggedReferences += end - start
	b.loggedPackedBlocks++
	return true, nil
}

func (b *walBatch) stageHeadDescriptor(a *walSeriesAcc) {
	a.rawInDescriptors = true
	a.rawStart = len(b.descriptors)
	b.descriptors = a.series.AppendHashInput(b.descriptors)
	a.rawSize = len(b.descriptors) - a.rawStart
}

func (b *walBatch) encodeSeries(view series.View, everySeries bool, id signal.SeriesID, a *walSeriesAcc) error {
	if a.descriptorRef && !everySeries {
		if a.register {
			b.stageHeadDescriptor(a)
		}
		b.loggedReferences++
		return b.fw.WriteReferencedSamples(id, a.ts, a.values, a.sf, a.sampled)
	}

	if err := b.encodeSeriesIdentity(view, everySeries, id, a); err != nil {
		return err
	}
	return b.encodeSeriesSamples(id, a)
}

func (b *walBatch) encodeSeriesSamples(id signal.SeriesID, a *walSeriesAcc) error {
	if a.sampled {
		return b.fw.WriteSamplesSF(id, a.ts, a.values, a.sf)
	}
	return b.fw.WriteSamples(id, a.ts, a.values)
}

func (b *walBatch) encodeSeriesIdentity(view series.View, everySeries bool, id signal.SeriesID, a *walSeriesAcc) error {
	if !a.isNew {
		if everySeries {
			return b.fw.WriteSeries(id, b.identity(view, a))
		}
		return nil
	}
	s := a.series
	if !a.register {
		s = b.identity(view, a)
	}
	if !a.encodedHead {
		return b.fw.WriteSeries(id, s)
	}
	base := b.frames.Len()
	start, size, err := b.fw.WriteSeriesRange(id, s)
	if err != nil {
		return err
	}
	a.rawStart, a.rawSize = base+start, size
	return nil
}

func (b *walBatch) identity(view series.View, a *walSeriesAcc) signal.Series {
	if !a.knownRef {
		return signal.Series{}
	}
	s := view.At(int(a.identityRef), b.attrs)
	if s.Attributes != nil {
		b.attrs = s.Attributes
	}
	return s
}

// apply puts the staged samples into the head, leaving it exactly as applying each one through
// [head.appendByID] in admission order would have.
func (b *walBatch) apply(h *head) {
	wasEmpty := h.bytes == 0

	for k, id := range b.order {
		a := &b.accs[k]

		b.registerIdentity(h, id, a)

		ref := a.identityRef
		if !a.knownRef {
			ref, _ = h.series.Ref(id)
		}
		buf := a.buffer
		if buf == nil {
			buf = h.bufForRef(id, ref)
		}
		h.memory.initColumns(buf, len(buf.ts)+len(a.ts))
		for i := range a.ts {
			buf.appendSample(a.ts[i], a.values[i], a.sf[i])
			h.noteBufferedTS(a.ts[i])
		}

		h.grow(int64(len(a.ts)) * SampleBytes)
		slot := h.stateRefs[ref]
		h.slots.set(slot, a.admissionNewest())
		if b.walSegment != 0 {
			h.slots.markWALDescriptor(slot, uint64(b.walSegment))
		}
		if b.walRegistrationScope != 0 && a.assignedRegistered {
			h.slots.markWALDescriptor(slot, b.walRegistrationScope)
		}
		if a.rawSize == 0 && a.descriptorLineage != 0 {
			h.descriptorProofs.add(ref, a.descriptorLineage)
		}
		h.newest = max(h.newest, a.newest)
	}

	if wasEmpty && h.bytes > 0 {
		h.since = b.first
	}
}

func (b *walBatch) registerIdentity(h *head, id signal.SeriesID, a *walSeriesAcc) {
	if !a.register {
		return
	}
	if a.rawSize != 0 {
		raw := b.frames.Bytes()
		if a.rawInDescriptors {
			raw = b.descriptors
		}
		a.identityRef, a.knownRef = h.registerEncoded(id, raw[a.rawStart:a.rawStart+a.rawSize]), true
		if a.descriptorLineage != 0 {
			h.descriptorProofs.add(a.identityRef, a.descriptorLineage)
		}
		return
	}
	if !h.series.Has(id) {
		h.register(series.Entry{ID: id, Series: a.series})
	}
}

func (b *walBatch) reset() {
	b.lookupErr = nil
	b.descriptors = b.descriptors[:0]
	b.walSegment, b.walRegistrationScope = 0, 0
	if cap(b.localFrames) > maxPreparedFrameBytes {
		b.localFrames = nil
	}
	clear(b.attrs[:cap(b.attrs)])
	if cap(b.attrs) > maxWALIdentityAttributes {
		b.attrs = nil
	} else {
		b.attrs = b.attrs[:0]
	}
	for i := range b.order {
		b.accs[i].series = signal.Series{}
		b.accs[i].buffer = nil
	}
	b.order = b.order[:0]
	b.samples, b.registered = 0, 0
	b.relog = false
	clear(b.pos)
}
