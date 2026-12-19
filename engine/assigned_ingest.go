package engine

import (
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func assignedKey(id signal.MetricSeriesID) signal.SeriesID { return signal.SeriesID{Lo: uint64(id)} }

// resolveAssigned runs under the writer gate. Registration shares the lifetime
// of the staged WAL and head, so rejected or failed samples publish no binding.
func (e *Engine) resolveAssigned(ctx context.Context, raw []byte) (signal.SeriesID, walAdmissionRef, error) {
	return e.resolvePreparedAssigned(ctx, raw, signal.MetricFingerprint(raw), nil)
}

func (e *Engine) resolvePreparedAssigned(ctx context.Context, raw []byte, fingerprint signal.MetricSeriesID,
	probe *assignedProbe,
) (signal.SeriesID, walAdmissionRef, error) {
	current, ref, occupied := e.assignedHeadBinding(fingerprint, raw)
	if current.Lo != 0 {
		return current, ref, nil
	}
	var historical signal.MetricSeriesID
	var recoverable bool
	var err error
	if probe == nil {
		historical, occupied, recoverable, err = e.lookupAssigned(ctx, fingerprint, raw, occupied)
	} else {
		historical, occupied, recoverable, err = probe.id, occupied || probe.occupied, probe.recoverable, probe.err
	}
	if err != nil {
		return signal.SeriesID{}, walAdmissionRef{}, err
	}
	if historical != 0 {
		id := assignedKey(historical)
		if _, equal, present := e.matchAssignedIdentity(id, raw); present && !equal {
			return signal.SeriesID{}, walAdmissionRef{}, errors.Wrap(wal.ErrCorrupt, "historical assigned metric ID conflicts with the head")
		}
		var admission walAdmissionRef
		if recoverable {
			admission.descriptorLineage = e.seriesTable.membershipLineage()
		}
		return id, admission, e.preloadOneDiskSeriesLocked(id)
	}
	if !occupied {
		id := assignedKey(fingerprint)
		return id, walAdmissionRef{}, e.preloadOneDiskSeriesLocked(id)
	}

	mark := e.assignedHighWater.Load()
	if mark == math.MaxUint64 {
		return signal.SeriesID{}, walAdmissionRef{}, errors.New("engine: assigned metric collision IDs exhausted")
	}
	id := max(signal.MetricCollisionBit, signal.MetricSeriesID(mark)+1)
	e.noteAssignedAlias(fingerprint, id)
	key := assignedKey(id)
	return key, walAdmissionRef{}, e.preloadOneDiskSeriesLocked(key)
}

func (e *Engine) assignedHeadBinding(fingerprint signal.MetricSeriesID, raw []byte) (signal.SeriesID, walAdmissionRef, bool) {
	primary := assignedKey(fingerprint)
	ref, equal, occupied := e.matchAssignedIdentity(primary, raw)
	if equal {
		return primary, ref, occupied
	}
	for _, alias := range e.assignedAliases[fingerprint] {
		id := assignedKey(alias)
		if ref, equal, _ := e.matchAssignedIdentity(id, raw); equal {
			return id, ref, occupied
		}
	}
	return signal.SeriesID{}, walAdmissionRef{}, occupied
}

func (e *Engine) lookupAssigned(ctx context.Context, fingerprint signal.MetricSeriesID, raw []byte,
	occupied bool,
) (signal.MetricSeriesID, bool, bool, error) {
	return e.seriesTable.lookupAssigned(ctx, e.assignedBindings, fingerprint, raw, occupied)
}

func (snapshot *seriesSnapshot) lookupAssigned(
	ctx context.Context, cache *assignedBindingCache, fingerprint signal.MetricSeriesID, raw []byte, occupied bool,
) (signal.MetricSeriesID, bool, bool, error) {
	if snapshot == nil {
		return 0, occupied, false, nil
	}
	lineage := snapshot.membershipLineage()
	if id := cache.lookup(lineage, fingerprint, raw); id != 0 {
		return id, true, true, nil
	}
	for _, root := range snapshot.roots {
		if root.run.CollisionHighWater() == 0 && !root.run.MayContainID(assignedKey(fingerprint)) {
			continue
		}
		reader := root.run.MetricReader(ctx)
		id, taken, err := reader.Probe(fingerprint, raw)
		if err != nil || id != 0 {
			recoverable := err == nil && root.published.Load()
			if recoverable {
				cache.remember(lineage, fingerprint, id, raw)
			}
			return id, true, recoverable, err
		}
		occupied = occupied || taken
	}
	return 0, occupied, false, nil
}

func (e *Engine) matchAssignedIdentity(id signal.SeriesID, raw []byte) (binding walAdmissionRef, equal, present bool) {
	if k, found := e.walB.pos[id]; found {
		binding.staged = k + 1
		if e.walB.accs[k].register {
			scratch := e.walB.assignedScratch[:0]
			return binding, bytes.Equal(e.walB.accs[k].series.AppendHashInput(scratch), raw), true
		}
	}
	for head := e.head; head != nil; head = head.frozen {
		ref, found := head.series.Ref(id)
		if !found {
			continue
		}
		if head == e.head {
			binding.resident, binding.headRef = true, ref
		}
		view := head.series.View()
		if encoded := view.EncodedDescriptor(int(ref)); encoded != nil {
			return binding, bytes.Equal(encoded, raw), true
		}
		var scratch [512]byte
		if len(raw) > len(scratch) {
			return binding, view.EqualCanonical(int(ref), raw), true
		}
		return binding, bytes.Equal(view.AppendCanonical(scratch[:0], int(ref)), raw), true
	}
	return walAdmissionRef{}, false, false
}

func (e *Engine) noteAssignedAlias(fingerprint, id signal.MetricSeriesID) {
	if id < signal.MetricCollisionBit {
		return
	}
	e.assignedHighWater.Store(max(e.assignedHighWater.Load(), uint64(id)))
	if e.assignedAliases == nil {
		e.assignedAliases = make(map[signal.MetricSeriesID][]signal.MetricSeriesID)
	}
	if aliases := e.assignedAliases[fingerprint]; !slices.Contains(aliases, id) {
		e.assignedAliases[fingerprint] = append(aliases, id)
	}
}

//nolint:contextcheck,nolintlint // AppendBatch has no caller context.
func (e *Engine) appendAssignedBatch(ts []int64, values, weights []float64,
	materialize func(int) signal.Series, descriptor func([]byte, int) []byte, runs []MetricSeriesRun, limits AppendLimits,
) (result AppendResult, err error) {
	ctx := context.Background()
	if err := e.prepareAssignedPrimary(ctx); err != nil {
		return AppendResult{}, err
	}
	prepared := e.prepareAssignedLookup(ctx, len(ts), descriptor, runs)
	if prepared != nil {
		defer prepared.release(&e.assignedLookups)
		if err := e.refuseWrite(); err != nil {
			return AppendResult{}, err
		}
	}
	e.mu.LockWriter()
	defer func() {
		e.mu.UnlockWriter()
		if err == nil && result.Accepted > 0 {
			e.schedulePressureFlush()
		}
	}()
	term := e.term()
	if err := e.checkAssignedTenure(term); err != nil {
		return AppendResult{}, err
	}
	if err := e.flushResidentHeadLocked(); err != nil {
		return AppendResult{}, err
	}
	if err := e.checkDiskAdmissionLocked(); err != nil {
		return AppendResult{}, err
	}
	defer e.clearDiskPendingLocked()

	batch := e.walB
	defer batch.reset()
	result, err = e.stageAssignedSamples(ctx, ts, values, weights, materialize, descriptor, runs, limits, prepared)
	if err != nil {
		return AppendResult{}, err
	}
	if err := e.flushWALLocked(false); err != nil {
		return AppendResult{}, err
	}
	if err := e.checkAssignedTenure(term); err != nil {
		return AppendResult{}, err
	}
	batch.apply(e.head)
	return result, nil
}

func (e *Engine) stageAssignedSamples(ctx context.Context, ts []int64, values, weights []float64,
	materialize func(int) signal.Series, descriptor func([]byte, int) []byte, runs []MetricSeriesRun, limits AppendLimits,
	prepared *assignedPreparation,
) (result AppendResult, err error) {
	batch := e.walB
	limits = e.assignedOverflowLimits(ctx, limits)
	var raw []byte
	var runEnd int
	var runID signal.SeriesID
	var runRef walAdmissionRef
	var probes []assignedProbe
	var preparationCurrent, positiveCurrent bool
	if prepared != nil {
		probes = prepared.probes
		preparationCurrent = prepared.snapshot == e.seriesTable
		positiveCurrent = prepared.snapshot.membershipLineage() == e.seriesTable.membershipLineage()
	}
	for i, t := range ts {
		limits.selectCounterStart(i)
		weight := 1.0
		if weights != nil {
			weight = weights[i]
		}
		if len(runs) != 0 && runs[0].Start == i {
			runEnd = runs[0].End
			runs = runs[1:]
			runRef = walAdmissionRef{}
		}
		if i < runEnd && runRef.staged != 0 {
			result = result.with(batch.admitWithRef(e.head, runID, runRef, t, values[i], weight, e.cfg.OOOWindow, limits, nil))
			continue
		}

		mat := func() signal.Series { return materialize(i) }
		var id signal.SeriesID
		var ref walAdmissionRef
		var err error
		if len(probes) != 0 && probes[0].point == i {
			probe := &probes[0]
			probes = probes[1:]
			var hint *assignedProbe
			if preparationCurrent || positiveCurrent && probe.id != 0 {
				hint = probe
			}
			id, ref, err = e.resolvePreparedAssigned(ctx, prepared.raw[probe.start:probe.end], probe.fingerprint, hint)
		} else {
			if descriptor != nil {
				raw = descriptor(raw[:0], i)
			} else {
				s := mat()
				raw = s.AppendHashInput(raw[:0])
				mat = func() signal.Series { return s }
			}
			id, ref, err = e.resolveAssigned(ctx, raw)
		}
		if err != nil {
			return AppendResult{}, err
		}
		outcome := batch.admitWithRef(e.head, id, ref, t, values[i], weight, e.cfg.OOOWindow, limits, mat)
		result = result.with(outcome)
		if i+1 < runEnd && outcome == admitted {
			// A rejection or overflow can leave the original ID unbound.
			runID = id
			runRef = walAdmissionRef{staged: batch.pos[id] + 1}
		}
	}
	return result, nil
}

func (e *Engine) assignedOverflowLimits(ctx context.Context, limits AppendLimits) AppendLimits {
	if limits.Overflow != nil {
		limits.resolveOverflow = func(s signal.Series) (signal.SeriesID, error) {
			id, _, err := e.resolveAssigned(ctx, s.AppendHashInput(nil))
			return id, err
		}
	}
	return limits
}

func (e *Engine) encodeAssignedBatch(b *walBatch, wire bool) error {
	b.resetFrameBuffers()
	logged := e.cfg.WAL != nil
	reuse := logged && e.assignedWALReuse()
	var scope uint64
	if reuse {
		scope = e.cfg.WAL.RegistrationScope()
	}
	view := e.head.series.View()
	if wire {
		view = b.encodingView(e.head, true)
	}
	for i, key := range b.order {
		id := signal.MetricSeriesID(key.Lo)
		a := &b.accs[i]
		if a.encodedHead {
			b.stageHeadDescriptor(a)
		}
		if !wire && !logged {
			continue
		}
		// The first row in a generation carries its descriptor even if the registry was retained.
		register := a.isNew || wire
		if reuse && !wire {
			register = !e.assignedRegistrationRecoverable(a, scope)
		}
		if register {
			if err := b.writeAssignedRegistration(view, id, a); err != nil {
				return err
			}
			if logged {
				a.assignedRegistered = true
				b.fw.AccountMetricRegistration(&b.assignedWAL)
			}
		}
		if err := b.writeAssignedSamples(id, a); err != nil {
			return err
		}
		if logged {
			b.fw.AccountMetricSamples(&b.assignedWAL, len(a.ts), a.sampled)
		}
	}
	return nil
}

func (b *walBatch) writeAssignedRegistration(view series.View, id signal.MetricSeriesID, a *walSeriesAcc) error {
	s := a.series
	if !a.register {
		s = b.identity(view, a)
	}
	return b.fw.WriteMetricRegistration(id, s)
}

func (b *walBatch) writeAssignedSamples(id signal.MetricSeriesID, a *walSeriesAcc) error {
	var weights []float64
	if a.sampled {
		weights = a.sf
	}
	return b.fw.WriteMetricSamples(id, a.ts, a.values, weights)
}

func (e *Engine) assignedReplayHandlers(ctx context.Context, h wal.Handlers) wal.Handlers {
	plain, weighted := h.OnSamples, h.OnSamplesSF
	legacy := errors.Wrap(wal.ErrCorrupt, "legacy metric WAL record in assigned-ID catalog")
	h.OnSeries = func(signal.SeriesID, signal.Series) error { return legacy }
	h.OnSamples = func(signal.SeriesID, []int64, []float64) error { return legacy }
	h.OnSamplesSF = func(signal.SeriesID, []int64, []float64, []float64) error { return legacy }
	h.OnDescriptorReference = func(signal.SeriesID) error { return legacy }
	h.OnCounterStart = func(signal.SeriesID, int64, int64) error { return legacy }
	h.OnMetricRegistration = func(id signal.MetricSeriesID, s signal.Series) error {
		if err := e.replayResidentGuard(0); err != nil {
			return err
		}
		raw := s.AppendHashInput(nil)
		if err := e.checkAssignedBinding(ctx, id, raw); err != nil {
			return err
		}
		key := assignedKey(id)
		e.noteAssignedAlias(signal.MetricFingerprint(raw), id)
		if !e.head.series.Has(key) {
			e.preloadAuthoritativeSeriesLocked(key)
			e.head.register(series.Entry{ID: key, Series: s})
			e.clearDiskPendingLocked()
		}
		return nil
	}
	h.OnMetricSamples = func(id signal.MetricSeriesID, ts []int64, values, weights []float64) error {
		key := assignedKey(id)
		if !e.head.series.Has(key) {
			if !e.assignedWALReuse() {
				return errors.Wrap(wal.ErrCorrupt, "unregistered assigned metric samples")
			}
			if err := e.replayAssignedCatalogBinding(ctx, id); err != nil {
				return err
			}
		}
		if weights != nil {
			return weighted(key, ts, values, weights)
		}
		return plain(key, ts, values)
	}
	return h
}

func (e *Engine) checkAssignedBinding(ctx context.Context, id signal.MetricSeriesID, raw []byte) error {
	fingerprint := signal.MetricFingerprint(raw)
	if err := e.checkAssignedHeadBinding(assignedKey(id), fingerprint, raw); err != nil {
		return err
	}
	_, err := e.checkAssignedCatalogBinding(ctx, id, fingerprint, raw)
	return err
}

func (e *Engine) checkAssignedHeadBinding(key signal.SeriesID, fingerprint signal.MetricSeriesID, raw []byte) error {
	if _, equal, present := e.matchAssignedIdentity(key, raw); present && !equal {
		return errors.Wrap(wal.ErrCorrupt, "conflicting assigned metric descriptor")
	}
	if prior, _, _ := e.assignedHeadBinding(fingerprint, raw); prior.Lo != 0 && prior != key {
		return errors.Wrap(wal.ErrCorrupt, "assigned metric descriptor changed ID")
	}
	return nil
}

func (e *Engine) checkAssignedCatalogBinding(ctx context.Context, id, fingerprint signal.MetricSeriesID, raw []byte) (bool, error) {
	return e.seriesTable.checkAssignedBinding(ctx, e.assignedBindings, id, fingerprint, raw)
}

func (snapshot *seriesSnapshot) checkAssignedBinding(
	ctx context.Context, cache *assignedBindingCache, id, fingerprint signal.MetricSeriesID, raw []byte,
) (bool, error) {
	if snapshot == nil {
		return false, nil
	}
	prior, _, _, err := snapshot.lookupAssigned(ctx, cache, fingerprint, raw, false)
	if err != nil {
		return false, err
	}
	if prior != 0 && prior != id {
		return false, errors.Wrap(wal.ErrCorrupt, "published metric descriptor changed ID")
	}
	found, err := snapshot.lookup(ctx, assignedKey(id), func(known []byte) error {
		if !bytes.Equal(known, raw) {
			return errors.Wrap(wal.ErrCorrupt, "assigned metric ID is bound to another descriptor")
		}
		return nil
	})
	return found && prior == id, err
}
