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
func (e *Engine) resolveAssigned(ctx context.Context, raw []byte) (signal.SeriesID, error) {
	fingerprint := signal.MetricFingerprint(raw)
	current, occupied := e.assignedHeadBinding(fingerprint, raw)
	if current.Lo != 0 {
		return current, nil
	}
	historical, occupied, err := e.lookupAssigned(ctx, fingerprint, raw, occupied)
	if err != nil {
		return signal.SeriesID{}, err
	}
	if historical != 0 {
		id := assignedKey(historical)
		if equal, present := e.matchAssignedIdentity(id, raw); present && !equal {
			return signal.SeriesID{}, errors.Wrap(wal.ErrCorrupt, "historical assigned metric ID conflicts with the head")
		}
		return id, e.preloadOneDiskSeriesLocked(id)
	}
	if !occupied {
		id := assignedKey(fingerprint)
		return id, e.preloadOneDiskSeriesLocked(id)
	}

	mark := e.assignedHighWater.Load()
	if mark == math.MaxUint64 {
		return signal.SeriesID{}, errors.New("engine: assigned metric collision IDs exhausted")
	}
	id := max(signal.MetricCollisionBit, signal.MetricSeriesID(mark)+1)
	e.noteAssignedAlias(fingerprint, id)
	key := assignedKey(id)
	return key, e.preloadOneDiskSeriesLocked(key)
}

func (e *Engine) assignedHeadBinding(fingerprint signal.MetricSeriesID, raw []byte) (signal.SeriesID, bool) {
	primary := assignedKey(fingerprint)
	equal, occupied := e.matchAssignedIdentity(primary, raw)
	if equal {
		return primary, occupied
	}
	for _, alias := range e.assignedAliases[fingerprint] {
		id := assignedKey(alias)
		if equal, _ := e.matchAssignedIdentity(id, raw); equal {
			return id, occupied
		}
	}
	return signal.SeriesID{}, occupied
}

func (e *Engine) lookupAssigned(ctx context.Context, fingerprint signal.MetricSeriesID, raw []byte,
	occupied bool,
) (signal.MetricSeriesID, bool, error) {
	if e.seriesTable == nil {
		return 0, occupied, nil
	}
	for _, root := range e.seriesTable.roots {
		if root.run.CollisionHighWater() == 0 && !root.run.MayContainID(assignedKey(fingerprint)) {
			continue
		}
		reader := root.run.MetricReader(ctx)
		id, taken, err := reader.Probe(fingerprint, raw)
		if err != nil || id != 0 {
			return id, true, err
		}
		occupied = occupied || taken
	}
	return 0, occupied, nil
}

func (e *Engine) matchAssignedIdentity(id signal.SeriesID, raw []byte) (equal, present bool) {
	if k, found := e.walB.pos[id]; found && e.walB.accs[k].register {
		var scratch [512]byte
		return bytes.Equal(e.walB.accs[k].series.AppendHashInput(scratch[:0]), raw), true
	}
	for head := e.head; head != nil; head = head.frozen {
		ref, found := head.series.Ref(id)
		if !found {
			continue
		}
		view := head.series.View()
		if encoded := view.EncodedDescriptor(int(ref)); encoded != nil {
			return bytes.Equal(encoded, raw), true
		}
		var scratch [512]byte
		return bytes.Equal(view.AppendCanonical(scratch[:0], int(ref)), raw), true
	}
	return false, false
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
	materialize func(int) signal.Series, descriptor func([]byte, int) []byte, limits AppendLimits,
) (AppendResult, error) {
	ctx := context.Background()
	if err := e.prepareAssignedPrimary(ctx); err != nil {
		return AppendResult{}, err
	}
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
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
	limits = e.assignedOverflowLimits(ctx, limits)
	var result AppendResult
	var raw []byte
	for i, t := range ts {
		limits.selectCounterStart(i)
		mat := func() signal.Series { return materialize(i) }
		if descriptor != nil {
			raw = descriptor(raw[:0], i)
		} else {
			s := mat()
			raw = s.AppendHashInput(raw[:0])
			mat = func() signal.Series { return s }
		}
		id, err := e.resolveAssigned(ctx, raw)
		if err != nil {
			return AppendResult{}, err
		}
		weight := 1.0
		if weights != nil {
			weight = weights[i]
		}
		result = result.with(batch.admit(e.head, id, t, values[i], weight, e.cfg.OOOWindow, limits, mat))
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

func (e *Engine) assignedOverflowLimits(ctx context.Context, limits AppendLimits) AppendLimits {
	if limits.Overflow != nil {
		limits.resolveOverflow = func(s signal.Series) (signal.SeriesID, error) {
			return e.resolveAssigned(ctx, s.AppendHashInput(nil))
		}
	}
	return limits
}

func (e *Engine) encodeAssignedBatch(b *walBatch, wire bool) error {
	b.resetFrameBuffers()
	view := b.encodingView(e.head, wire)
	for i, key := range b.order {
		id := signal.MetricSeriesID(key.Lo)
		a := &b.accs[i]
		if a.encodedHead {
			b.stageHeadDescriptor(a)
		}
		if !wire && e.cfg.WAL == nil {
			continue
		}
		if a.isNew || wire {
			s := a.series
			if !a.register {
				s = b.identity(view, a)
			}
			if err := b.fw.WriteMetricRegistration(id, s); err != nil {
				return err
			}
		}
		var weights []float64
		if a.sampled {
			weights = a.sf
		}
		if err := b.fw.WriteMetricSamples(id, a.ts, a.values, weights); err != nil {
			return err
		}
	}
	return nil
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
			return errors.Wrap(wal.ErrCorrupt, "unregistered assigned metric samples")
		}
		if weights != nil {
			return weighted(key, ts, values, weights)
		}
		return plain(key, ts, values)
	}
	return h
}

func (e *Engine) checkAssignedBinding(ctx context.Context, id signal.MetricSeriesID, raw []byte) error {
	key := assignedKey(id)
	if equal, present := e.matchAssignedIdentity(key, raw); present && !equal {
		return errors.Wrap(wal.ErrCorrupt, "conflicting assigned metric descriptor")
	}
	fingerprint := signal.MetricFingerprint(raw)
	if prior, _ := e.assignedHeadBinding(fingerprint, raw); prior.Lo != 0 && prior != key {
		return errors.Wrap(wal.ErrCorrupt, "assigned metric descriptor changed ID")
	}
	if e.seriesTable != nil {
		if prior, _, err := e.lookupAssigned(ctx, fingerprint, raw, false); err != nil {
			return err
		} else if prior != 0 && prior != id {
			return errors.Wrap(wal.ErrCorrupt, "published metric descriptor changed ID")
		}
	}
	if _, err := e.seriesTable.lookup(ctx, key, func(known []byte) error {
		if !bytes.Equal(known, raw) {
			return errors.Wrap(wal.ErrCorrupt, "assigned metric ID is bound to another descriptor")
		}
		return nil
	}); err != nil {
		return err
	}
	return nil
}
