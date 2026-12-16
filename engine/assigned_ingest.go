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
func (e *Engine) resolveAssigned(ctx context.Context, s signal.Series, raw []byte) (signal.SeriesID, error) {
	fingerprint := signal.MetricFingerprint(raw)
	primary := assignedKey(fingerprint)
	current, occupied := e.assignedIdentity(primary)
	if occupied && current.Equal(s) {
		return primary, nil
	}
	for _, alias := range e.assignedAliases[fingerprint] {
		id := assignedKey(alias)
		if current, ok := e.assignedIdentity(id); ok && current.Equal(s) {
			return id, nil
		}
	}
	historical, occupied, err := e.lookupAssigned(ctx, fingerprint, raw, occupied)
	if err != nil || historical != 0 {
		return assignedKey(historical), err
	}
	if !occupied {
		return primary, nil
	}

	mark := e.assignedHighWater.Load()
	if mark == math.MaxUint64 {
		return signal.SeriesID{}, errors.New("engine: assigned metric collision IDs exhausted")
	}
	id := max(signal.MetricCollisionBit, signal.MetricSeriesID(mark)+1)
	e.noteAssignedAlias(fingerprint, id)
	return assignedKey(id), nil
}

func (e *Engine) lookupAssigned(ctx context.Context, fingerprint signal.MetricSeriesID, raw []byte,
	occupied bool,
) (signal.MetricSeriesID, bool, error) {
	if e.seriesTable == nil {
		return 0, occupied, nil
	}
	for _, root := range e.seriesTable.roots {
		reader := root.run.MetricReader(ctx)
		id, found, err := reader.Lookup(raw)
		if err != nil || found {
			return id, true, err
		}
		if occupied {
			continue
		}
		_, occupied, err = reader.Descriptor(fingerprint)
		if err != nil {
			return 0, false, err
		}
	}
	return 0, occupied, nil
}

func (e *Engine) assignedIdentity(id signal.SeriesID) (signal.Series, bool) {
	if k, found := e.walB.pos[id]; found && e.walB.accs[k].register {
		return e.walB.accs[k].series, true
	}
	return e.head.getIdentity(id)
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
	materialize func(int) signal.Series, limits AppendLimits,
) (AppendResult, error) {
	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	if err := e.flushResidentHeadLocked(); err != nil {
		return AppendResult{}, err
	}
	defer e.clearDiskPendingLocked()

	batch := e.walB
	defer batch.reset()
	ctx := context.Background()
	limits = e.assignedOverflowLimits(ctx, limits)
	var result AppendResult
	var raw []byte
	for i, t := range ts {
		limits.selectCounterStart(i)
		s := materialize(i)
		raw = s.AppendHashInput(raw[:0])
		id, err := e.resolveAssigned(ctx, s, raw)
		if err != nil {
			return AppendResult{}, err
		}
		if err := e.preloadOneDiskSeriesLocked(id); err != nil {
			return AppendResult{}, err
		}
		weight := 1.0
		if weights != nil {
			weight = weights[i]
		}
		result = result.with(batch.admit(e.head, id, t, values[i], weight, e.cfg.OOOWindow, limits, func() signal.Series {
			return s
		}))
	}
	if err := e.flushWALLocked(false); err != nil {
		return AppendResult{}, err
	}
	batch.apply(e.head)
	return result, nil
}

func (e *Engine) assignedOverflowLimits(ctx context.Context, limits AppendLimits) AppendLimits {
	if limits.Overflow != nil {
		limits.resolveOverflow = func(s signal.Series) (signal.SeriesID, error) {
			id, err := e.resolveAssigned(ctx, s, s.AppendHashInput(nil))
			if err == nil {
				err = e.preloadOneDiskSeriesLocked(id)
			}
			return id, err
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
		if err := e.checkAssignedBinding(ctx, id, s, raw); err != nil {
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

func (e *Engine) checkAssignedBinding(ctx context.Context, id signal.MetricSeriesID, s signal.Series, raw []byte) error {
	key := assignedKey(id)
	if current, ok := e.assignedIdentity(key); ok && !current.Equal(s) {
		return errors.Wrap(wal.ErrCorrupt, "conflicting assigned metric descriptor")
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
