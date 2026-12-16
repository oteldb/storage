package storage

import (
	"context"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
)

type metricWriter struct {
	store          *Storage
	buffer         *metricAppendBuffer
	run            metricRun
	rejected       rejectTally
	sampledDropped int64
	overflowed     int64
	err            error
}

func (w *metricWriter) flush() error {
	if len(w.buffer.ts) == 0 {
		return nil
	}
	res, err := w.buffer.flush(w.run.eng, engine.AppendLimits{MinTimestamp: w.run.floor.timestamp, EnforceMinTimestamp: w.run.floor.enabled})
	if err != nil {
		return err
	}
	w.rejected.ooo += int64(res.RejectedOOO)
	w.rejected.retention += int64(res.RejectedRetention)
	w.run.admit.record(int64(res.Accepted), int64(res.RejectedOOO), 0, 0)
	w.run.admit.addRetention(int64(res.RejectedRetention))
	w.store.pokeFlush(w.run.eng)
	return nil
}

func (w *metricWriter) write(ctx context.Context, b *metric.Batch) {
	if w.err != nil {
		return
	}
	tid := w.store.tenantFor(b.Resource(), b.Scope())
	if w.run.eng != nil && w.run.tenant != tid {
		if w.err = w.flush(); w.err != nil {
			return
		}
	}
	if tenantReserved(tid) {
		w.rejected.reserved += int64(b.Len())
		return
	}
	w.run, w.err = w.store.metricRunFor(ctx, w.run, tid)
	if w.err != nil {
		return
	}
	if w.run.floor.enabled && w.writeFiltered(b) {
		return
	}
	if w.run.canBatch() && b.Len() <= metricAppendPoints {
		weights, dropped := w.sample(b, writeTimeFloor{})
		if weights == nil {
			w.appendBuffered(b)
		} else if w.err = w.flush(); w.err == nil {
			w.appendSampled(b, weights, dropped)
		}
		return
	}
	if w.err = w.flush(); w.err != nil {
		return
	}
	w.appendDirect(b)
}

func (w *metricWriter) appendBuffered(b *metric.Batch) {
	if len(w.buffer.ts)+b.Len() > metricAppendPoints {
		if w.err = w.flush(); w.err != nil {
			return
		}
	}
	if w.store.Uses64BitMetricSeriesIDs() {
		w.buffer.appendSamples(b)
	} else {
		w.buffer.append(b)
	}
	if len(w.buffer.ts) == metricAppendPoints {
		w.err = w.flush()
	}
}

func (w *metricWriter) appendDirect(b *metric.Batch) {
	run := w.run
	// Admission runs between tenant resolution and the engine: the ingest-rate
	// valve sheds a whole over-budget batch up front; cardinality and in-flight-memory limits
	// are enforced per sample inside the engine (race-free under its lock).
	if !run.admit.allowRate(run.limits, int64(b.Len())*engine.SampleBytes, w.store.now()) {
		w.rejected.rate += int64(b.Len())
		run.admit.addRate(int64(b.Len()))

		return
	}

	weights, dropped := w.sample(b, writeTimeFloor{})
	w.appendSampled(b, weights, dropped)
}

func (w *metricWriter) appendSampled(b *metric.Batch, weights []float64, dropped int64) {
	run := w.run
	// Budgeted (lossy) sampling: keep a representative subset and weight each kept sample with a
	// scale factor so the embedder's count/sum/rate stays unbiased. Under budget this window the
	// sampler returns no weights and the batch passes through unchanged (no scale-factor column).
	ids, tss, vals, sf := b.IDs, b.Ts, b.Values, []float64(nil)
	assigned := w.store.Uses64BitMetricSeriesIDs()
	if assigned {
		ids = nil
	}
	w.buffer.starts = appendCounterStarts(w.buffer.starts[:0], 0, b)
	starts := w.buffer.starts
	source := b.Source()
	mat := func(i int) signal.Series { return w.buffer.arena.Materialize(source.Identity(i)) }
	descriptor := source.AppendCanonical
	defer w.buffer.arena.Reset()
	defer func() { w.buffer.starts = w.buffer.starts[:0] }()

	if weights != nil {
		retained := collectSampledMetrics(ids, b, weights, starts)
		ids, tss, vals, sf = retained.ids, retained.ts, retained.values, retained.weights
		if len(starts) > 0 {
			starts = starts[:len(retained.kept)]
		}
		mat = func(i int) signal.Series { return w.buffer.arena.Materialize(source.Identity(retained.kept[i])) }
		descriptor = func(dst []byte, i int) []byte { return source.AppendCanonical(dst, retained.kept[i]) }
		w.sampledDropped += dropped
	}

	limits := engine.AppendLimits{
		CounterStarts: starts,
		MinTimestamp:  run.floor.timestamp, EnforceMinTimestamp: run.floor.enabled,
		MaxSeries:        run.limits.MaxSeries,
		MaxSeriesSoft:    run.limits.MaxSeriesSoft,
		Overflow:         metricOverflow,
		MaxInFlightBytes: run.limits.MaxInFlightBytes,
	}
	res, err := w.appendPrepared(ids, tss, vals, sf, mat, descriptor, limits)
	if err != nil {
		w.err = err

		return
	}

	w.rejected.ooo += int64(res.RejectedOOO)
	w.rejected.retention += int64(res.RejectedRetention)
	w.rejected.cardinality += int64(res.RejectedCardinality)
	w.rejected.inflight += int64(res.RejectedBytes)
	run.admit.record(int64(res.Accepted), int64(res.RejectedOOO), int64(res.RejectedCardinality), int64(res.RejectedBytes))
	run.admit.addRetention(int64(res.RejectedRetention))

	if res.Overflowed > 0 {
		w.overflowed += int64(res.Overflowed)
		run.admit.recordOverflowed(int64(res.Overflowed))
	}

	w.store.pokeFlush(run.eng)
}

type sampledMetricRows struct {
	ids             []signal.SeriesID
	ts              []int64
	values, weights []float64
	kept            []int
}

func collectSampledMetrics(ids []signal.SeriesID, b *metric.Batch, weights []float64, starts []int64) sampledMetricRows {
	rows := sampledMetricRows{
		ts: make([]int64, 0, len(weights)), values: make([]float64, 0, len(weights)),
		weights: make([]float64, 0, len(weights)), kept: make([]int, 0, len(weights)),
	}
	if len(ids) != 0 {
		rows.ids = make([]signal.SeriesID, 0, len(weights))
	}
	for i, w := range weights {
		if w == 0 {
			continue
		}
		if len(ids) != 0 {
			rows.ids = append(rows.ids, ids[i])
		}
		rows.ts = append(rows.ts, b.Ts[i])
		rows.values = append(rows.values, b.Values[i])
		rows.weights = append(rows.weights, w)
		if len(starts) > 0 {
			starts[len(rows.kept)] = starts[i]
		}
		rows.kept = append(rows.kept, i)
	}
	return rows
}

func (w *metricWriter) appendPrepared(ids []signal.SeriesID, ts []int64, values, weights []float64,
	materialize func(int) signal.Series, descriptor func([]byte, int) []byte, limits engine.AppendLimits,
) (engine.AppendResult, error) {
	if w.store.Uses64BitMetricSeriesIDs() {
		return w.run.eng.AppendMetricBatch(ts, values, weights, descriptor, materialize, limits)
	}
	return w.run.eng.AppendBatch(ids, ts, values, weights, materialize, limits)
}

func (w *metricWriter) sample(b *metric.Batch, floor writeTimeFloor) ([]float64, int64) {
	a, budget, now := w.run.admit, w.run.sampling, w.store.now()
	if !w.store.Uses64BitMetricSeriesIDs() {
		return a.sampleRetained(budget, now, b.IDs, b.Ts, floor)
	}
	source := b.Source()
	var raw []byte
	return a.accountSampleWeights(a.sampleRows(budget, now, b.Ts, floor, func(i int) uint64 {
		raw = source.AppendCanonical(raw[:0], i)
		fp := signal.MetricFingerprint(raw)
		return sampleHash(signal.SeriesID{Lo: uint64(fp)}, b.Ts[i])
	}))
}

func (w *metricWriter) writeFiltered(b *metric.Batch) bool {
	expired := 0
	for _, ts := range b.Ts {
		if ts < w.run.floor.timestamp {
			expired++
		}
	}
	if expired == 0 {
		return false
	}
	if w.err = w.flush(); w.err != nil {
		return true
	}
	if !w.run.admit.allowRate(w.run.limits, int64(b.Len())*engine.SampleBytes, w.store.now()) {
		w.rejected.rate += int64(b.Len())
		w.run.admit.addRate(int64(b.Len()))
		return true
	}
	weights, dropped := w.sample(b, w.run.floor)
	w.appendSampled(b, weights, dropped)
	return true
}
