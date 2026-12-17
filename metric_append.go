package storage

import (
	"slices"
	"sync"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
)

const metricAppendPoints = 4096

type metricPointRef struct {
	source int
	point  int
}

type metricAppendBuffer struct {
	ids     []signal.SeriesID
	ts      []int64
	values  []float64
	starts  []int64
	refs    []metricPointRef
	sources []metric.Source
	runs    []engine.MetricSeriesRun
	arena   metric.SeriesArena
}

var metricAppendPool = sync.Pool{New: func() any { return &metricAppendBuffer{} }}

func (b *metricAppendBuffer) reset() {
	b.arena.Reset()
	clear(b.sources)
	b.sources = b.sources[:0]
	b.ids, b.ts, b.values, b.refs = b.ids[:0], b.ts[:0], b.values[:0], b.refs[:0]
	b.starts = b.starts[:0]
	b.runs = b.runs[:0]
}

func (b *metricAppendBuffer) append(batch *metric.Batch) {
	b.ids = append(b.ids, batch.IDs...)
	b.appendSamples(batch)
}

func (b *metricAppendBuffer) appendSamples(batch *metric.Batch) {
	n := batch.Len()
	source := len(b.sources)
	b.sources = append(b.sources, batch.Source())
	if len(batch.IDs) == 0 && batch.SharedSeries() {
		start := len(b.ts)
		b.runs = append(b.runs, engine.MetricSeriesRun{Start: start, End: start + n})
	}
	b.starts = appendCounterStarts(b.starts, len(b.ts), batch)
	b.ts = append(b.ts, batch.Ts...)
	b.values = append(b.values, batch.Values...)
	for i := range n {
		b.refs = append(b.refs, metricPointRef{source: source, point: i})
	}
}

func (b *metricAppendBuffer) series(i int) signal.Series {
	r := b.refs[i]
	return b.arena.Materialize(b.sources[r.source].Identity(r.point))
}

func (b *metricAppendBuffer) descriptor(dst []byte, i int) []byte {
	r := b.refs[i]
	return b.sources[r.source].AppendCanonical(dst, r.point)
}

func (b *metricAppendBuffer) flush(eng *engine.Engine, limits engine.AppendLimits) (engine.AppendResult, error) {
	limits.CounterStarts = b.starts
	defer b.reset()
	if len(b.ids) == 0 {
		return eng.AppendMetricBatchRuns(b.ts, b.values, nil, b.descriptor, b.series, b.runs, limits)
	}
	return eng.AppendBatch(b.ids, b.ts, b.values, nil, b.series, limits)
}

func appendCounterStarts(dst []int64, prior int, batch *metric.Batch) []int64 {
	if len(dst) == 0 && !batch.CumulativeCounter {
		return dst
	}
	for i := range batch.Len() {
		start := batch.CounterStart(i)
		if len(dst) == 0 && start != 0 {
			dst = slices.Grow(dst, prior+i+1)[:prior+i]
			clear(dst)
		}
		if len(dst) > 0 || start != 0 {
			dst = append(dst, start)
		}
	}
	return dst
}

func (r metricRun) canBatch() bool {
	rateOrSampling := r.limits.IngestBytesPerSecond != 0 || r.sampling != 0
	boundedAdmission := r.limits.MaxSeries != 0 || r.limits.MaxSeriesSoft != 0 || r.limits.MaxInFlightBytes != 0
	return !rateOrSampling && !boundedAdmission
}
