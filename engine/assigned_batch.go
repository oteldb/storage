package engine

import (
	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
)

// AppendMetricBatch ingests samples on an assigned-ID engine using canonical descriptors.
// Materialize returns the same descriptor as a Series when registration needs typed labels.
func (e *Engine) AppendMetricBatch(ts []int64, values, weights []float64, descriptor func([]byte, int) []byte,
	materialize func(int) signal.Series, limits AppendLimits,
) (AppendResult, error) {
	return e.AppendMetricBatchRuns(ts, values, weights, descriptor, materialize, nil, limits)
}

// MetricSeriesRun is a half-open range of samples with one immutable descriptor.
type MetricSeriesRun struct {
	Start, End int
}

// AppendMetricBatchRuns is [Engine.AppendMetricBatch] with optional shared series identities.
// Runs must be sorted and disjoint. Both callbacks must describe the same series at
// every index within a run. Samples outside runs have independent descriptors.
func (e *Engine) AppendMetricBatchRuns(ts []int64, values, weights []float64, descriptor func([]byte, int) []byte,
	materialize func(int) signal.Series, runs []MetricSeriesRun, limits AppendLimits,
) (AppendResult, error) {
	if !e.uses64BitMetricIDs() {
		return AppendResult{}, errors.New("engine: metric descriptor append requires assigned IDs")
	}
	if len(ts) != len(values) || weights != nil && len(weights) != len(ts) ||
		len(limits.CounterStarts) != 0 && len(limits.CounterStarts) != len(ts) {
		return AppendResult{}, errors.New("engine: metric columns do not match samples")
	}
	previousEnd := 0
	for _, run := range runs {
		if run.Start < previousEnd || run.Start >= run.End || run.End > len(ts) {
			return AppendResult{}, errors.New("engine: invalid metric series run")
		}
		previousEnd = run.End
	}
	if err := e.refuseWrite(); err != nil {
		return AppendResult{}, err
	}
	if err := e.flushResidentHead(); err != nil {
		return AppendResult{}, err
	}
	return e.appendAssignedBatch(ts, values, weights, materialize, descriptor, runs, limits)
}
