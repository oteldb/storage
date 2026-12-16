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
	if !e.cfg.AssignedMetricIDs {
		return AppendResult{}, errors.New("engine: metric descriptor append requires assigned IDs")
	}
	if len(ts) != len(values) || weights != nil && len(weights) != len(ts) ||
		len(limits.CounterStarts) != 0 && len(limits.CounterStarts) != len(ts) {
		return AppendResult{}, errors.New("engine: metric columns do not match samples")
	}
	if err := e.refuseWrite(); err != nil {
		return AppendResult{}, err
	}
	if err := e.flushResidentHead(); err != nil {
		return AppendResult{}, err
	}
	return e.appendAssignedBatch(ts, values, weights, materialize, descriptor, limits)
}
