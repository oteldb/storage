package engine

import (
	"context"

	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/metric"
)

// PrimaryMetricPoint borrows the projected identity of a point until ApplyPrimaryProjected returns.
type PrimaryMetricPoint struct {
	ID           signal.SeriesID
	Source       metric.Source
	Point        int
	Timestamp    int64
	Value        float64
	Weight       float64
	CounterStart int64
}

// ApplyPrimaryProjected admits typed points and optionally frames the accepted set for replication.
func (e *Engine) ApplyPrimaryProjected(ctx context.Context, points []PrimaryMetricPoint, limits AppendLimits,
	wire bool,
) (accepted []byte, result AppendResult, tag replbatch.Tag, err error) {
	if err := e.preparePrimaryWrite(ctx); err != nil {
		return nil, AppendResult{}, replbatch.Tag{}, err
	}
	e.mu.LockWriter()
	defer func() {
		e.mu.UnlockWriter()
		if err == nil && result.Accepted > 0 {
			e.schedulePressureFlush()
		}
	}()
	var batchTag *replbatch.Tag
	if wire {
		batchTag = &tag
	}
	accepted, result, err = e.applyPrimaryLocked(ctx, limits, batchTag, wire, func(add func(primaryRun)) error {
		var timestamp [1]int64
		var value, weight [1]float64
		for i := range points {
			p := &points[i]
			if !e.uses64BitMetricIDs() {
				if err := e.preloadOneDiskSeriesLocked(p.ID); err != nil {
					return err
				}
			}
			timestamp[0], value[0], weight[0] = p.Timestamp, p.Value, p.Weight
			add(primaryRun{id: p.ID, point: p, ts: timestamp[:], values: value[:], weights: weight[:],
				counterStart: p.CounterStart, described: true})
		}
		return nil
	})
	return accepted, result, tag, err
}
