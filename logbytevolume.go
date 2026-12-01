package storage

import (
	"context"
	"math"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/engine"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/log"
)

// LogByteVolume folds body lengths per selected log stream at the evaluation times start+i*step.
func (s *Storage) LogByteVolume(
	ctx context.Context, tenant signal.TenantID, start, end int64, spec engine.WindowSpec, matchers []fetch.Matcher,
) ([]engine.NamedWindowAgg, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if s.cluster != nil {
		// A node that also serves queries cannot assume it owns every shard of a tenant.
		return nil, fetch.ErrLogByteVolumeUnsupported
	}
	return s.localLogByteVolume(ctx, string(tenant), start, end, spec, matchers)
}

func (s *Storage) localLogByteVolume(
	ctx context.Context, tenant string, start, end int64, spec engine.WindowSpec, matchers []fetch.Matcher,
) ([]engine.NamedWindowAgg, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if end < start || spec.Anchor != start || spec.Window <= 0 {
		return nil, errors.New("invalid log byte volume range")
	}
	// Bound a compact reply and keep large grids on the normal query path.
	steps := (uint64(end) - uint64(start)) / uint64(spec.Step)
	if steps >= 64<<10 {
		return nil, fetch.ErrLogByteVolumeUnsupported
	}
	grid := fetch.WindowGrid{Start: start, Step: spec.Step, Width: spec.Window, NumSteps: int(steps) + 1}
	lo := int64(math.MinInt64)
	if start >= math.MinInt64+spec.Window {
		lo = start - spec.Window + 1
	}
	tid := s.normalizeTenant(signal.TenantID(tenant))
	r := s.clampRead(ctx, signal.Log, tid, fetch.Request{
		Tenant: tid, Signal: signal.Log, Start: lo, End: end, Matchers: matchers,
	})
	if r.Start > r.End {
		return nil, nil
	}
	eng, ok := s.lookupLogEngine(tid)
	if s.cluster != nil {
		if err := s.canAnswer(ctx, rpcOpRead, signal.Log, tid, ok, r.Start, r.End); err != nil {
			return nil, err
		}
	}
	if !ok {
		return nil, nil
	}
	ctx = withReadBudget(ctx, s.maxQueryBytes)
	series, err := eng.ByteVolumes(ctx, r, grid, log.ColBody)
	if err != nil {
		return nil, err
	}

	out := make([]engine.NamedWindowAgg, 0, len(series))
	for i := range series {
		stream := &series[i]
		agg := engine.NamedWindowAgg{Series: stream.Series}
		for i, v := range stream.Windows {
			if v.Rows > 0 {
				step := int64(uint64(start) + uint64(i)*uint64(spec.Step))
				agg.Windows = append(agg.Windows, engine.WindowAgg{
					End: step, SeriesAgg: engine.SeriesAgg{Rows: v.Rows, Count: float64(v.Rows), Sum: float64(v.Bytes)},
				})
			}
		}
		out = append(out, agg)
	}
	return out, nil
}
