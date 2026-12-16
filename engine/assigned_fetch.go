package engine

import (
	"slices"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memsize"
	"github.com/oteldb/storage/signal"
)

type exportedMetricSeries struct {
	id    signal.SeriesID
	index int
}

// Federation merges independently assigned shard IDs in canonical label order.
func (p *enginePlan) exportedMetricSeries() ([]exportedMetricSeries, error) {
	if !p.engine.cfg.AssignedMetricIDs {
		return nil, nil
	}
	n := buildbudget.Mul(int64(len(p.ids)), memsize.Of[exportedMetricSeries]())
	if err := p.reserveSelection(n); err != nil {
		return nil, err
	}
	order := make([]exportedMetricSeries, len(p.ids))
	var scratch []byte
	for i := range p.series {
		scratch = p.series[i].AppendHashInput(scratch[:0])
		order[i] = exportedMetricSeries{id: signal.HashBytes(scratch), index: i}
	}
	slices.SortFunc(order, func(a, b exportedMetricSeries) int { return a.id.Compare(b.id) })
	return order, nil
}
