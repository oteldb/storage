package engine

import (
	"context"
	"slices"

	"github.com/oteldb/storage/signal"
)

// partLedReplicaTrimIDs finds live head series by scanning the smaller side.
// The caller pins parts under catalog ownership and still proves the resulting
// candidates against the complete readable set.
func (e *Engine) partLedReplicaTrimIDs(ctx context.Context, parts []*part) []signal.SeriesID {
	h, term := e.head, e.term()
	if !h.bufferedKnown || h.hasUnprovedEmptyIdentities() {
		return nil
	}
	limit := min(h.sampleSeriesCount()-1, maxReplicaTrimOrderIDs)
	var sources []*part
	var count int
	for _, p := range parts {
		if p.maxTime < h.bufferedMin {
			continue
		}
		n := p.index.seriesCount()
		if n > limit-count {
			return nil
		}
		count += n
		sources = append(sources, p)
	}
	if count == 0 {
		return nil
	}

	var ids []signal.SeriesID
	err := e.mu.WithWriters(func() error {
		rows, err := replicaPartIDs(ctx, sources)
		if err != nil {
			return err
		}
		ids = make([]signal.SeriesID, 0, count)
		for rows.Next() {
			if len(ids) == count {
				ids = nil
				return nil
			}
			ids = append(ids, rows.At())
		}
		return rows.Err()
	})
	if err != nil || e.head != h || e.term() != term || h.replicaTrim.dirty ||
		e.hasDetachedSamples() || !e.diskSeriesCompleteLocked() {
		return nil
	}
	return slices.DeleteFunc(ids, func(id signal.SeriesID) bool {
		return h.sampleRun(id).rows() == 0
	})
}
