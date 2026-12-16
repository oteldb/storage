package engine

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func (e *Engine) resolvePrimaryAssigned(ctx context.Context, run primaryRun, raw []byte) (signal.SeriesID, error) {
	if !run.described {
		return signal.SeriesID{}, errors.Wrap(wal.ErrCorrupt, "primary metric samples have no descriptor")
	}
	id, err := e.resolveAssigned(ctx, run.series, raw)
	if err != nil {
		return signal.SeriesID{}, err
	}
	return id, e.preloadOneDiskSeriesLocked(id)
}
