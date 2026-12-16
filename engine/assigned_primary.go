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
	return e.resolveAssigned(ctx, run.series, raw)
}
