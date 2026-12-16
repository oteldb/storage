package engine

import (
	"context"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func (e *Engine) resolvePrimaryAssigned(ctx context.Context, run primaryRun, raw []byte) (signal.SeriesID, walAdmissionRef, error) {
	if !run.described {
		return signal.SeriesID{}, walAdmissionRef{}, errors.Wrap(wal.ErrCorrupt, "primary metric samples have no descriptor")
	}
	return e.resolveAssigned(ctx, raw)
}
