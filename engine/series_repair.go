package engine

import (
	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/seriesindex"
)

func unavailableSeriesRoot(err error) bool {
	if err == nil || errors.Is(err, seriesindex.ErrUnsupportedVersion) ||
		errors.Is(err, block.ErrUnsupportedVersion) {
		return false
	}
	return errors.Is(err, backend.ErrNotExist) || errors.Is(err, seriesindex.ErrCorrupt) ||
		errors.Is(err, block.ErrCorrupt)
}
