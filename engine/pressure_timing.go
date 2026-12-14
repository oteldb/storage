package engine

import (
	"context"
	"time"

	"github.com/oteldb/storage/internal/obs"
)

func generationRotationPhase(ctx context.Context, force bool) string {
	if force {
		switch obs.FlushTrigger(ctx) {
		case "size":
			return "rotation_size"
		case "periodic":
			return "rotation_periodic"
		default:
			return "rotation_explicit"
		}
	}
	return "rotation_engine_pressure"
}

func (e *Engine) recordGenerationReadyWait(ctx context.Context, g *pressureGeneration, warmedAt time.Time) {
	if g.readyAt.IsZero() {
		return
	}
	at := g.readyAt
	if g.atFront.After(at) {
		e.cfg.Obs.Flush.HeadPhase(ctx, "publication_fifo_wait", g.atFront.Sub(at))
		at = g.atFront
	}
	if warmedAt.After(at) {
		e.cfg.Obs.Flush.HeadPhase(ctx, "publication_warmer_wait", warmedAt.Sub(at))
		at = warmedAt
	}
	e.cfg.Obs.Flush.HeadPhase(ctx, "publication_dispatch_wait", time.Since(at))
}
