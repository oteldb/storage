package engine

import (
	"context"
	"time"

	"github.com/oteldb/storage/backend"
)

func (e *Engine) tryBuildGenerationPairLocked(ctx context.Context, results chan<- generationResult) bool {
	if len(e.pressureGenerations) != 2 || !e.cfg.SeparateSeries || !backend.StreamsWrites(e.cfg.Backend) {
		return false
	}
	older, newer := e.pressureGenerations[0], e.pressureGenerations[1]
	// Paired builds use the frozen head's registry. A retained view needs its own build and publication proof.
	if older.registry != nil || newer.registry != nil {
		return false
	}
	if older.building || older.ready || older.triedPair || newer.building || newer.ready ||
		older.term != newer.term || newer.epoch <= older.epoch || newer.epoch-older.epoch != 1 ||
		!newer.head.bufferedKnown || older.head.newest >= newer.head.bufferedMin ||
		newer.sampleSeriesCount() > older.sampleSeriesCount() {
		return false
	}
	older.building, newer.building, older.triedPair = true, true, true
	go func() {
		start := time.Now()
		e.cfg.Obs.Flush.HeadPhase(ctx, "generation_build_dispatch", start.Sub(older.started))
		result := e.buildGenerationPair(ctx, older, newer)
		result.finishedAt = time.Now()
		e.cfg.Obs.Flush.HeadPhase(ctx, "generation_build", result.finishedAt.Sub(start))
		results <- result
	}()
	return true
}

func (e *Engine) buildGenerationPair(ctx context.Context, older, newer *pressureGeneration) generationResult {
	result := generationResult{generation: older, paired: newer}
	// Reuse the older registry. A cold ID or unsorted tail falls back to
	// independent builders without growing a union registry or copying rows.
	for id, buf := range newer.sampleEntries() {
		if result.err = ctx.Err(); result.err != nil {
			return result
		}
		first := older.sampleBuffer(id)
		if first == nil || len(first.ts) == 0 || !ascendingInt64(buf.ts) {
			return result
		}
	}
	start := time.Now()
	active := e.pressure.generationBuilds.Add(1)
	defer e.pressure.generationBuilds.Add(-1)
	e.cfg.Obs.Flush.GenerationStarted(ctx, metricSignal, active > 1)
	if e.pressure.beforeBuild != nil {
		e.pressure.beforeBuild(older.epoch)
	}
	input := &headBuildInput{
		names: older.names, index: older.head.series, frozen: older.head,
		proofs: older.head.descriptorProofs, following: newer, seriesCount: older.sampleSeriesCount(),
		retain: func(parts []*part) {
			e.mu.LockState()
			older.head.buildRetained = generationPartBytes(parts)
			e.mu.UnlockState()
		},
	}
	result.parts, result.rows, result.err = e.streamHeadSerial(ctx, older.head.samples, input)
	if result.err == nil {
		e.cfg.Obs.Flush.HeadPhase(ctx, "coalesce_frozen", time.Since(start))
	}
	return result
}
