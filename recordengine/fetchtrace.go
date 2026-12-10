package recordengine

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/readbudget"
)

func recordFetchTrace(ctx context.Context, span trace.Span, timing *obs.FetchTrace, p *fetchPlan, matched, scanned, rows int) {
	if timing == nil {
		return
	}
	span.SetAttributes(
		attribute.Int("storage.series_matched", matched),
		attribute.Int("storage.parts_scanned", scanned),
		attribute.Int("storage.rows", rows),
		attribute.Int64("storage.read_budget_peak_bytes", readbudget.From(ctx).Peak()),
	)
	if p != nil {
		span.SetAttributes(
			attribute.Int("storage.parts_pruned_time", p.partsPrunedTime),
			attribute.Int("storage.parts_pruned_bloom", p.partsPrunedBloom),
			attribute.Int("storage.parts_pruned_range", p.partsPrunedRange),
			attribute.Int("storage.parts_live", len(p.liveParts)),
			attribute.Int("storage.parts_read_ahead", p.partsReadAhead),
			attribute.Int("storage.parts_read_parallel", p.partsReadParallel),
			attribute.Int("storage.read_parallel_workers", p.parallelWorkers),
			attribute.Int("storage.read_parallel_fallbacks", p.parallelFallbacks),
			attribute.Int("storage.parts_filtered_ranged", p.partsFilteredRanged),
			attribute.Int64("storage.ranged_filter_rows", p.rangedFilterRows),
			attribute.Int64("storage.granule_bloom_rows_skipped", p.granuleBloomRowsSkipped),
			attribute.Int("storage.parts_skipped_limit", p.partsSkippedLimit),
			attribute.Int64("storage.rows_total", p.rowsTotal),
			attribute.Int64("storage.rows_live", p.rowsLive),
		)
	}
	timing.SetAttributes(span)
}
