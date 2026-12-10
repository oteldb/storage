package obs

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// FetchPhase identifies an aggregate timing on a recording fetch span.
type FetchPhase uint8

// Fetch phases nested within planning, prefetch, or the active scan.
const (
	FetchPlan FetchPhase = iota
	FetchPartSelection
	FetchDiskIndex
	FetchDecodeSetup
	FetchPrefetch
	FetchScan
	FetchGranuleBloom
	FetchFilter
	FetchProjection
	FetchColumnOpen
	FetchFrameRead
	FetchFrameDecompress
	FetchWholeColumnRead
	FetchSampleMerge
	FetchResults
	fetchPhaseCount
)

var fetchPhaseKeys = [fetchPhaseCount]attribute.Key{
	FetchPlan:            "storage.fetch.plan_ns",
	FetchPartSelection:   "storage.fetch.part_selection_ns",
	FetchDiskIndex:       "storage.fetch.disk_index_ns",
	FetchDecodeSetup:     "storage.fetch.decode_setup_ns",
	FetchPrefetch:        "storage.fetch.prefetch_ns",
	FetchScan:            "storage.fetch.scan_ns",
	FetchGranuleBloom:    "storage.fetch.granule_bloom_ns",
	FetchFilter:          "storage.fetch.filter_ns",
	FetchProjection:      "storage.fetch.projection_ns",
	FetchColumnOpen:      "storage.fetch.column_open_ns",
	FetchFrameRead:       "storage.fetch.frame_read_ns",
	FetchFrameDecompress: "storage.fetch.frame_decompress_ns",
	FetchWholeColumnRead: "storage.fetch.whole_column_read_ns",
	FetchSampleMerge:     "storage.fetch.sample_merge_ns",
	FetchResults:         "storage.fetch.results_ns",
}

// FetchTrace accumulates timings across one fetch, including its prefetch workers.
type FetchTrace struct {
	durations  [fetchPhaseCount]atomic.Int64
	zeroPhases atomic.Uint32
	frameReads atomic.Int64
	frameBytes atomic.Int64
	frames     atomic.Int64
}

type fetchTraceKey struct{}

// WithFetchTrace installs the timing accumulator only for recording spans.
func WithFetchTrace(ctx context.Context, span trace.Span) (context.Context, *FetchTrace) {
	if !span.IsRecording() {
		return ctx, nil
	}
	t := new(FetchTrace)
	return context.WithValue(ctx, fetchTraceKey{}, t), t
}

// FetchTraceFrom returns the enclosing fetch's accumulator, if installed.
func FetchTraceFrom(ctx context.Context) *FetchTrace {
	t, _ := ctx.Value(fetchTraceKey{}).(*FetchTrace)
	return t
}

// Start reads the clock only when the fetch is recording.
func (t *FetchTrace) Start() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

// End adds the elapsed time since Start.
func (t *FetchTrace) End(phase FetchPhase, started time.Time) {
	if !started.IsZero() {
		t.Add(phase, time.Since(started))
	}
}

// Add records a duration calculated by the caller, including zero.
func (t *FetchTrace) Add(phase FetchPhase, d time.Duration) {
	if t == nil || d < 0 {
		return
	}
	if d == 0 {
		t.zeroPhases.Or(1 << phase)
		return
	}
	t.durations[phase].Add(int64(d))
}

// FrameRead records a backend call for a frame or a read-ahead window.
func (t *FetchTrace) FrameRead(started time.Time, bytes int) {
	if t != nil {
		t.End(FetchFrameRead, started)
		t.frameReads.Add(1)
		t.frameBytes.Add(int64(bytes))
	}
}

// FrameDecompressed records one attempt to decompress a frame.
func (t *FetchTrace) FrameDecompressed(started time.Time) {
	if t != nil {
		t.End(FetchFrameDecompress, started)
		t.frames.Add(1)
	}
}

// SetAttributes attaches the measurements before the owning fetch span ends.
func (t *FetchTrace) SetAttributes(span trace.Span) {
	if t == nil {
		return
	}
	var buf [fetchPhaseCount + 3]attribute.KeyValue
	attrs := buf[:0]
	zeroPhases := t.zeroPhases.Load()
	for phase, key := range fetchPhaseKeys {
		if ns := t.durations[phase].Load(); ns > 0 || zeroPhases&(1<<phase) != 0 {
			attrs = append(attrs, key.Int64(ns))
		}
	}
	attrs = append(attrs,
		attribute.Int64("storage.fetch.frame_reads", t.frameReads.Load()),
		attribute.Int64("storage.fetch.frame_read_bytes", t.frameBytes.Load()),
		attribute.Int64("storage.fetch.frames_decompressed", t.frames.Load()),
	)
	span.SetAttributes(attrs...)
}
