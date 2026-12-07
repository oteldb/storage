package recordengine

// LogMergeConfig tunes horizontal log compaction. Zero values preserve the ordinary layout.
type LogMergeConfig struct {
	// Small applies to input runs of at most 64 MiB of stored columns.
	Small LogMergeTier
	// Large applies to bigger input runs.
	Large LogMergeTier
}

// LogMergeTier sets independent physical layout targets within the existing merge safety ceiling.
type LogMergeTier struct {
	// OutputBytes is a soft stored-byte target. A run may exceed it to keep reducing.
	OutputBytes int64
	// BodyChunkBytes limits raw body bytes per physical chunk. Zero keeps the ordinary layout.
	BodyChunkBytes int
	// BodyBloom selects the per-chunk body index. The whole-part filter is independent.
	BodyBloom BodyBloomMode
	// BloomBudgetPercent is the on-disk budget for paged body filters and their directory.
	// Zero uses 6 percent.
	BloomBudgetPercent int
	// BloomFalsePositiveRate sizes new body chunk filters. Zero uses 1 percent.
	BloomFalsePositiveRate float64
}

// BodyBloomMode selects the body index that a horizontal log merge writes.
type BodyBloomMode uint8

const (
	// BodyBloomLegacy writes the original bounded granule sidecar.
	BodyBloomLegacy BodyBloomMode = iota
	// BodyBloomPartOnly writes only the whole-part body filter.
	BodyBloomPartOnly
	// BodyBloomPaged streams chunk filters to a range-readable sidecar.
	BodyBloomPaged
)

func (e *Engine) logMergeTier(src []*part) LogMergeTier {
	if e.cfg.Signal != "log" || e.cfg.SideStore != nil {
		return LogMergeTier{}
	}
	if partsBytes(src) <= 64<<20 {
		return e.cfg.LogMerge.Small
	}
	return e.cfg.LogMerge.Large
}

func (e *Engine) horizontalPartTarget(src []*part, ceiling int64) int64 {
	target := e.logMergeTier(src).OutputBytes
	if target <= 0 || len(src) < 2 {
		return ceiling
	}
	// Use the target only when rewriting approximately the same stored bytes
	// could still reduce the input count. Retain the existing output trial.
	if n := partsBytes(src); n > 0 && (n-1)/target+1 >= int64(len(src)) {
		return ceiling
	}
	if ceiling > 0 {
		return min(target, ceiling)
	}
	return target
}
