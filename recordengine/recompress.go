package recordengine

import (
	"slices"

	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/retention"
	"github.com/oteldb/storage/internal/timebucket"
)

func (e *Engine) selectMergeParts(src []*part, opts MergeOptions, capBytes int64) []*part {
	return e.selectMergePartsProfile(src, e.retentionOptions(opts), capBytes, e.mergeProfile(), maxTierParts)
}

func (e *Engine) selectMergePartsProfile(src []*part, opts MergeOptions, capBytes int64, profile mergeProfile, maxRun int) []*part {
	idle := int(e.idleMerges.Load())
	if opts.Force {
		idle = mergeIdleRounds
	}
	due := func(p *part) bool {
		return retentionForces(p, opts.RetainFrom) && retention.Due(p.retentionAt, opts.retentionNow)
	}
	sealedForRetention := func(p *part) bool {
		return sealed(p, capBytes) || (!opts.retentionNow.IsZero() && !due(p))
	}
	if selected := timebucket.Forced(src, partSpan, (*part).sizeBytes, due, sealedForRetention,
		capBytes, maxTierParts); len(selected) > 0 {
		return selected
	}
	expected := e.expectedMergeOutputs(opts, profile, capBytes)
	if maxRun >= minTierParts {
		if selected := selectLadderGroupMax(src, capBytes, idle, maxRun, expected); len(selected) > 0 {
			return selected
		}
	}
	if selected := selectStraddlers(src, capBytes); len(selected) > 0 {
		return selected
	}
	return timebucket.Forced(src, partSpan, (*part).sizeBytes, e.compressionForces,
		// Balanced compaction already had its turn; do not fill a compression-only rewrite with cold neighbors.
		func(*part) bool { return true }, capBytes, maxTierParts)
}

func (e *Engine) expectedMergeOutputs(opts MergeOptions, profile mergeProfile, capBytes int64) func([]*part) int {
	if e.mergeFeedback.empty() {
		return nil
	}
	return func(run []*part) int {
		// A useful transformation may still be bundled with a ladder merge.
		if opts.RetainFrom > 0 && slices.ContainsFunc(run, func(p *part) bool { return retentionForces(p, opts.RetainFrom) }) {
			return 1
		}
		return e.mergeFeedback.plan(run, profile, capBytes, opts.Background && !opts.Force)
	}
}

func (e *Engine) speculativeMergeBackoff(opts MergeOptions, capBytes int64) bool {
	return opts.Background && !opts.Force && e.mergeFeedback.backedOff(e.mergeProfile(), capBytes)
}

func (e *Engine) compressionForces(p *part) bool {
	algorithm, level := e.cfg.MergeCompression, e.cfg.MergeCompressionLevel
	if algorithm == compress.AlgorithmNone {
		return false
	}

	columns := p.reader.Manifest().Columns
	for i := range columns {
		c := &columns[i]
		if c.Const {
			continue
		}
		if c.Compress != algorithm || (algorithm == compress.AlgorithmZSTD && zstdLevel(c.Level) < zstdLevel(level)) {
			return true
		}
	}

	return false
}

func zstdLevel(level compress.Level) compress.Level {
	if level == compress.LevelDefault {
		return 3
	}
	return level
}
