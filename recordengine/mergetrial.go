package recordengine

import (
	"context"
	"slices"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"

	"github.com/oteldb/storage/internal/timebucket"
)

var errMergeNoGain = errors.New("recordengine: compaction needs as many outputs as inputs")

type recordMergeTrial struct {
	maxOutputs    int
	rowsTotal     int64
	rowsLeft      int64
	discarded     int64
	rowsPerOutput int64
	diskLimited   bool
	limit         string
}

func (t *recordMergeTrial) start(src []*part) {
	if t != nil {
		t.rowsTotal = partRows(src)
		t.rowsLeft = t.rowsTotal
	}
}

func (t *recordMergeTrial) appended(rows int) {
	if t != nil {
		t.rowsLeft -= int64(rows)
	}
}

func (t *recordMergeTrial) open(sealed int) error {
	if t == nil || sealed < t.maxOutputs {
		return nil
	}
	t.limit = "output_count"
	return errMergeNoGain
}

func (t *recordMergeTrial) beforeFinish(w *recordPartStreamWriter, sealed int) error {
	if t == nil || sealed+1 < t.maxOutputs || t.rowsLeft == 0 {
		return nil
	}
	// The router no longer owns w once Finish starts.
	if !w.buffered {
		t.discarded += w.w.StreamedColumnBytes()
	}
	w.abort()
	t.diskLimited = t.diskLimited || w.diskSealed
	t.limit = "resident"
	if w.diskSealed {
		t.limit = "disk"
	}
	t.rowsPerOutput = (t.rowsTotal - t.rowsLeft) / int64(t.maxOutputs)
	return errMergeNoGain
}

func (t *recordMergeTrial) finished(w *recordPartStreamWriter) {
	if t != nil {
		t.discarded += w.w.StoredColumnBytes()
		t.diskLimited = t.diskLimited || w.diskSealed
	}
}

type recordMergeOutputs struct {
	trial        *recordMergeTrial
	sealed       []sealedPart
	finishing    []string
	eof          bool
	bounded      int
	disk         int
	handoffLimit int64
	handoffBytes int64
}

func (o *recordMergeOutputs) finish(ctx context.Context, w *recordPartStreamWriter) error {
	if err := o.trial.beforeFinish(w, len(o.sealed)); err != nil {
		return err
	}
	// Holding completed metadata while the router is still appending can make it seal
	// otherwise fitting writers early. Hand it off only after the last input row.
	var limit int64
	if o.eof {
		limit = o.handoffLimit - o.handoffBytes
	}
	p, err := w.finish(ctx, limit)
	if err != nil {
		o.finishing = append(o.finishing, w.prefix)
		return err
	}
	o.sealed = append(o.sealed, p)
	o.handoffBytes += p.handoffBytes
	switch {
	case w.diskSealed:
		o.disk++
	case !o.eof:
		o.bounded++
	}
	o.trial.finished(w)
	return nil
}

// written lists the private outputs to delete after a failed attempt.
func (o *recordMergeOutputs) written() []*part {
	out := make([]*part, 0, len(o.sealed)+len(o.finishing))
	for _, p := range o.sealed {
		if p.part != nil {
			p.part.closeReaders()
		}
		out = append(out, &part{prefix: p.prefix})
	}
	for _, prefix := range o.finishing {
		out = append(out, &part{prefix: prefix})
	}
	return out
}

func (e *Engine) requiresReduction(src []*part, start int64) bool {
	lo, hi := spanOf(src)
	if len(src) < 2 || start > lo || !timebucket.Fits(lo, hi, timebucket.Top()) || !mergeSized(src) {
		return false
	}
	// A mixed run must earn the rewrite of its already-compressed inputs. If it cannot reduce
	// the part count, the compression-only fallback can still upgrade the remaining inputs.
	return slices.ContainsFunc(src, func(p *part) bool { return !e.compressionForces(p) })
}

func (e *Engine) rejectMerge(
	ctx context.Context, live, selected []*part, profile mergeProfile, capBytes int64,
	minOutputs int, diskLimited bool, discarded, rowsPerOutput int64,
) {
	e.mu.RLock()
	parked := e.mergeFeedback.observe(live, selected, profile, capBytes, minOutputs, diskLimited, discarded, rowsPerOutput)
	e.mergeFeedback.prune(e.parts)
	e.mu.RUnlock()
	e.nonReducingMerges.Add(1)
	e.cfg.Obs.Merge.NonReducing(ctx, e.cfg.Signal)
	e.cfg.Obs.Merge.Discarded(ctx, e.cfg.Signal, discarded)
	if parked {
		e.cfg.Obs.Merge.RewriteBackoff(ctx, e.cfg.Signal)
		zctx.From(ctx).Info("speculative merge inputs parked after rewrite budget exhausted",
			zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
			zap.Int64("day", timebucket.Of(selected[0].minTime, timebucket.Top())))
	}
	zctx.From(ctx).Debug("merge rejected without part reduction or required transformation",
		zap.String("signal", e.cfg.Signal), zap.String("prefix", e.cfg.Prefix),
		zap.Int("parts_in", len(selected)), zap.Int("min_parts_out", minOutputs),
		zap.Int64("discarded_bytes", discarded), zap.Bool("disk_limited", diskLimited))
}
