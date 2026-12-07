package recordengine

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/oteldb/storage/internal/timebucket"
)

func mergeTier(parts []*part) int {
	level, _ := timebucket.Finest(spanOf(parts))
	return slices.Index(mergeLadder, level)
}

var mergeTierNames = [...]string{"1h", "6h", "24h"}

type mergeSchedule struct {
	tier    int
	trigger string
}

func (s mergeSchedule) observe(ctx context.Context, e *Engine, outcome string) {
	if s.tier >= 0 {
		e.cfg.Obs.Merge.RecordScheduling(ctx, e.cfg.Signal, mergeTierNames[s.tier], s.trigger, outcome)
	}
}

func (s mergeSchedule) traceAttributes(attrs []attribute.KeyValue) []attribute.KeyValue {
	if s.tier < 0 {
		return attrs
	}
	return append(attrs,
		attribute.String("storage.merge.tier", mergeTierNames[s.tier]),
		attribute.String("storage.merge.trigger", s.trigger),
	)
}

// admitPromotion tries genuinely wider runs. Narrow runs are also eligible in old, wider buckets
// but do not serve promotion debt. The full snapshot supplies the newest bucket after claims.
func (e *Engine) admitPromotion(
	ctx context.Context, src, full []*part, opts MergeOptions, capBytes int64, profile mergeProfile, spare bool,
) (recordMergeJob, error) {
	trigger := "due"
	if spare {
		trigger = "spare"
	}
	for tier := range e.mergePlanner.Promotions(len(mergeLadder), spare) {
		expected := e.expectedMergeOutputs(opts, profile, capBytes)
		level := mergeLadder[tier]
		newest := newestBucket(full, level)
		previous := mergeLadder[tier-1]
		outputs := func(run []*part) int {
			lo, hi := spanOf(run)
			// Leave required retention in its own scheduling path.
			if timebucket.Fits(lo, hi, previous) || opts.RetainFrom > 0 && lo < opts.RetainFrom {
				return len(run)
			}
			if expected != nil {
				return expected(run)
			}
			return 1
		}
		idle := int(e.idleMerges.Load())
		selectRun := func(width int) []*part {
			return selectLadderLevel(src, level, newest, capBytes, idle, width, outputs)
		}
		selected := selectRun(maxTierParts)
		if len(selected) == 0 {
			mergeSchedule{tier: tier, trigger: trigger}.observe(ctx, e, "no_candidate")
			// A spare-slot scan cannot see parts already claimed by the first job.
			if !spare {
				e.clearPromotionWait(ctx, tier)
			}
			continue
		}
		e.notePromotionWait(ctx, tier)
		job, err := e.admitFittingMergeJob(ctx, selected, opts, capBytes, minInt64, spare, trigger, selectRun)
		if job.grant != nil || err != nil {
			return job, err
		}
	}
	return recordMergeJob{}, nil
}

func (e *Engine) recordPromotionProgress(ctx context.Context, job *recordMergeJob, outputs int) {
	if job.schedule.tier >= 0 && outputs < len(job.parts) {
		e.mergePlanner.Published(job.schedule.tier)
		job.schedule.observe(ctx, e, "published")
	}
}

func (e *Engine) notePromotionWait(ctx context.Context, tier int) {
	if e.promotionSince[tier].IsZero() {
		e.promotionSince[tier] = e.now()
		e.cfg.Obs.Merge.RecordPromotionPendingSince(ctx, e.cfg.Signal, mergeTierNames[tier], e.promotionSince[tier])
	}
}

func (e *Engine) clearPromotionWait(ctx context.Context, tier int) {
	if !e.promotionSince[tier].IsZero() {
		e.promotionSince[tier] = time.Time{}
		e.cfg.Obs.Merge.RecordPromotionPendingSince(ctx, e.cfg.Signal, mergeTierNames[tier], time.Time{})
	}
}

func (e *Engine) clearPromotionWaits(ctx context.Context) {
	for tier := 1; tier < len(e.promotionSince); tier++ {
		e.clearPromotionWait(ctx, tier)
	}
}

func (e *Engine) recordPromotionStart(ctx context.Context, schedule mergeSchedule) {
	tier := schedule.tier
	if tier <= 0 || e.promotionSince[tier].IsZero() {
		return
	}
	e.cfg.Obs.Merge.RecordPromotionWait(ctx, e.cfg.Signal, mergeTierNames[tier], e.now().Sub(e.promotionSince[tier]))
	e.clearPromotionWait(ctx, tier)
}
