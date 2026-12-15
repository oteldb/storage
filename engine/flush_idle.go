package engine

import (
	"context"
	"time"
)

// FlushIfIdle flushes the head, skipping it when another build holds flush ownership.
// A skipped flush returns nil; [Engine.Flush] always waits for ownership.
func (e *Engine) FlushIfIdle(ctx context.Context) error {
	return e.observeFlush(ctx, e.flushIfIdle)
}

func (e *Engine) flushIfIdle(ctx context.Context) (int, int64, error) {
	return e.flushPeriodic(ctx, time.Time{}, true)
}

// FlushPeriodic drains a head started on or before cutoff, or resumes a previously frozen build.
// skipBusy lets standalone maintenance leave an ongoing pressure flush to its current owner.
func (e *Engine) FlushPeriodic(ctx context.Context, cutoff time.Time, skipBusy bool) error {
	return e.observeFlush(ctx, func(ctx context.Context) (int, int64, error) {
		return e.flushPeriodic(ctx, cutoff, skipBusy)
	})
}

func (e *Engine) flushPeriodic(ctx context.Context, cutoff time.Time, skipBusy bool) (int, int64, error) {
	unlock, err := e.admitFlushWorkWith(ctx, skipBusy)
	if unlock == nil {
		return 0, 0, err
	}
	defer unlock()
	if !cutoff.IsZero() {
		e.mu.RLock()
		young := len(e.pressureGenerations) == 0 && e.head.bytes > 0 && e.head.since.After(cutoff)
		e.mu.RUnlock()
		if young {
			return 0, 0, nil
		}
	}
	return e.flushAdmitted(ctx)
}
