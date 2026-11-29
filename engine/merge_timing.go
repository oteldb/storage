package engine

import "time"

const (
	smallMergeMaxInputs  = 4
	smallMergeLowBacklog = 64
	// The timing experiment uses a ten-second flush interval.
	smallMergeDeadline = 10 * time.Second
)

type smallMergeTiming struct {
	flushEpoch uint64
	deadline   time.Time
}

// shouldHoldSmallMerge leaves an ordinary small group available for the next
// locally visible flush. Periodic maintenance can proceed after the deadline
// even when the store receives no more input.
func (e *Engine) shouldHoldSmallMerge(opts MergeOptions, selected, live []*part, capBytes int64) bool {
	if !e.cfg.SeparateSeries || !opts.Background || opts.Force ||
		opts.RetainFrom > 0 || opts.Recompress != nil || len(opts.Precision) != 0 || len(opts.Downsample) != 0 ||
		len(selected) < minMergeParts || len(selected) > smallMergeMaxInputs {
		return false
	}
	if len(live) > smallMergeLowBacklog {
		count := 0
		for _, p := range live {
			if !sealed(p, capBytes) {
				count++
				if count > smallMergeLowBacklog {
					return false
				}
			}
		}
	}
	e.mu.RLock()
	epoch := e.flushedEpoch
	e.mu.RUnlock()
	now := e.now()
	hold := &e.smallMergeTiming
	if hold.deadline.IsZero() {
		hold.flushEpoch, hold.deadline = epoch, now.Add(smallMergeDeadline)
	}
	return hold.flushEpoch == epoch && now.Before(hold.deadline)
}
