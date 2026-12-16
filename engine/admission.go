package engine

import (
	"math"

	"github.com/oteldb/storage/signal"
)

// SampleBytes is the in-flight memory charged per buffered sample: an int64 timestamp plus a
// float64 value. It is the unit for the head's byte accounting and for callers sizing a batch
// against a rate budget. It deliberately ignores per-series index overhead (a small, amortized
// constant), so it measures the dominant, sample-proportional cost of the unflushed head.
const SampleBytes = 16

// AppendLimits are the per-call admission limits the head enforces while buffering a batch. The
// zero value imposes no limit. They are passed per [Engine.AppendBatch] call (not stored on the
// engine) so a consumer's hot-reloaded tenant policy takes effect on the next write. The engine
// stays policy-agnostic — it sees only these numbers, never a tenant or a [tenant.Policy].
type AppendLimits struct {
	// MinTimestamp is the inclusive timestamp floor when EnforceMinTimestamp is true.
	MinTimestamp int64
	// EnforceMinTimestamp enables the floor, including zero or negative timestamps.
	EnforceMinTimestamp bool
	// MaxSeries caps the number of distinct series buffered in the head. A sample that would
	// register a new series once the head already holds MaxSeries is rejected (cardinality
	// backpressure); samples for already-known series are unaffected. 0 ⇒ unlimited.
	MaxSeries int64
	// MaxSeriesSoft, when 0 < MaxSeriesSoft <= MaxSeries together with a non-nil Overflow, is the
	// soft cardinality budget: a *new* series arriving once the head holds at least MaxSeriesSoft is
	// routed (via Overflow) to an overflow series instead of being registered, until MaxSeries is
	// reached (then it is rejected). 0 ⇒ no soft budget (a hard reject at MaxSeries).
	MaxSeriesSoft int64
	// Overflow, when non-nil, builds the overflow series identity for a new series that crosses the
	// soft budget (the caller supplies it so the head stays signal-agnostic — e.g. metrics map to
	// {__name__, __overflow__}). The overflow series itself is exempt from the cap. nil ⇒ no
	// overflow routing.
	Overflow func(s signal.Series) signal.Series
	// MaxInFlightBytes caps the head's buffered sample bytes ([SampleBytes] each). A sample
	// arriving while the head is at or over the cap is rejected (memory backpressure) until a
	// flush drains the head. 0 ⇒ unlimited.
	MaxInFlightBytes int64

	// CounterStarts optionally gives each sample's known cumulative counter start time.
	// Zero leaves the sample unchanged. A confirmed restart adds a zero before the input sample.
	CounterStarts   []int64
	counterStart    int64
	resolveOverflow func(signal.Series) (signal.SeriesID, error)
}

func (l *AppendLimits) overflowID(s signal.Series) (signal.SeriesID, error) {
	if l.resolveOverflow != nil {
		return l.resolveOverflow(s)
	}
	return s.Hash(), nil
}

func (l *AppendLimits) selectCounterStart(i int) {
	if len(l.CounterStarts) != 0 {
		l.counterStart = l.CounterStarts[i]
	}
}

func (l *AppendLimits) restartZero(ts int64, value float64, newest int64, seen bool) int64 {
	start := l.counterStart
	if start > 0 && start < ts && seen && start > newest && value >= 0 && value <= math.MaxFloat64 &&
		(!l.EnforceMinTimestamp || start >= l.MinTimestamp) {
		return start
	}
	return 0
}

func (l *AppendLimits) hasSampleRoom(used, zero int64) bool {
	if l.MaxInFlightBytes <= 0 {
		return true
	}
	if zero != 0 {
		return used < l.MaxInFlightBytes-SampleBytes
	}
	return used < l.MaxInFlightBytes
}

// AppendResult reports the disposition of an [Engine.AppendBatch] run: how many samples were
// accepted and how many were rejected, by reason, so the caller can attribute an OTLP
// partial-success precisely.
type AppendResult struct {
	RejectedRetention   int // older than MinTimestamp
	Accepted            int
	RejectedOOO         int // older than the out-of-order window
	RejectedCardinality int // would exceed AppendLimits.MaxSeries (a new series)
	RejectedBytes       int // head at or over AppendLimits.MaxInFlightBytes
	// Overflowed counts samples for new series past the soft budget that were routed to an overflow
	// series instead of being rejected. They are also counted in Accepted (the data is retained).
	Overflowed int
}

// Rejected returns the total number of rejected samples across all reasons.
func (r AppendResult) Rejected() int {
	return r.RejectedOOO + r.RejectedCardinality + r.RejectedBytes + r.RejectedRetention
}

// with returns r with one more sample counted under out.
func (r AppendResult) with(out admitOutcome) AppendResult {
	switch out {
	case admitted:
		r.Accepted++
	case admittedOverflow:
		r.Accepted++
		r.Overflowed++
	case rejectRetention:
		r.RejectedRetention++
	case rejectOOO:
		r.RejectedOOO++
	case rejectCardinality:
		r.RejectedCardinality++
	case rejectBytes:
		r.RejectedBytes++
	}

	return r
}

// admitOutcome is the per-sample decision inside the head.
type admitOutcome uint8

const (
	admitted admitOutcome = iota
	rejectOOO
	rejectRetention
	rejectCardinality
	rejectBytes
	admittedOverflow // a new series past the soft budget routed to an overflow series
)
