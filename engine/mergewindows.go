package engine

import (
	"container/heap"
	"context"
	"math"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/timebucket"
)

const (
	mergeSeriesWindow = 512
	mergeSmallSeries  = 8 * mergeSeriesWindow
)

func windowedMergeInputs(parts []*part, tiers []DownsampleTier) bool {
	for _, p := range parts {
		if activeTiers(p.rollup) || activeTiers(tiers) && !p.rollupKnown {
			return false
		}
		for _, t := range tiers {
			if t.Interval > 0 && p.minTime < math.MinInt64+t.Interval-1 {
				return false
			}
		}
	}
	// Nested intervals and aligned cutoffs keep the last bucket of one tier
	// disjoint from the first bucket of the next, in output timestamp order.
	for _, a := range tiers {
		if a.Interval <= 0 {
			continue
		}
		if a.Before%a.Interval != 0 {
			return false
		}
		for _, b := range tiers {
			if b.Interval > 0 && a.Interval > b.Interval && a.Interval%b.Interval != 0 {
				return false
			}
		}
	}
	return true
}

func largeMergeSeries(ranges []rowRange) bool {
	var rows int
	for _, r := range ranges {
		rows += r.end - r.start
		if rows > mergeSmallSeries {
			return true
		}
	}
	return false
}

type mergeWindowSource struct {
	buf    rangeBuf
	row    rowRange
	at     int
	ts     []int64
	values []float64
	sf     []float64
}

func (s *mergeWindowSource) advance(stream *partStream) error {
	s.at++
	if s.at < len(s.ts) || s.row.start == s.row.end {
		return nil
	}
	end := min(s.row.start+mergeSeriesWindow, s.row.end)
	ts, values, sf, err := stream.decodeRange(rowRange{start: s.row.start, end: end}, &s.buf)
	if err != nil {
		return err
	}
	s.ts, s.values, s.sf, s.at, s.row.start = ts, values, sf, 0, end
	return nil
}

type mergeSampleHeap struct {
	sources []mergeWindowSource
	order   []int
}

func (h *mergeSampleHeap) Len() int      { return len(h.order) }
func (h *mergeSampleHeap) Swap(i, j int) { h.order[i], h.order[j] = h.order[j], h.order[i] }
func (h *mergeSampleHeap) Less(i, j int) bool {
	a, b := h.order[i], h.order[j]
	x, y := &h.sources[a], &h.sources[b]
	return x.ts[x.at] < y.ts[y.at] || x.ts[x.at] == y.ts[y.at] && a < b
}
func (h *mergeSampleHeap) Push(v any) { h.order = append(h.order, v.(int)) }
func (h *mergeSampleHeap) Pop() any {
	i := len(h.order) - 1
	v := h.order[i]
	h.order = h.order[:i]
	return v
}

func (h *mergeSampleHeap) next(streams []*partStream) (int64, float64, float64, error) {
	first := &h.sources[h.order[0]]
	ts := first.ts[first.at]
	var value, weight float64
	// Consume ties even across windows. Later sources and later rows in a source win.
	for h.Len() != 0 {
		i := h.order[0]
		s := &h.sources[i]
		next := s.ts[s.at]
		if next != ts {
			if next < ts {
				return 0, 0, 0, errors.New("engine: unsorted metric merge input")
			}
			break
		}
		value, weight = s.values[s.at], 1
		if s.sf != nil {
			weight = s.sf[s.at]
		}
		if err := s.advance(streams[i]); err != nil {
			return 0, 0, 0, err
		}
		if s.at == len(s.ts) {
			heap.Pop(h)
		} else {
			heap.Fix(h, 0)
		}
	}
	return ts, value, weight, nil
}

// mergeSeriesWindows uses one decoded window per input for raw series.
type mergeSeriesWindows struct {
	heap    mergeSampleHeap
	ts      []int64
	vals    []float64
	sf      []float64
	covered int64
}

func (m *mergeSeriesWindows) merge(ctx context.Context, streams []*partStream, ranges []rowRange,
	start, covered int64, tiers []DownsampleTier, emit func([]int64, []float64, []float64, int64) error,
) error {
	if err := m.reset(streams, ranges); err != nil {
		return err
	}
	m.covered = math.MinInt64
	active := slices.DeleteFunc(slices.Clone(tiers), func(t DownsampleTier) bool { return t.Interval <= 0 })
	slices.SortStableFunc(active, widestFirst)
	var rollup windowRollup
	for samples := 0; m.heap.Len() != 0; samples++ {
		if samples%mergeSeriesWindow == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		ts, value, weight, err := m.heap.next(streams)
		if err != nil {
			return err
		}
		if ts < start {
			continue
		}
		if err := rollup.add(m, active, ts, value, weight, emit); err != nil {
			return err
		}
	}
	if err := rollup.flush(m, emit); err != nil {
		return err
	}
	if len(m.ts) != 0 {
		return emit(m.ts, m.vals, m.sf, max(covered, m.covered))
	}
	return nil
}

func (m *mergeSeriesWindows) reset(streams []*partStream, ranges []rowRange) error {
	if m.heap.sources == nil {
		m.heap.sources = make([]mergeWindowSource, len(streams))
		m.heap.order = make([]int, 0, len(streams))
		m.ts, m.vals = make([]int64, 0, mergeSeriesWindow), make([]float64, 0, mergeSeriesWindow)
	}
	m.heap.order, m.ts, m.vals, m.sf = m.heap.order[:0], m.ts[:0], m.vals[:0], m.sf[:0]
	for i, r := range ranges {
		s := &m.heap.sources[i]
		s.row, s.ts, s.values, s.sf, s.at = r, nil, nil, nil, -1
		if r.start == r.end {
			continue
		}
		if err := s.advance(streams[i]); err != nil {
			return err
		}
		m.heap.order = append(m.heap.order, i)
	}
	heap.Init(&m.heap)
	return nil
}

type windowRollup struct {
	bucket bucketAcc
	key    rollupBucketKey
}

func (r *windowRollup) add(m *mergeSeriesWindows, active []DownsampleTier, ts int64, value, weight float64,
	emit func([]int64, []float64, []float64, int64) error,
) error {
	tier, rolls := pickTier(active, ts)
	if !rolls {
		if err := r.flush(m, emit); err != nil {
			return err
		}
		return m.add(ts, value, weight, ts, emit)
	}
	next := rollupBucketKey{interval: tier.Interval, start: alignDown(ts, tier.Interval)}
	if r.key != next {
		if err := r.flush(m, emit); err != nil {
			return err
		}
		r.key, r.bucket.agg = next, tier.Agg
	}
	r.bucket.add(ts, value, weight)
	return nil
}

func (r *windowRollup) flush(m *mergeSeriesWindows, emit func([]int64, []float64, []float64, int64) error) error {
	if r.bucket.n == 0 {
		return nil
	}
	t, value, weight := r.bucket.result(r.key.start)
	err := m.add(t, value, weight, r.bucket.lastTs, emit)
	r.bucket = bucketAcc{}
	return err
}

func (m *mergeSeriesWindows) add(ts int64, value, weight float64, covered int64,
	emit func([]int64, []float64, []float64, int64) error,
) error {
	n := len(m.ts)
	if n != 0 && (n == cap(m.ts) || timebucket.Of(m.ts[0], timebucket.Top()) != timebucket.Of(ts, timebucket.Top())) {
		if err := emit(m.ts, m.vals, m.sf, m.covered); err != nil {
			return err
		}
		m.ts, m.vals, m.sf = m.ts[:0], m.vals[:0], m.sf[:0]
		m.covered = math.MinInt64
	}
	m.ts = append(m.ts, ts)
	m.vals = append(m.vals, value)
	m.sf = appendWeight(m.sf, weight, len(m.ts), cap(m.ts))
	m.covered = max(m.covered, covered)
	return nil
}
