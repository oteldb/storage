package recordengine

import (
	"cmp"
	"container/heap"
	"slices"
)

// A top-N fetch visits immutable parts in timestamp order and maintains a cutoff from their
// timestamps before opening payload columns. Whole parts strictly beyond the cutoff can be
// skipped. Parts touching it still contribute ties. The timestamp-only pass applies to
// unfiltered requests, where every in-window row is eligible.

// orderPartsForLimit sorts the plan's live parts so the rows a top-N request wants come first:
// descending by maxTime when reverse (newest first), ascending by minTime otherwise. Ties break on
// the opposite bound, then on prefix, so the order is deterministic.
func (p *fetchPlan) orderPartsForLimit(reverse bool) {
	slices.SortFunc(p.liveParts, func(a, b *part) int {
		leadA, leadB := a.minTime, b.minTime
		tailA, tailB := a.maxTime, b.maxTime
		if reverse {
			leadA, leadB = b.maxTime, a.maxTime
			tailA, tailB = b.minTime, a.minTime
		}
		if c := cmp.Compare(leadA, leadB); c != 0 {
			return c
		}
		if c := cmp.Compare(tailA, tailB); c != 0 {
			return c
		}
		return cmp.Compare(len(a.prefix), len(b.prefix))
	})
}

// beyondWatermark reports whether part's whole time range lies strictly past the watermark, so it
// cannot hold a row the top-N wants.
func beyondWatermark(pt *part, watermark int64, reverse bool) bool {
	if reverse {
		return pt.maxTime < watermark
	}

	return pt.minTime > watermark
}

// tsHeap keeps the limit best timestamps seen, with the *worst* of them at the root so a new
// candidate is compared and swapped in O(log limit). "Best" is newest when reverse, else oldest.
type tsHeap struct {
	ts      []int64
	limit   int
	reverse bool
}

func (h *tsHeap) Len() int           { return len(h.ts) }
func (h *tsHeap) Less(i, j int) bool { return h.better(h.ts[j], h.ts[i]) } // worst at the root
func (h *tsHeap) Swap(i, j int)      { h.ts[i], h.ts[j] = h.ts[j], h.ts[i] }
func (h *tsHeap) Push(x any)         { v, _ := x.(int64); h.ts = append(h.ts, v) }
func (h *tsHeap) Pop() any           { v := h.ts[len(h.ts)-1]; h.ts = h.ts[:len(h.ts)-1]; return v }

// add offers each timestamp to the heap, keeping the limit best seen so far. Cost is
// O(len(ts) · log limit) with no allocation.
func (h *tsHeap) add(ts []int64) {
	if h.limit <= 0 {
		return
	}

	for _, t := range ts {
		switch {
		case len(h.ts) < h.limit:
			// Below capacity the heap invariant is not needed yet (nothing is evicted), so append and
			// establish it once, on the row that fills it — this also avoids heap.Push's boxing.
			h.ts = append(h.ts, t)
			if len(h.ts) == h.limit {
				heap.Init(h)
			}
		case h.better(t, h.ts[0]):
			h.ts[0] = t
			heap.Fix(h, 0)
		}
	}
}

// watermark returns the limit-th newest (reverse) or oldest timestamp collected so far, and whether
// that many rows exist.
func (h *tsHeap) watermark() (int64, bool) {
	if h.limit <= 0 || len(h.ts) < h.limit {
		return 0, false
	}

	return h.ts[0], true
}

// better reports whether a ranks ahead of b for this request's direction.
func (h *tsHeap) better(a, b int64) bool {
	if h.reverse {
		return a > b
	}

	return a < b
}
