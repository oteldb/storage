// Package mergeplan coordinates bounded searches and batches of immutable-part compactions.
package mergeplan

import "iter"

const fineBurst = 3

// Planner gives wider tiers turns while favoring the finest tier. Its zero value is ready to use.
// The caller serializes planning and reports successful, reducing publications.
type Planner struct {
	finePublished int
	lastPromotion int
}

// Promotions yields wider tier indices in rotation order when a promotion is due or a spare
// slot is available. Inspecting the order and declining a candidate leave the turn owed.
func (p *Planner) Promotions(tiers int, spare bool) iter.Seq[int] {
	return func(yield func(int) bool) {
		if p.finePublished < fineBurst && !spare {
			return
		}
		for i := range tiers - 1 {
			if !yield(1 + (p.lastPromotion+i)%(tiers-1)) {
				return
			}
		}
	}
}

// Published counts an ordinary reduction at the tier required by its actual input span.
func (p *Planner) Published(tier int) {
	if tier == 0 {
		p.finePublished = min(p.finePublished+1, fineBurst)
		return
	}
	p.finePublished = 0
	p.lastPromotion = tier
}
