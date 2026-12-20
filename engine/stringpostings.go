package engine

import (
	"github.com/oteldb/storage/index/postings"
	"github.com/oteldb/storage/index/symbols"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func (h *head) stringPostings(nameID uint32, matcher fetch.Matcher) (postings.Postings, bool) {
	// Text equality can match typed values too; only an all-string label can skip the value scan.
	if _, mixed := h.nonStringLabels[nameID]; mixed {
		return nil, false
	}
	values := matcher.StringValues
	if matcher.Spec != nil {
		values = [][]byte{[]byte(matcher.Spec.Value)}
	}
	if len(values) == 0 {
		return nil, false
	}
	var scratch [256]byte
	var its []postings.Postings
	for _, text := range values {
		value := signal.StringValue(text)
		if !matcher.Match(value) {
			continue
		}
		encoded := signal.AppendValue(scratch[:0], value)
		if valueID, ok := h.sym.Lookup(encoded); ok {
			its = append(its, h.post.Get(nameID, uint32(valueID)))
		}
	}
	return postings.Merge(its...), true
}

type headPostingPlan struct {
	anchor        int
	references    int
	residualBytes int64
}

// Exact string matchers reuse borrowed posting lists. Residual string predicates
// seek only within that intersection and need scratch for at most two unions at a time.
func (h *head) matcherWorkspace(matchers []fetch.Matcher) int64 {
	var workspace int64
	perRef := buildbudget.Mul(int64(len(matchers))+1, 256)
	for owner := h; owner != nil; owner = owner.frozen {
		plan := owner.planHeadPostings(matchers)
		workspace = buildbudget.Add(workspace, buildbudget.Mul(int64(plan.references), perRef))
		workspace = buildbudget.Add(workspace, plan.residualBytes)
		if len(owner.encodedRefs) != 0 {
			workspace = buildbudget.Add(workspace, buildbudget.Mul(int64(len(owner.encodedRefs)), 64))
			workspace = buildbudget.Add(workspace, buildbudget.Mul(int64(owner.maxEncodedDescriptor), 128))
		}
	}
	return workspace
}

func (h *head) planHeadPostings(matchers []fetch.Matcher) headPostingPlan {
	all := headPostingPlan{anchor: -1, references: h.series.Len() - len(h.encodedRefs)}
	if all.references == 0 {
		return all
	}
	plan := all
	for i, m := range matchers {
		name, ok := h.sym.Lookup(m.Name)
		if !ok {
			if !m.Match(signal.EmptyValue()) {
				return headPostingPlan{anchor: i}
			}
			continue
		}
		// Typed values can allocate when they are decoded or rendered for Match.
		// Keep their existing workspace estimate.
		if _, mixed := h.nonStringLabels[uint32(name)]; mixed {
			return all
		}
		_, count, exact := h.exactStringPosting(name, m)
		if exact {
			if count == 0 {
				return headPostingPlan{anchor: i}
			}
			if plan.anchor < 0 || count < plan.references {
				plan.anchor = i
				plan.references = count
			}
			continue
		}
		plan.residualBytes = max(plan.residualBytes, h.residualPostingBytes(uint32(name), m))
	}
	if plan.anchor < 0 {
		return all
	}
	return plan
}

// residualPostingBytes covers iterator slices, seek heaps and the largest temporary
// key when probing a finite set. Every iterator borrows its postings.
func (h *head) residualPostingBytes(nameID uint32, m fetch.Matcher) int64 {
	values := int64(h.post.ValueCount(nameID))
	selected := values
	var textBytes int
	switch {
	case m.Spec != nil:
		selected, textBytes = min(selected, 1), len(m.Spec.Value)
	case len(m.StringValues) > 0:
		selected = min(selected, int64(len(m.StringValues)))
		for _, value := range m.StringValues {
			textBytes = max(textBytes, len(value))
		}
	}
	if m.Match(signal.EmptyValue()) {
		selected += values
	}
	return buildbudget.Add(buildbudget.Mul(selected+2, 256), buildbudget.Mul(int64(textBytes), 4))
}

// exactStringPosting recognizes an equality whose posting can bound the local
// candidate set. Its caller has checked that the label is string-valued.
func (h *head) exactStringPosting(name symbols.ID, m fetch.Matcher) (value symbols.ID, count int, exact bool) {
	if m.Spec == nil || len(m.Spec.Value) > 128 || m.Match(signal.EmptyValue()) {
		return 0, 0, false
	}
	var scratch [256]byte
	encoded := signal.AppendValue(scratch[:0], signal.StringValue([]byte(m.Spec.Value)))
	value, ok := h.sym.Lookup(encoded)
	if !ok {
		return 0, 0, true
	}
	return value, h.post.PostingCount(uint32(name), uint32(value)), true
}

func (h *head) resolvePositivePostings(matchers []fetch.Matcher, plan headPostingPlan) []signal.SeriesID {
	if plan.references == 0 {
		return nil
	}
	positive := make([]postings.Postings, 1, len(matchers))
	residual := make([]int, 0, len(matchers)-1)
	for i, m := range matchers {
		name, ok := h.sym.Lookup(m.Name)
		if !ok {
			// The planner has already checked that absence satisfies this matcher.
			continue
		}
		value, _, exact := h.exactStringPosting(name, m)
		if !exact {
			residual = append(residual, i)
			continue
		}
		if !m.Match(signal.StringValue([]byte(m.Spec.Value))) {
			return nil
		}
		it := h.post.Get(uint32(name), uint32(value))
		if i == plan.anchor {
			positive[0] = it
		} else {
			positive = append(positive, it)
		}
	}
	refs := drain(postings.Intersect(positive...))
	for _, i := range residual {
		if len(refs) == 0 {
			break
		}
		refs = h.filterHeadPostings(refs, matchers[i])
	}
	return h.canonicalIDs(refs)
}

func (h *head) filterHeadPostings(refs []signal.SeriesID, matcher fetch.Matcher) []signal.SeriesID {
	name, _ := h.sym.Lookup(matcher.Name)
	matches, ok := h.stringPostings(uint32(name), matcher)
	if !ok {
		matches = h.selectLabelPostings(uint32(name), matcher.Match)
	}
	var present postings.Postings
	if matcher.Match(signal.EmptyValue()) {
		present = h.post.ForName(uint32(name))
	}
	out := refs[:0]
	for _, ref := range refs {
		matched := matches.Seek(ref) && matches.At() == ref
		if matched || present != nil && (!present.Seek(ref) || present.At() != ref) {
			out = append(out, ref)
		}
	}
	return out
}
