package cluster

import (
	"encoding/binary"
	"net/http"
	"net/url"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/query/fetch"
)

func remoteFetchRequest(r fetch.Request) FetchRequest {
	out := FetchRequest{
		Signal: r.Signal, Tenant: string(r.Tenant), Start: r.Start, End: r.End,
		Equal:             fetch.EqualitySpecs(r.Matchers),
		StringMatchers:    fetch.StringSpecs(r.Matchers),
		Conditions:        ConditionHints(r.Conditions, r.AllConditions),
		BloomHints:        slices.Clone(r.BloomHints),
		RequiredLogLabels: r.RequiredLogLabels,
	}
	if r.AllConditions {
		for _, c := range r.Conditions {
			if c.Text != nil {
				out.TextConditions = append(out.TextConditions, TextCondition{Column: c.Column, Text: *c.Text})
			}
			if len(c.Tokens) > 0 {
				out.BloomHints = append(out.BloomHints, fetch.BloomHint{Column: c.Column, Tokens: c.Tokens})
			}
		}
	}
	if projectionPreservesConditions(r) {
		out.Projection = r.Projection
	}
	if projectionAllowsLogBody(r) {
		out.logBodyProjectionLabels = r.LogBodyProjectionLabels
	}
	// Equality hints on conditions are necessary predicates, not equivalent predicates. Limiting
	// their superset before the requester's recheck could discard rows that satisfy the full test.
	if len(out.Equal) == len(r.Matchers) && len(r.Conditions) == 0 && len(out.BloomHints) == 0 && r.SecondPass == nil && r.Limit > 0 {
		out.Limit, out.Reverse = r.Limit, r.Reverse
	}

	return out
}

func logBodyProjectionLabels(header http.Header) []string {
	values := header.Values(logBodyProjectionHeader)
	if len(values) == 0 {
		return nil
	}
	labels := make([]string, 0, len(values))
	for _, v := range values {
		label, err := url.PathUnescape(v)
		if err != nil || label == "" {
			return nil
		}
		labels = append(labels, label)
	}
	return labels
}

func projectionAllowsLogBody(r fetch.Request) bool {
	if len(r.LogBodyProjectionLabels) == 0 || len(r.Projection) != 0 || r.Limit > 0 || r.SecondPass != nil {
		return false
	}
	for _, c := range r.Conditions {
		if !c.PhysicalColumn || c.Column != "body" {
			return false
		}
	}
	return true
}

func projectionPreservesConditions(r fetch.Request) bool {
	if r.SecondPass != nil {
		return false
	}
	for _, condition := range r.Conditions {
		if condition.Column == "" || !condition.PhysicalColumn || !slices.Contains(r.Projection, condition.Column) {
			return false
		}
	}
	return true
}

func (r FetchRequest) appendOptions(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(r.Projection)))
	for _, name := range r.Projection {
		dst = appendString(dst, name)
	}
	dst = binary.AppendUvarint(dst, uint64(max(r.Limit, 0)))
	if r.Reverse {
		return append(dst, 1)
	}

	return append(dst, 0)
}

func takeFetchOptions(data []byte, r *FetchRequest) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	n, m := binary.Uvarint(data)
	if m <= 0 || n > uint64(len(data)-m) {
		return nil, errors.New("cluster: malformed projection count")
	}
	data = data[m:]
	columns := data
	for range n {
		length, size := binary.Uvarint(data)
		if size <= 0 || length > uint64(len(data)-size) {
			return nil, errors.New("cluster: malformed projection column")
		}
		data = data[size+int(length):]
	}
	limit, m := binary.Uvarint(data)
	if m <= 0 || limit > uint64(int(^uint(0)>>1)) {
		return nil, errors.New("cluster: malformed fetch limit")
	}
	data = data[m:]
	if len(data) == 0 || data[0] > 1 {
		return nil, errors.New("cluster: malformed fetch direction")
	}
	// Validate the complete extension before allocating its projection metadata.
	if n > 0 {
		r.Projection = make([]string, 0, n)
		for range n {
			name, rest, _ := takeString(columns)
			r.Projection = append(r.Projection, name)
			columns = rest
		}
	}
	r.Limit, r.Reverse = int(limit), limit > 0 && data[0] == 1

	return data[1:], nil
}
