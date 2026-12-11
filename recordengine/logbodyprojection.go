package recordengine

import (
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

const logBodyColumn = "body"

var logBodyColumns = []string{logBodyColumn}

func (p *fetchPlan) resolveColumns(r fetch.Request) {
	if p.canProjectLogBody(r) {
		p.logBodyOnly = true
		r.Projection = logBodyColumns
	}
	p.sel = selectColumns(p.e.cfg.Schema, r)
	if p.limit > 0 || p.memory != nil {
		p.seedCells = make([]int64, len(p.sel.bytes))
	}
}

// Verify the same parts and head the fetch will read, while engine state is held.
func (p *fetchPlan) canProjectLogBody(r fetch.Request) bool {
	if r.Signal != signal.Log || len(r.LogBodyProjectionLabels) == 0 ||
		len(r.Projection) != 0 || r.Limit > 0 || r.SecondPass != nil {
		return false
	}
	for _, c := range r.Conditions {
		if c.Column != logBodyColumn {
			return false
		}
	}
	for _, id := range p.sortedIDs {
		if overlapsLogWindow(p.e.head.records[id], r.Start, r.End) ||
			overlapsLogWindow(p.e.flushing[id], r.Start, r.End) {
			return false
		}
	}

	required := make(map[string]struct{}, len(r.LogBodyProjectionLabels))
	var scratch [128]byte
	for _, label := range r.LogBodyProjectionLabels {
		token := string(appendLogLabelToken(scratch[:0], label))
		switch token {
		case "", "level", "detected_level", "trace_id", "span_id":
			return false
		}
		required[token] = struct{}{}
	}
	for _, part := range p.liveParts {
		keys, complete := part.logRecordKeys()
		if !complete {
			return false
		}
		for _, raw := range keys {
			if _, ok := required[string(appendLogLabelToken(scratch[:0], string(raw)))]; ok {
				return false
			}
		}
	}
	return true
}

func overlapsLogWindow(c *recordCols, lo, hi int64) bool {
	return c != nil && c.len() > 0 && c.tsMin <= hi && lo <= c.tsMax
}
