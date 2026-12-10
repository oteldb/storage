package engine

import (
	"cmp"
	"slices"

	"github.com/oteldb/storage/internal/mergeplan"
	"github.com/oteldb/storage/internal/timebucket"
	"github.com/oteldb/storage/signal"
)

type pressureSearchSource struct {
	prefix      string
	lo, hi      int64
	first, last signal.SeriesID
	bounded     bool
}

type pressureSearchGroup struct {
	level, start int64
}

type pressureSearchBucket struct {
	inputs  []pressureSearchSource
	cursors map[pressureSearchGroup]*pressureSearchRun
}

type pressureSearchState struct {
	term     uint64
	capBytes int64
	waived   bool
	buckets  map[int64]*pressureSearchBucket
}

type pressureSearchRun struct {
	prefixes []string
	cursor   mergeplan.Cursor
}

// A pass borrows one snapshot. Cursors survive changes in other top-level buckets.
type pressureSearchPass struct {
	state   *pressureSearchState
	sources []pressureSearchSource
	ready   map[int64]*pressureSearchBucket
	paused  bool
}

func (e *Engine) pressureSearchPass(state *pressureSearchState, src, readable []*part,
	opts MergeOptions, capBytes int64, stamp uint64, waived bool,
) *pressureSearchPass {
	if !e.twoPressureGenerations() || !rawBackgroundMerge(opts) ||
		slices.ContainsFunc(readable, func(p *part) bool { return activeTiers(p.rollup) }) {
		return nil
	}
	if state.buckets == nil || state.term != stamp || state.capBytes != capBytes || state.waived != waived {
		*state = pressureSearchState{
			term: stamp, capBytes: capBytes, waived: waived,
			buckets: make(map[int64]*pressureSearchBucket),
		}
	}
	// A top-level straddler is handled by the ordinary selector and can still block a run here.
	top := timebucket.Top()
	live := make(map[int64]bool)
	for _, p := range src {
		if timebucket.Fits(p.minTime, p.maxTime, top) {
			live[bucketOf(p.minTime, top)] = true
		}
	}
	for bucket := range state.buckets {
		if !live[bucket] {
			delete(state.buckets, bucket)
		}
	}
	p := &pressureSearchPass{
		state: state, ready: make(map[int64]*pressureSearchBucket),
		sources: make([]pressureSearchSource, 0, len(readable)),
	}
	for _, part := range readable {
		first, last, bounded := partIDBounds(part)
		p.sources = append(p.sources, pressureSearchSource{
			prefix: part.prefix, lo: part.minTime, hi: part.maxTime,
			first: first, last: last, bounded: bounded,
		})
	}
	e.mu.RLock()
	for _, g := range e.pressureGenerations {
		lo := minInt64
		if g.head.bufferedKnown {
			lo = g.head.bufferedMin
		}
		p.sources = append(p.sources, pressureSearchSource{prefix: g.prefixFloor, lo: lo, hi: g.head.newest})
	}
	e.mu.RUnlock()
	slices.SortFunc(p.sources, func(a, b pressureSearchSource) int { return cmp.Compare(a.prefix, b.prefix) })
	return p
}

func (p *pressureSearchPass) cursor(level, start int64, group []*part) *mergeplan.Cursor {
	top := timebucket.Top()
	bucket := bucketOf(start, top)
	scope := p.ready[bucket]
	if scope == nil {
		var inputs []pressureSearchSource
		for _, s := range p.sources {
			if s.lo <= timebucket.End(bucket, top) && s.hi >= bucket {
				inputs = append(inputs, s)
			}
		}
		scope = p.state.buckets[bucket]
		if scope == nil || !slices.Equal(scope.inputs, inputs) {
			scope = &pressureSearchBucket{inputs: inputs, cursors: make(map[pressureSearchGroup]*pressureSearchRun)}
			p.state.buckets[bucket] = scope
		}
		p.ready[bucket] = scope
	}
	key := pressureSearchGroup{level: level, start: start}
	run := scope.cursors[key]
	if run != nil && slices.EqualFunc(run.prefixes, group, func(prefix string, part *part) bool {
		return prefix == part.prefix
	}) {
		return &run.cursor
	}
	run = &pressureSearchRun{prefixes: make([]string, len(group))}
	for i, part := range group {
		run.prefixes[i] = part.prefix
	}
	scope.cursors[key] = run
	return &run.cursor
}
