package recordengine

import (
	"context"
	"math"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memlimit"
)

func (e *Engine) streamsLocalMerges() bool {
	b := e.cfg.Backend
	return e.cfg.SideStore == nil && backend.IsNodeLocal(b) && backend.StreamsWrites(b)
}

func (e *Engine) hybridMerge() bool {
	return e.cfg.VerticalMerge && e.streamsLocalMerges()
}

// planMergePath prefers a single horizontal pass unless the projected vertical
// pass saves enough workspace to matter. Stored bytes can understate the
// work of simultaneously decoding several wide columns.
func (e *Engine) planMergePath(ctx context.Context, src []*part, capBytes int64, reserveGrowth bool) mergeGrant {
	budget := memlimit.MergeBudget(e.cfg.MergeMemoryBytes)
	if reserveGrowth && budget < math.MaxInt64 {
		growth, bloomColumn := e.mergeWriterGrowth(src)
		horizontal := e.planHorizontalWithGrowth(ctx, src, growth)
		if e.hybridMerge() {
			vertical := e.verticalGrantWithGrowth(ctx, src, capBytes, bloomColumn)
			if vertical > 0 && (horizontal.bytes > budget ||
				horizontal.bytes-vertical >= max(32<<20, horizontal.bytes/4)) {
				return mergeGrant{bytes: vertical, vertical: true, writerGrowth: growth}
			}
		}
		return horizontal
	}
	if !e.hybridMerge() {
		return e.planHorizontalRewrite(ctx, src)
	}
	need, known := e.mergeNeed(ctx, src)
	if !known {
		if bytes := e.verticalGrantBytes(ctx, src, capBytes); bytes > 0 {
			return mergeGrant{bytes: bytes, vertical: true}
		}
		return mergeGrant{bytes: e.mergeGrantBytes(ctx, src)}
	}

	var decoded int64
	for _, p := range src {
		decoded = buildbudget.Add(decoded, p.decodedBytes())
	}
	// Allow room for dictionaries, bounded chunks and their sealing buffers.
	// The writer tracks actual growth and seals early if it reaches the allowance.
	perColumn := int64(block.DefaultSharedDictBytes + 4*e.horizontalByteGranuleBytes())
	writer := max(16<<20, min(buildbudget.Mul(decoded, 2),
		buildbudget.Mul(int64(e.cfg.Schema.numBytes()), perColumn)))
	horizontal := max(64<<20, buildbudget.Add(need, writer))
	vertical := e.verticalGrantBytes(ctx, src, capBytes)
	if vertical > 0 && horizontal-vertical >= max(32<<20, horizontal/4) {
		return mergeGrant{bytes: vertical, vertical: true}
	}
	if need > budget {
		// Keep the existing exclusive oversized-source path.
		return mergeGrant{bytes: need}
	}
	return mergeGrant{bytes: min(horizontal, budget), tight: true}
}

// planHorizontalRewrite reserves a smaller initial grant when a local writer and
// its readers are expected to fit. Required rewrites keep the existing admission
// path when sizing is unavailable or predicts a working set at least as large as the share.
func (e *Engine) planHorizontalRewrite(ctx context.Context, src []*part) mergeGrant {
	share := e.mergeMemoryBudgetBytes()
	if share < math.MaxInt64 && e.cfg.MergeAdmission != nil && e.streamsLocalMerges() {
		growth, _ := e.mergeWriterGrowth(src)
		if need, known := e.mergeNeedWithGrowth(ctx, src, growth); known && need < share {
			// Keep the measured writer's nonblocking top-up. The estimated growth
			// sizes the initial claim without becoming a required admission floor.
			return mergeGrant{bytes: need, tight: true}
		}
	}
	return mergeGrant{bytes: e.mergeGrantBytes(ctx, src)}
}

func (e *Engine) planHorizontalWithGrowth(ctx context.Context, src []*part, growth int64) mergeGrant {
	need, known := e.mergeNeedWithGrowth(ctx, src, growth)
	if !known {
		// The share gives readers without sizing bounds an initial claim. Before
		// writing, openGranted checks the measured source cost plus growth.
		need = max(e.mergeMemoryBudgetBytes(), growth)
	}
	return mergeGrant{bytes: need, tight: true, writerGrowth: growth}
}

// mergeWriterGrowth estimates output state beyond the reader/encoder and writer finish floor.
// Existing filters give a cardinality estimate without walking rows or tokenizing them again.
func (e *Engine) mergeWriterGrowth(src []*part) (horizontal, largestBloomColumn int64) {
	// The finish floor caps stream-id scratch at a fraction of the nominal share.
	// A writer that keeps the whole run still needs room to reopen its output.
	rows := buildbudget.Mul(partRows(src), 16)
	horizontal = buildbudget.Add(mergeFloorRun, max(0, rows-e.mergeMemoryBudgetBytes()/8))
	if !backend.StreamsWrites(e.cfg.Backend) {
		horizontal = buildbudget.Add(horizontal, buildbudget.Mul(partsBytes(src), 2))
	}

	tier := e.logMergeTier(src)
	bodyChunk := tier.BodyChunkBytes
	for k := range e.cfg.Schema.numBytes() {
		col := e.cfg.Schema.byteColumn(k)
		var raw, filterBytes int64
		for _, p := range src {
			if desc, ok := p.reader.ColumnDescByName(col.Name); ok {
				raw = buildbudget.Add(raw, int64(len(desc.ConstBytes)))
				raw = buildbudget.Add(raw, buildbudget.Add(desc.DictRaw, desc.Sizing.StreamRaw))
			}
			if f := p.blooms[col.Name]; f != nil {
				filterBytes = buildbudget.Add(filterBytes, f.SizeBytes())
			}
		}
		// Repeated values can have a large logical footprint but only need a
		// small dictionary and encoded frame in the output writer.
		staging := buildbudget.Mul(raw, 4)
		limit := 0
		if e.hybridMerge() {
			limit = e.horizontalByteGranuleBytes()
		}
		if col.Bloom == BloomFullText && bodyChunk > 0 {
			staging = min(staging, bodyStagingBound(src, col.Name, int64(bodyChunk)))
		} else if limit > 0 {
			staging = min(staging, buildbudget.Add(block.DefaultSharedDictBytes, buildbudget.Mul(int64(limit), 4)))
		}
		horizontal = buildbudget.Add(horizontal, staging)
		if col.Bloom == BloomNone {
			continue
		}
		// Size the rebuilt token set at 75% load with space for the table's doubling.
		// The finish floor already covers three copies of the serialized filters.
		const sampleItems = 1024
		sampleBytes := int64(bloom.Bits(sampleItems, falsePositiveRate(col.Bloom)) / 8)
		pairBytes := buildbudget.Mul(filterBytes, sampleItems*16*8/3) / sampleBytes
		if supportsGranuleBloom(col) {
			pairBytes = buildbudget.Add(pairBytes, min(granuleBloomWorkspace, buildbudget.Add(pairBytes, 128<<10)))
		}
		if col.Bloom == BloomFullText && tier.BodyBloom == BodyBloomPaged {
			horizontal = buildbudget.Add(horizontal, mergeBloomReadWorkspace)
		}
		horizontal = buildbudget.Add(horizontal, pairBytes)
		largestBloomColumn = max(largestBloomColumn, pairBytes)
	}
	return horizontal, largestBloomColumn
}

func (g *mergeGrant) mode() string {
	if g.vertical {
		return "vertical"
	}
	return "horizontal"
}

// A wide single body keeps its own chunk even when it exceeds the configured target.
func bodyStagingBound(src []*part, name string, chunkBytes int64) int64 {
	for _, p := range src {
		desc, ok := p.reader.ColumnDescByName(name)
		if !ok {
			continue
		}
		if desc.Const {
			chunkBytes = max(chunkBytes, int64(len(desc.ConstBytes)))
			continue
		}
		if !desc.HasSizing {
			return math.MaxInt64
		}
		granuleRaw := desc.Sizing.MaxGranuleRaw
		if granuleRaw <= 0 {
			granuleRaw = desc.Sizing.StreamRaw
		}
		chunkBytes = max(chunkBytes, desc.DictRaw, granuleRaw)
	}
	return buildbudget.Add(block.DefaultSharedDictBytes, buildbudget.Mul(chunkBytes, 4))
}
