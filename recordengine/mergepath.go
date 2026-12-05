package recordengine

import (
	"context"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/memlimit"
)

func (e *Engine) hybridMerge() bool {
	b := e.cfg.Backend
	return e.cfg.VerticalMerge && e.cfg.SideStore == nil && backend.IsNodeLocal(b) && backend.StreamsWrites(b)
}

// planMergePath prefers a single horizontal pass unless the projected vertical
// pass saves enough workspace to matter. Stored bytes can understate the
// work of simultaneously decoding several wide columns.
func (e *Engine) planMergePath(ctx context.Context, src []*part, capBytes int64) (plan mergeGrant) {
	if !e.hybridMerge() {
		return mergeGrant{bytes: e.mergeGrantBytes(ctx, src)}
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
	budget := memlimit.MergeBudget(e.cfg.MergeMemoryBytes)
	if need > budget {
		// Keep the existing exclusive oversized-source path.
		return mergeGrant{bytes: need}
	}
	return mergeGrant{bytes: min(horizontal, budget), tight: true}
}

func (g *mergeGrant) mode() string {
	if g.vertical {
		return "vertical"
	}
	return "horizontal"
}
