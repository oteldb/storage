package mergeplan

// Score ranks a compaction by objects removed, rewrite bytes per removal, and creation order.
type Score struct {
	removed int
	cost    float64
	oldest  string
}

// NewScore requires a positive estimated reduction.
func NewScore(removed int, rewriteBytes int64, oldest string) Score {
	return Score{removed: removed, cost: float64(rewriteBytes) / float64(removed), oldest: oldest}
}

// BetterThan reports whether this plan takes priority over other.
func (s Score) BetterThan(other Score) bool {
	if s.removed != other.removed {
		return s.removed > other.removed
	}
	if s.cost != other.cost {
		return s.cost < other.cost
	}
	return s.oldest < other.oldest
}

const (
	// DiscardedBytesLimit bounds speculative compaction I/O.
	DiscardedBytesLimit = 256 << 20
	// DiscardedAttempts bounds speculative compaction probes.
	DiscardedAttempts = 4
)

// SpeculationExhausted applies the same work limit to alternative compaction groups.
func SpeculationExhausted(attempts int, bytes int64) bool {
	return attempts >= DiscardedAttempts || bytes >= DiscardedBytesLimit
}
