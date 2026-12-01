package recordengine

import "github.com/oteldb/storage/index/bloom"

const (
	maxFlushTokenSlots   = 1 << 17
	flushTokenSampleSize = 4096
)

// Growth can hold the old and new tables simultaneously, with 16 bytes per slot.
const maxFlushTokenWorkspace = (maxFlushTokenSlots + maxFlushTokenSlots/2) * 16

// buildCachedFullText saves distinct probe hashes during sizing. If they exhaust the scratch
// budget, the sketch still sees the whole token stream and the fill walks the column again.
func (bb *bloomBuilder) buildCachedFullText(values *byteCol) []byte {
	bb.distinct.Reset()
	pairs := &bb.fullTextPairs
	clear(pairs.slots)
	pairs.n, pairs.zero = 0, false
	cached := true
	sampled := 0
	bb.forEachToken(BloomFullText, values, func(token []byte) {
		if cached && 4*(pairs.n+1) <= 3*maxFlushTokenSlots {
			h1, h2 := bloom.Hashes(token)
			if pairs.add(h1, h2) {
				bb.distinct.Add(token)
			}
			// Mostly unique prefixes leave little repeated probe work to eliminate.
			sampled++
			if sampled == flushTokenSampleSize && 4*pairs.n > 3*flushTokenSampleSize {
				cached = false
			}
			return
		}

		cached = false
		bb.distinct.Add(token)
	})

	f := bloom.New(bb.distinct.Estimate(), falsePositiveRate(BloomFullText))
	if cached {
		pairs.each(f.AddHashes)
	} else {
		bb.forEachToken(BloomFullText, values, f.Add)
	}
	return f.Encode(nil)
}
