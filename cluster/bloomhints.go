package cluster

import (
	"encoding/binary"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/query/fetch"
)

// Bloom hints follow the legacy predicate sections. A peer that stops at string matchers can
// still serve the request because these hints only prune parts.
func appendBloomHints(dst []byte, hints []fetch.BloomHint) []byte {
	if len(hints) == 0 {
		return dst
	}

	dst = binary.AppendUvarint(dst, uint64(len(hints)))
	for _, h := range hints {
		dst = appendString(dst, h.Column)
		dst = binary.AppendUvarint(dst, uint64(len(h.Tokens)))
		for _, token := range h.Tokens {
			dst = binary.AppendUvarint(dst, uint64(len(token)))
			dst = append(dst, token...)
		}
	}
	return dst
}

func takeBloomHints(data []byte) ([]fetch.BloomHint, error) {
	hints, _, err := takeStringMatchers(data)
	if err != nil {
		return nil, errors.Wrap(err, "cluster: bloom hints")
	}

	if len(hints) == 0 {
		return nil, nil
	}
	out := make([]fetch.BloomHint, 0, len(hints))
	for _, h := range hints {
		out = append(out, fetch.BloomHint{Column: h.Name, Tokens: h.Values})
	}

	return out, nil
}
