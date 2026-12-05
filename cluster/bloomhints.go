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

func takeBloomHints(data []byte) ([]fetch.BloomHint, []byte, error) {
	hints, rest, err := takeStringMatchers(data)
	if err != nil {
		return nil, nil, errors.Wrap(err, "cluster: bloom hints")
	}

	if len(hints) == 0 {
		return nil, rest, nil
	}
	out := make([]fetch.BloomHint, 0, len(hints))
	for _, h := range hints {
		out = append(out, fetch.BloomHint{Column: h.Name, Tokens: h.Values})
	}

	return out, rest, nil
}

// Required labels follow the Bloom hints and are ignored by older peers.
func appendRequiredLogLabels(dst []byte, labels []string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(labels)))
	for _, name := range labels {
		dst = appendString(dst, name)
	}
	return dst
}

func takeRequiredLogLabels(data []byte) ([]string, []byte, error) {
	if len(data) == 0 {
		return nil, nil, nil
	}
	count, n := binary.Uvarint(data)
	if n <= 0 || count > uint64(len(data)-n) {
		return nil, nil, errors.New("cluster: malformed required log label count")
	}
	data = data[n:]
	var labels []string
	for range count {
		name, rest, err := takeString(data)
		if err != nil {
			return nil, nil, errors.Wrap(err, "cluster: required log label")
		}
		labels = append(labels, name)
		data = rest
	}
	return labels, data, nil
}
