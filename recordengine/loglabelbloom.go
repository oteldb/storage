package recordengine

import (
	"github.com/oteldb/storage/index/bloom"
	"github.com/oteldb/storage/signal"
)

func logLabelTokens(labels []string) [][]byte {
	if len(labels) == 0 {
		return nil
	}
	tokens := make([][]byte, 0, len(labels))
	for _, label := range labels {
		if label != "" {
			tokens = append(tokens, appendLogLabelToken(nil, label))
		}
	}
	return tokens
}

// Preserve both raw names and normalized aliases by comparing their canonical form. For example,
// service.name and service_name share a token. Collisions can only keep an extra part.
func appendLogLabelToken(dst []byte, name string) []byte {
	for i, ch := range name {
		switch {
		case ch >= '0' && ch <= '9':
			if i == 0 {
				dst = append(dst, '_')
			}
			dst = append(dst, byte(ch))
		case ch == '_', ch >= 'A' && ch <= 'Z', ch >= 'a' && ch <= 'z':
			dst = append(dst, byte(ch))
		default:
			dst = append(dst, '_')
		}
	}
	return dst
}

func (p *fetchPlan) logLabelsMayMatch(part *part, labels [][]byte) bool {
	if len(labels) == 0 {
		return true
	}
	part.logLabelBloomOnce.Do(func() {
		part.logLabelBloom = p.buildLogLabelBloom(part)
	})
	if part.logLabelBloom == nil {
		return true
	}
	for _, label := range labels {
		if !part.logLabelBloom.Test(label) {
			return false
		}
	}
	return true
}

// Build from the part's complete record-key footer and immutable stream identities. Called with
// engine state held, so a missing identity is distinguishable from an identity with no keys.
func (p *fetchPlan) buildLogLabelBloom(part *part) *bloom.Filter {
	recordKeys, complete := part.logRecordKeys()
	if !complete {
		return nil
	}

	names := make(map[string]struct{}, len(recordKeys))
	var buf [128]byte
	add := func(key []byte) {
		token := appendLogLabelToken(buf[:0], string(key))
		if _, ok := names[string(token)]; !ok {
			names[string(token)] = struct{}{}
		}
	}
	for _, key := range recordKeys {
		add(key)
	}
	for _, stream := range part.ranges {
		ref, ok := p.e.head.series.Ref(stream.id)
		if !ok {
			return nil
		}
		resource, scope := p.identities.Context(int(ref))
		for _, attr := range resource.Attributes {
			add(attr.Key)
		}
		for _, attr := range scope.Attributes {
			add(attr.Key)
		}
	}
	filter := bloom.New(len(names), 0.01)
	for name := range names {
		filter.Add([]byte(name))
	}
	return filter
}

func (p *part) logRecordKeys() ([][]byte, bool) {
	if p.recordKeys != nil {
		return p.recordKeys, true
	}
	k, hasAttrs := p.schema.attrsByteCol()
	if !hasAttrs {
		return nil, true
	}
	// Legacy parts may lack a key footer even when the attrs column contains keys. The manifest
	// can prove completeness only for a constant attrs column.
	desc, ok := p.reader.ColumnDescByName(p.schema.byteColumn(k).Name)
	if !ok || !desc.Const {
		return nil, false
	}
	if len(desc.ConstBytes) == 0 {
		return nil, true
	}
	attrs, n, err := signal.DecodeAttributes(desc.ConstBytes)
	if err != nil || n != len(desc.ConstBytes) {
		return nil, false
	}
	keys := make([][]byte, 0, len(attrs))
	for _, attr := range attrs {
		keys = append(keys, attr.Key)
	}
	return keys, true
}
