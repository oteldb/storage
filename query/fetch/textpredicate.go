package fetch

import (
	"bytes"
	"regexp"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/otlp/pdatavalue"
	"github.com/oteldb/storage/signal"
)

// TextOp identifies a comparison in a serializable text predicate.
type TextOp uint8

// Supported text comparisons.
const (
	TextEqual TextOp = iota + 1
	TextContains
	TextRegexp
)

// TextPredicate compares the raw bytes of a column or the OTLP string representation of an
// attribute. Negate inverts the comparison, including for an absent value, which renders empty.
type TextPredicate struct {
	Op        TextOp
	Value     string
	Attribute bool
	Negate    bool
}

// Compile prepares the comparison once for a fetch.
func (p TextPredicate) Compile() (func(signal.Value) bool, error) {
	var matchBytes func([]byte) bool
	var matchString func(string) bool
	switch p.Op {
	case TextEqual:
		want := []byte(p.Value)
		matchBytes = func(b []byte) bool { return bytes.Equal(b, want) }
		matchString = func(s string) bool { return s == p.Value }
	case TextContains:
		needle := []byte(p.Value)
		matchBytes = func(b []byte) bool { return bytes.Contains(b, needle) }
		matchString = func(s string) bool { return strings.Contains(s, p.Value) }
	case TextRegexp:
		re, err := regexp.Compile(p.Value)
		if err != nil {
			return nil, errors.Wrap(err, "text predicate regexp")
		}
		matchBytes, matchString = re.Match, re.MatchString
	default:
		return nil, errors.Errorf("unknown text comparison %d", p.Op)
	}
	if p.Attribute {
		return func(v signal.Value) bool {
			return matchString(pdatavalue.String(v)) != p.Negate
		}, nil
	}

	return func(v signal.Value) bool {
		b := v.Str()
		if v.Kind() == signal.KindBytes {
			b = v.Bytes()
		}
		return matchBytes(b) != p.Negate
	}, nil
}
