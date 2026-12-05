package fetch

import (
	"bytes"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/internal/simd"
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
		matchBytes = func(b []byte) bool { return simd.Contains(b, needle) }
		matchString = func(s string) bool { return strings.Contains(s, p.Value) }
	case TextRegexp:
		re, err := regexp.Compile(p.Value)
		if err != nil {
			return nil, errors.Wrap(err, "text predicate regexp")
		}
		matchBytes, matchString = re.Match, re.MatchString
		if prefix, _ := re.LiteralPrefix(); prefix == "" && !p.Attribute {
			matchBytes = matchRegexpWithLiteral(re)
		}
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

// Word boundaries can prevent regexp from using its own literal fast path.
func matchRegexpWithLiteral(re *regexp.Regexp) func([]byte) bool {
	ast, err := syntax.Parse(re.String(), syntax.Perl)
	if err != nil {
		return re.Match
	}
	needle := []byte(requiredRegexpLiteral(ast))
	if len(needle) < 3 {
		return re.Match
	}
	return func(b []byte) bool { return simd.Contains(b, needle) && re.Match(b) }
}

func requiredRegexpLiteral(re *syntax.Regexp) string {
	switch re.Op {
	case syntax.OpLiteral:
		// An invalid input byte can satisfy a RuneError in regexp.
		if re.Flags&syntax.FoldCase == 0 && !slices.Contains(re.Rune, utf8.RuneError) {
			return string(re.Rune)
		}
	case syntax.OpCapture:
		return requiredRegexpLiteral(re.Sub[0])
	case syntax.OpConcat:
		var longest string
		for _, sub := range re.Sub {
			if literal := requiredRegexpLiteral(sub); len(literal) > len(longest) {
				longest = literal
			}
		}
		return longest
	case syntax.OpNoMatch, syntax.OpEmptyMatch, syntax.OpCharClass, syntax.OpAnyCharNotNL,
		syntax.OpAnyChar, syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText,
		syntax.OpWordBoundary, syntax.OpNoWordBoundary, syntax.OpStar, syntax.OpPlus, syntax.OpQuest,
		syntax.OpRepeat, syntax.OpAlternate:
		// These nodes alone do not establish a required literal for this precheck.
	}
	return ""
}
