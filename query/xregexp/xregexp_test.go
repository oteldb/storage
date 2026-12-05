package xregexp

import (
	"fmt"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLiterals(t *testing.T) {
	t.Parallel()
	tests := []struct {
		pattern string
		want    []string
	}{
		{``, nil},
		{`foo`, []string{"foo"}},
		{`foo.*bar`, []string{"foo", "bar"}},
		{`foo bar baz`, []string{"foo bar baz"}},
		{`error.*timeout`, []string{"error", "timeout"}},
		{`(foo)(bar)`, []string{"foo", "bar"}}, // capturing groups
		{`^user logged in$`, []string{"user logged in"}},
		{`foo|bar`, nil},                         // alternation → nothing required
		{`.*`, nil},                              // no literal
		{`[0-9]+`, nil},                          // char class
		{`(?i)foo`, nil},                         // case-insensitive → skipped
		{`foo�bar`, nil},                         // valid regexp, but invalid UTF-8 can match
		{`foo(bar)?baz`, []string{"foo", "baz"}}, // optional middle, edges required
		{`(`, nil},                               // invalid regexp → nil
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("Test%d", i+1), func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, slices.Collect(Literals(tt.pattern)))
		})
	}
}

func TestBoundedLiterals(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		pattern string
		want    []Literal
	}{
		{`\b(error)\b`, []Literal{{Text: "error", LeftPinned: true, RightPinned: true}}},
		{`(?m)^error.*timeout$`, []Literal{{Text: "error", LeftPinned: true}, {Text: "timeout", RightPinned: true}}},
		{`foo.*bar.*baz`, []Literal{{Text: "foo"}, {Text: "bar"}, {Text: "baz"}}},
		{`(`, nil},
	} {
		t.Run(tt.pattern, func(t *testing.T) {
			t.Parallel()
			seq := BoundedLiterals(tt.pattern)
			for range seq {
				break
			}
			require.Equal(t, tt.want, slices.Collect(seq))
			require.Equal(t, tt.want, slices.Collect(seq))
		})
	}
}

// FuzzLiterals asserts the required-literal invariant: any string matching the pattern contains
// every extracted literal as a substring — otherwise a prefilter built from it would prune a
// genuine match.
func FuzzLiterals(f *testing.F) {
	for _, p := range []string{`foo.*bar`, `error.*timeout`, `foo(bar)?baz`, `^user logged in$`} {
		f.Add(p, "xfoobarx")
	}
	f.Add(`\bfoo�bar\b`, "foo\xffbar")
	f.Fuzz(func(t *testing.T, pattern, value string) {
		re, err := regexp.Compile(pattern)
		if err != nil || !re.MatchString(value) {
			return // only matching values constrain the invariant
		}
		for lit := range Literals(pattern) {
			require.Containsf(t, value, lit,
				"value %q matches %q but lacks required literal %q", value, pattern, lit)
		}
	})
}

func BenchmarkLiterals(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		var count int
		for range Literals(`foo.*bar.*baz`) {
			count++
		}
		if count != 3 {
			b.Fatal("unexpected literal count", count)
		}
	}
}
