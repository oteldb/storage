package fetch_test

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func FuzzTextRegexpLiteral(f *testing.F) {
	f.Add(`\btdakkota\b`, []byte("user=tdakkota name"), false)
	f.Add(`\btdakkota\b`, []byte("tdakkota123"), true)
	f.Add(`\b(?i:tdakkota)\b`, []byte("TDAKKOTA"), false)
	f.Add(`\b(needle|other)\b`, []byte("other"), false)
	f.Add(`(?:needle)?other`, []byte("other"), false)
	f.Add(`foo�bar$`, []byte("foo\xffbar"), false)
	f.Fuzz(func(t *testing.T, text string, body []byte, negate bool) {
		re, err := regexp.Compile(text)
		if err != nil {
			return
		}
		match, err := (fetch.TextPredicate{Op: fetch.TextRegexp, Value: text, Negate: negate}).Compile()
		require.NoError(t, err)
		require.Equal(t, re.Match(body) != negate, match(signal.StringValue(body)))
	})
}
