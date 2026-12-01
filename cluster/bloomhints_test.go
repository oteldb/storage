package cluster_test

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestFetchBloomHintsCodec(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		matchers []fetch.StringSetMatcher
	}{
		{"empty string matcher section", nil},
		{"with string matcher", []fetch.StringSetMatcher{stringHint()}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			legacy := cluster.FetchRequest{
				Signal: signal.Log, Tenant: "default", Start: 1, End: 2,
				Projection: []string{"body"}, StringMatchers: tt.matchers,
				Conditions: []cluster.ConditionHint{{Column: "status", AnyEqual: members("ok", "warn")}},
			}
			r := legacy
			r.BloomHints = []fetch.BloomHint{
				{Column: "body", Tokens: members("failed", "upload")},
				{Column: "details", Tokens: members("remote")},
			}

			encoded := r.Encode()
			legacyBytes := legacy.Encode()
			require.True(t, bytes.HasPrefix(encoded, legacyBytes))
			tailStart := len(legacyBytes)
			if len(tt.matchers) == 0 {
				// The old decoder consumes this zero as a string matcher count.
				require.Zero(t, encoded[tailStart])
				tailStart++
			}
			for cut := tailStart + 1; cut < len(encoded); cut++ {
				_, err := cluster.ParseFetchRequest(encoded[:cut])
				require.Error(t, err, "partial Bloom tail at byte %d", cut)
			}

			got, err := cluster.ParseFetchRequest(encoded)
			require.NoError(t, err)
			assert.Equal(t, r.BloomHints, got.BloomHints)
			assert.Equal(t, legacy.Conditions, got.Conditions)
			assert.Equal(t, legacy.StringMatchers, got.StringMatchers)

			request := got.Request()
			assert.Equal(t, r.BloomHints, request.BloomHints)
			assert.Len(t, request.Conditions, 1, "tokens never become row predicates")
			assert.Equal(t, legacy.Projection, request.Projection)
		})
	}
}
