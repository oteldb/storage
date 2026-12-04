package cluster

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestRequiredLogLabelsWire(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		hints []fetch.BloomHint
	}{
		{name: "labels only"},
		{name: "with bloom hint", hints: []fetch.BloomHint{{Column: "body", Tokens: [][]byte{[]byte("token")}}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := fetch.Request{
				Signal: signal.Log, Tenant: "tenant", Start: 1, End: 10,
				BloomHints: tt.hints, RequiredLogLabels: []string{"request.id", "another_label"},
			}
			wire := remoteFetchRequest(req)
			got, err := ParseFetchRequest(wire.Encode())
			require.NoError(t, err)
			require.Equal(t, req.RequiredLogLabels, got.Request().RequiredLogLabels)
			require.Equal(t, req.BloomHints, got.Request().BloomHints)
		})
	}
}
