package cluster_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/readbudget"
)

func TestLogSeverityRPC(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		handler http.Handler
		want    bool
		err     error
	}{
		{
			name: "legacy peer", handler: http.NotFoundHandler(),
			err: cluster.ErrLogSeverityUnsupported,
		},
		{
			name: "match",
			handler: cluster.LogSeverityHandler(func(_ context.Context, tenant string, start, end int64) (bool, error) {
				return tenant == "app" && start == 100 && end == 200, nil
			}),
			want: true,
		},
		{
			name: "empty",
			handler: cluster.LogSeverityHandler(func(context.Context, string, int64, int64) (bool, error) {
				return false, nil
			}),
		},
		{
			name: "budget",
			handler: cluster.LogSeverityHandler(func(context.Context, string, int64, int64) (bool, error) {
				return false, readbudget.ErrExceeded
			}),
			err: readbudget.ErrExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(tc.handler)
			t.Cleanup(server.Close)
			got, err := cluster.FetchLogSeverity(t.Context(), server.Client(), strings.TrimPrefix(server.URL, "http://"), "app", 100, 200)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.want, got)
		})
	}
}
