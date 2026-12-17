package replica

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompactReplicationRetriesOnlyPreApplyFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		status      int
		legacyCalls int64
	}{
		{name: "accepted", status: http.StatusOK},
		{name: "older peer", status: http.StatusNotFound, legacyCalls: 1},
		{name: "dictionary unavailable", status: http.StatusPreconditionFailed, legacyCalls: 1},
		{name: "ambiguous failure", status: http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var compactCalls, legacyCalls atomic.Int64
			handler := http.NewServeMux()
			handler.HandleFunc(CompactReplicatePath, func(w http.ResponseWriter, r *http.Request) {
				compactCalls.Add(1)
				data, err := io.ReadAll(r.Body)
				if err != nil || string(data) != "short" {
					t.Errorf("compact data %q: %v", data, err)
				}
				w.WriteHeader(tc.status)
			})
			handler.Handle(ReplicatePath, replicateHandler(func(_ context.Context, data []byte) error {
				legacyCalls.Add(1)
				if string(data) != "full" {
					t.Errorf("legacy data %q", data)
				}
				return nil
			}))
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)
			r := New("local", NewHTTPTransport(server.Client()), nil)
			t.Cleanup(r.Close)
			target := Target{Addr: strings.TrimPrefix(server.URL, "http://")}
			err := r.ReplicateQuorumWithCompact(t.Context(), []Target{target}, []byte("full"), []byte("short"), 1)
			if tc.status == http.StatusInternalServerError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.EqualValues(t, 1, compactCalls.Load())
			require.Equal(t, tc.legacyCalls, legacyCalls.Load())
		})
	}
}
