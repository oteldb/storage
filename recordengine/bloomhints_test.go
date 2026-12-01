package recordengine_test

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/query/profile"
	"github.com/oteldb/storage/signal"
)

func TestRemoteRecordBloomHints(t *testing.T) {
	t.Parallel()

	// A remote fetch uses the same Bloom pruning planner for every record signal.
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	e := newEngine(t, be)
	t.Cleanup(func() { assert.NoError(t, e.Close(context.Background())) })
	ingest(t, e, mkBatch("api", rrec{ts: 1, body: "other"}))
	require.NoError(t, e.Flush(t.Context()))
	ingest(t, e, mkBatch("api",
		rrec{ts: 2, body: "target keep"},
		rrec{ts: 3, body: "target wrong"},
	))
	require.NoError(t, e.Flush(t.Context()))
	ingest(t, e, mkBatch("api", rrec{ts: 4, body: "head record"}))

	for _, sig := range []signal.Signal{signal.Log, signal.Trace, signal.Profile, signal.Exemplar} {
		t.Run(sig.String(), func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(cluster.NewReadHandler(func(ctx context.Context, r fetch.Request) ([]*fetch.Batch, error) {
				assert.Equal(t, sig, r.Signal)
				assert.Empty(t, r.Conditions, "the remote peer has no exact row predicate")
				assert.Zero(t, r.Limit, "limiting the superset could discard the match")
				it, err := e.Fetch(ctx, r)
				if err != nil {
					return nil, err
				}
				return fetch.Drain(ctx, it)
			}))
			t.Cleanup(srv.Close)
			peer := cluster.NewRemoteFetcher(sig, strings.TrimPrefix(srv.URL, "http://"), srv.Client())

			r := fetch.Request{
				Start: 1, End: 4, Projection: []string{"body"}, Limit: 1, Reverse: true,
				AllConditions: true,
				Conditions: []fetch.Condition{{
					Column: "body", PhysicalColumn: true, Tokens: strs("target"),
					Match: func(v signal.Value) bool { return bytes.Equal(v.Str(), []byte("target keep")) },
				}},
			}

			ctx, coll := profile.WithCollector(t.Context())
			it, err := peer.Fetch(ctx, r)
			require.NoError(t, err)
			requireBodyRows(t, ctx, it, "target keep", "target wrong", "head record")
			fn := findCounter(coll.Root(), "recordengine.fetch")
			require.NotNil(t, fn)
			assert.EqualValues(t, 1, fn.Counters["parts_pruned_bloom"])

			it, err = fetch.Filter(peer).Fetch(t.Context(), r)
			require.NoError(t, err)
			requireBodyRows(t, t.Context(), it, "target keep")

			r.AllConditions = false
			it, err = peer.Fetch(t.Context(), r)
			require.NoError(t, err)
			requireBodyRows(t, t.Context(), it, "other", "target keep", "target wrong", "head record")
		})
	}
}

func requireBodyRows(t *testing.T, ctx context.Context, it fetch.Iterator, want ...string) {
	t.Helper()

	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	got := make([]string, 0, len(want))
	for _, b := range batches {
		got = append(got, bodyValues(b)...)
	}
	require.ElementsMatch(t, want, got)
}
