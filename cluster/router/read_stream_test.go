package router

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/internal/obs"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestRouterFetchStopsOnBudgetRefusal(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "read budget exceeded", http.StatusUnprocessableEntity)
	}))
	t.Cleanup(srv.Close)

	remote := cluster.NewRemoteFetcher(signal.Metric, srv.Listener.Addr().String(), srv.Client())
	h := hedgedFetcher{obs: obs.NewNop(), sig: signal.Metric, policy: (&Router{}).readPolicy()}
	for owners := 1; owners <= 2; owners++ {
		calls.Store(0)
		h.remotes = append(h.remotes, remote)
		_, err := h.Fetch(t.Context(), fetch.Request{Tenant: "acme"})
		require.ErrorIs(t, err, readbudget.ErrExceeded)
		assert.Equal(t, int32(1), calls.Load(), "owners=%d", owners)
	}
}

func TestOpenFetchStreamOutlivesOwnerAttempt(t *testing.T) {
	t.Parallel()

	query, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	attempt, cancelAttempt := context.WithCancel(query)
	defer cancelAttempt()

	more := make(chan struct{})
	srv := httptest.NewServer(cluster.NewIteratorReadHandler(func(context.Context, fetch.Request) (fetch.Iterator, error) {
		return &twoFrames{more: more}, nil
	}))
	defer srv.Close()
	remote := cluster.NewRemoteFetcher(signal.Metric, strings.TrimPrefix(srv.URL, "http://"), srv.Client())
	it, err := openFetchStream(query, attempt, remote, fetch.Request{})
	require.NoError(t, err)
	defer func() { _ = it.Close() }()

	cancelAttempt()
	close(more)
	first, err := it.Next(query)
	require.NoError(t, err)
	require.Len(t, first.Timestamps, 1<<15)
	second, err := it.Next(query)
	require.NoError(t, err)
	require.Equal(t, []float64{2}, second.Values)
	_, err = it.Next(query)
	require.ErrorIs(t, err, io.EOF)
}

type twoFrames struct {
	calls int
	more  <-chan struct{}
}

func (i *twoFrames) Next(ctx context.Context) (*fetch.Batch, error) {
	i.calls++
	switch i.calls {
	case 1:
		return &fetch.Batch{Timestamps: make([]int64, 1<<15), Values: make([]float64, 1<<15)}, nil
	case 2:
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-i.more:
			return &fetch.Batch{Timestamps: []int64{2}, Values: []float64{2}}, nil
		}
	default:
		return nil, io.EOF
	}
}

func (*twoFrames) Close() error { return nil }
