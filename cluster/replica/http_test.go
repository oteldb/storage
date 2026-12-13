package replica_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/cluster/replica"
	"github.com/oteldb/storage/internal/replbatch"
)

func TestHTTPReplicaBatchTag(t *testing.T) {
	t.Parallel()

	type received struct {
		tag      replbatch.Tag
		verified replbatch.Tag
		body     string
	}
	recv := make(chan received, 1)
	rp := replica.New("", nil, func(ctx context.Context, payload []byte) error {
		tag, _ := replbatch.FromContext(ctx)
		recv <- received{tag: tag, verified: replbatch.VerifiedFromContext(ctx), body: string(payload)}
		return nil
	})
	defer rp.Close()
	srv := httptest.NewServer(rp.Handler())
	defer srv.Close()

	var seq replbatch.Sequencer
	tag := seq.Next(7)
	ctx := replbatch.WithTag(t.Context(), tag)
	transport := replica.NewHTTPTransport(srv.Client())
	require.NoError(t, transport.Send(ctx, strings.TrimPrefix(srv.URL, "http://"), []byte("payload")))
	require.Equal(t, received{tag: tag, verified: tag, body: "payload"}, <-recv)
}

func TestHTTPReplicaBatchRejectsMismatchedChecksum(t *testing.T) {
	t.Parallel()

	applied := false
	rp := replica.New("", nil, func(_ context.Context, _ []byte) error {
		applied = true
		return nil
	})
	defer rp.Close()
	var seq replbatch.Sequencer
	tag := seq.Next(7)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, replica.ReplicatePath, strings.NewReader("payload"))
	req.Header.Set("X-Oteldb-Replica-Batch", tag.Encode())
	req.Header.Set("X-Oteldb-Replica-Batch-Checksum", "wrong")
	rec := httptest.NewRecorder()
	rp.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.False(t, applied)
}

// node is a test peer: a replicator whose apply records payloads, served over HTTP.
type node struct {
	mu       sync.Mutex
	received [][]byte
	failNext bool
}

func (n *node) apply(_ context.Context, payload []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.failNext {
		return errors.New("apply rejected")
	}

	n.received = append(n.received, payload)

	return nil
}

func (n *node) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()

	return len(n.received)
}

// serve mounts a replicator's handler on an httptest server and returns its host:port.
func serve(t *testing.T, apply replica.ApplyFunc) string {
	t.Helper()

	rp := replica.New("", nil, apply)
	mux := http.NewServeMux()
	mux.Handle(replica.ReplicatePath, rp.Handler())

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return strings.TrimPrefix(srv.URL, "http://")
}

func TestHTTPReplicationRoundTrip(t *testing.T) {
	t.Parallel()

	b, c := &node{}, &node{}
	addrB := serve(t, b.apply)
	addrC := serve(t, c.apply)

	// Node A replicates to itself + B + C over the real HTTP transport.
	a := &node{}
	rp := replica.New("local", replica.NewHTTPTransport(nil), a.apply)

	err := rp.Replicate(context.Background(), targets("local", addrB, addrC), []byte("payload"))
	require.NoError(t, err)

	// Quorum is 2 of 3 and every target — the local one included — is applied in its own
	// goroutine, so Replicate can return on the two remotes' acks before the local apply has run.
	// The non-quorum remainder is best-effort, so all three are eventual.
	assert.Eventually(t, func() bool { return a.count() == 1 && b.count() == 1 && c.count() == 1 },
		time.Second, 20*time.Millisecond, "every replica received the write over HTTP")
}

func TestHTTPRemoteApplyErrorFailsSend(t *testing.T) {
	t.Parallel()

	b := &node{failNext: true}
	addrB := serve(t, b.apply)

	// rf=2 (self + B); B rejects ⇒ quorum 2 unreachable ⇒ error surfaced from the transport.
	rp := replica.New("local", replica.NewHTTPTransport(http.DefaultClient), (&node{}).apply)
	err := rp.Replicate(context.Background(), targets("local", addrB), []byte("p"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "500")
}

func TestHTTPHandlerRejectsGet(t *testing.T) {
	t.Parallel()

	addr := serve(t, (&node{}).apply)
	u := (&url.URL{Scheme: "http", Host: addr}).JoinPath(replica.ReplicatePath)
	resp, err := http.Get(u.String()) //nolint:noctx // simple test request
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode)
}

// gatedRoundTripper holds requests to one host until released, then forwards them: a peer whose
// network is slow, not down.
type gatedRoundTripper struct {
	next    http.RoundTripper
	host    string
	release chan struct{}
	result  chan error
}

func (g *gatedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != g.host {
		return g.next.RoundTrip(req)
	}

	select {
	case <-req.Context().Done():
		g.result <- req.Context().Err()

		return nil, req.Context().Err()
	case <-g.release:
	}

	resp, err := g.next.RoundTrip(req)
	g.result <- err

	return resp, err
}

func TestHTTPStragglerSurvivesRequestCancel(t *testing.T) {
	t.Parallel()

	fast, slow := &node{}, &node{}
	addrFast, addrSlow := serve(t, fast.apply), serve(t, slow.apply)

	gate := &gatedRoundTripper{
		next: http.DefaultTransport, host: addrSlow,
		release: make(chan struct{}), result: make(chan error, 1),
	}
	rp := replica.New("local", replica.NewHTTPTransport(&http.Client{Transport: gate}), (&node{}).apply)

	reqCtx, cancel := context.WithCancel(t.Context())
	require.NoError(t, rp.ReplicateQuorum(reqCtx, targets(addrFast, addrSlow), []byte("p"), 1))
	cancel()

	close(gate.release)

	require.NoError(t, <-gate.result, "the straggler send must outlive the request context")
	assert.Equal(t, 1, slow.count(), "the slow secondary must still apply the acknowledged write")
}
