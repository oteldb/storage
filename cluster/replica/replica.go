// Package replica is the L0 write-replication layer: it fans an opaque write payload out to
// the ring-owners of a key and returns once a write **quorum** has durably applied it, so the
// unflushed head survives the loss of a minority of replicas (DESIGN.md §11; RF=3, quorum
// (RF/2)+1=2). The storage library owns the node-to-node transport (see [Transport] and the
// HTTP implementation in this package) rather than delegating it to the embedder.
//
// The replicator is decoupled from the ring and membership: the caller resolves a key to its
// owners' [Target]s (network addresses), and a target equal to the local node is applied in
// process instead of sent over the wire.
package replica

import (
	"context"
	"sync"
	"time"

	"github.com/go-faster/errors"
)

// Transport sends a replicated write payload to a peer node at addr and returns when the peer
// has applied it (ack) or an error if it did not. Implementations must be safe for concurrent
// use. The HTTP implementation is [NewHTTPTransport].
type Transport interface {
	Send(ctx context.Context, addr string, payload []byte) error
}

type compactTransport interface {
	SendCompact(ctx context.Context, addr string, payload []byte) error
}

// Target is one replica destination: a node's network address.
type Target struct {
	Addr string
}

// ApplyFunc applies a replicated write to the local store (decoding the payload). It is what
// a [Target] equal to the local node runs in process, and what the receiving side of the
// transport runs for a remote write.
type ApplyFunc func(ctx context.Context, payload []byte) error

// DefaultSendTimeout bounds one send once it is detached from the caller's context, so a peer
// that hangs does not hold a goroutine until [Replicator.Close]. Override with [WithSendTimeout].
const DefaultSendTimeout = 10 * time.Second

// Replicator fans writes out to replica targets and enforces write quorum.
type Replicator struct {
	self      string // this node's address; a target with this Addr is applied locally
	transport Transport
	apply     ApplyFunc

	sendTimeout time.Duration

	lifetime context.Context //nolint:containedctx // the replicator's own lifetime, ended by Close; sends outlive their callers
	stop     context.CancelFunc
	inflight sync.WaitGroup
}

// Option configures a [Replicator].
type Option func(*Replicator)

// WithSendTimeout bounds how long one detached send may run. Since a send no longer ends with
// the caller's context, this — not the write deadline — is what caps a quorum wait against a
// slow peer, so it must exceed the slowest acceptable peer round-trip. Zero or negative ⇒
// [DefaultSendTimeout].
func WithSendTimeout(d time.Duration) Option {
	return func(r *Replicator) {
		if d > 0 {
			r.sendTimeout = d
		}
	}
}

// New returns a replicator for the local node at self, using transport for remote sends and
// apply for local (and, on the receiving side, remote) application.
func New(self string, transport Transport, apply ApplyFunc, opts ...Option) *Replicator {
	lifetime, stop := context.WithCancel(context.Background())

	r := &Replicator{
		self:        self,
		transport:   transport,
		apply:       apply,
		sendTimeout: DefaultSendTimeout,
		lifetime:    lifetime,
		stop:        stop,
	}
	for _, opt := range opts {
		opt(r)
	}

	return r
}

// Close cancels every in-flight send and waits for them to return. Replicate must not be called
// after Close.
func (r *Replicator) Close() {
	r.stop()
	r.inflight.Wait()
}

// Apply applies a payload locally — the entry point the transport's receiving side calls for
// an inbound replicated write.
func (r *Replicator) Apply(ctx context.Context, payload []byte) error {
	return r.apply(ctx, payload)
}

// ErrNoTargets is returned by [Replicator.Replicate] when no replica targets are given.
var ErrNoTargets = errors.New("replica: no targets")

// Replicate sends payload to every target (the local one applied in process, the rest over
// the transport) and returns nil as soon as a quorum — (len(targets)/2)+1 — has acked. It
// returns early with an error once enough targets have failed that quorum is unreachable. The
// non-quorum targets still receive the write (best-effort) so all replicas converge; only the
// wait is quorum-bounded.
//
// ctx bounds the wait, not the sends: each send carries ctx's values (trace, logger) but not its
// cancellation, and ends on its own timeout or at [Replicator.Close] — so a straggler is still
// delivered after the caller has answered its client.
func (r *Replicator) Replicate(ctx context.Context, targets []Target, payload []byte) error {
	return r.ReplicateQuorum(ctx, targets, payload, len(targets)/2+1)
}

// ReplicateQuorum is [Replicator.Replicate] with an explicit required-ack count, for callers
// that compute quorum themselves — e.g. a shard primary that has already applied locally and
// needs only (RF/2) more acks from its secondaries. A quorum ≤ 0 returns immediately (the
// caller's own copy suffices); a quorum exceeding len(targets) can never be met.
func (r *Replicator) ReplicateQuorum(ctx context.Context, targets []Target, payload []byte, quorum int) error {
	return r.ReplicateQuorumWithCompact(ctx, targets, payload, nil, quorum)
}

// ReplicateQuorumWithCompact tries compact frames with peers that support the transport.
// Only an explicit pre-apply rejection retries the self-contained frames.
func (r *Replicator) ReplicateQuorumWithCompact(ctx context.Context, targets []Target, payload, compact []byte, quorum int) error {
	if quorum <= 0 {
		r.fanOut(ctx, targets, payload, compact, nil)

		return nil
	}

	if len(targets) == 0 {
		return ErrNoTargets
	}

	results := make(chan error, len(targets)) // buffered so stragglers never block
	r.fanOut(ctx, targets, payload, compact, results)

	var acks, fails int

	var lastErr error

	for range targets {
		var err error
		select {
		case err = <-results:
		case <-ctx.Done():
			return errors.Wrapf(ctx.Err(), "replica: quorum %d/%d not met (%d acked)", quorum, len(targets), acks)
		}

		if err == nil {
			acks++
			if acks >= quorum {
				return nil
			}

			continue
		}

		lastErr = err
		fails++
		// Once too many have failed, quorum can no longer be reached.
		if len(targets)-fails < quorum {
			return errors.Wrapf(lastErr, "replica: quorum %d/%d not met (%d failed)", quorum, len(targets), fails)
		}
	}

	return errors.Wrapf(lastErr, "replica: quorum %d/%d not met", quorum, len(targets))
}

// fanOut starts one send per target on a context detached from ctx's cancellation; a nil
// results channel discards the outcomes.
func (r *Replicator) fanOut(ctx context.Context, targets []Target, payload, compact []byte, results chan<- error) {
	for _, t := range targets {
		r.inflight.Add(1)

		go func(addr string) {
			defer r.inflight.Done()

			sctx, cancel := r.sendContext(ctx)
			defer cancel()

			var err error
			if addr == r.self {
				err = r.apply(sctx, payload)
			} else {
				err = r.send(sctx, addr, payload, compact)
			}

			if results != nil {
				results <- err
			}
		}(t.Addr)
	}
}

func (r *Replicator) send(ctx context.Context, addr string, payload, compact []byte) error {
	if t, ok := r.transport.(compactTransport); ok && len(compact) != 0 {
		if err := t.SendCompact(ctx, addr, compact); !errors.Is(err, ErrCompactUnavailable) {
			return err
		}
	}
	return r.transport.Send(ctx, addr, payload)
}

func (r *Replicator) sendContext(ctx context.Context) (context.Context, context.CancelFunc) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.sendTimeout)
	stop := context.AfterFunc(r.lifetime, cancel)

	return sctx, func() {
		stop()
		cancel()
	}
}
