package engine

import (
	"context"
	"sync"

	"github.com/oteldb/storage/backend"
)

type replicaRefreshGroup struct {
	mu     sync.Mutex
	active *replicaRefreshCall
}

type replicaRefreshCall struct {
	done     chan struct{}
	version  backend.Version
	err      error
	canceled bool
}

// Callers that overlap share one trim. A caller arriving after a newer catalog
// was installed must still refresh that version.
func (e *Engine) coalesceReplicaRefresh(ctx context.Context) error {
	group := &e.replicaRefresh
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		group.mu.Lock()
		call := group.active
		if call == nil {
			call = &replicaRefreshCall{done: make(chan struct{})}
			group.active = call
			group.mu.Unlock()
			e.runReplicaRefresh(ctx, call)
			return call.err
		}
		group.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-call.done:
		}
		if call.err != nil {
			if call.canceled {
				continue
			}
			return call.err
		}
		if e.cfg.Backend == nil {
			return nil
		}
		_, version, err := e.cfg.Backend.ReadVersioned(ctx, e.indexKey())
		if err == nil && version == call.version {
			return nil
		}
	}
}

func (e *Engine) runReplicaRefresh(ctx context.Context, call *replicaRefreshCall) {
	e.identityMu.RLock()
	e.mu.Lock()
	if call.err = ctx.Err(); call.err == nil {
		call.err = e.refreshReplicaLocked(ctx)
	}
	call.version = e.indexVersion
	e.mu.Unlock()
	e.identityMu.RUnlock()

	call.canceled = ctx.Err() != nil
	group := &e.replicaRefresh
	group.mu.Lock()
	group.active = nil
	close(call.done)
	group.mu.Unlock()
}
