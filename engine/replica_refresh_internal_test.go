package engine

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/faultbackend"
)

func TestReplicaRefreshCoalescesAndWaiterCanCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		be := faultbackend.Wrap(backend.Memory())
		e := New(Config{Backend: be, Prefix: "replica-coalesce"})
		entered, resume := make(chan struct{}), make(chan struct{})
		be.Add(faultbackend.Rule{Kind: faultbackend.ReadVersioned, Times: 1, Before: func(faultbackend.Op) {
			close(entered)
			<-resume
		}})

		first, second, canceled := make(chan error, 1), make(chan error, 1), make(chan error, 1)
		ctx := t.Context()
		go func() { first <- e.RefreshReplica(ctx) }()
		<-entered
		waitCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { second <- e.RefreshReplica(ctx) }()
		go func() { canceled <- e.RefreshReplica(waitCtx) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-canceled, context.Canceled)
		close(resume)
		require.NoError(t, <-first)
		require.NoError(t, <-second)
		revision, ok := e.mu.Revision()
		require.True(t, ok)
		require.EqualValues(t, 1, revision, "only the leading refresh took writer ownership")
	})
}

func TestReplicaRefreshWaiterLoadsNewCatalog(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		be := faultbackend.Wrap(backend.Memory())
		e := New(Config{Backend: be, Prefix: "replica-newer"})
		entered, resume := make(chan struct{}), make(chan struct{})
		be.Add(faultbackend.Rule{Kind: faultbackend.ReadVersioned, Times: 1, After: func(faultbackend.Op, []byte) {
			close(entered)
			<-resume
		}})
		first, second := make(chan error, 1), make(chan error, 1)
		ctx := t.Context()
		go func() { first <- e.RefreshReplica(ctx) }()
		<-entered

		ix := bucketindex.Index{Generation: bucketindex.Generation{Term: 2, Counter: 1}}
		// Write directly so the racing catalog publication does not enter the read gate.
		require.NoError(t, be.Backend.Write(ctx, e.indexKey(), ix.AppendBinary(nil)))
		go func() { second <- e.RefreshReplica(ctx) }()
		synctest.Wait()
		close(resume)
		require.NoError(t, <-first)
		require.NoError(t, <-second)
		require.Equal(t, ix.Generation, e.generation, "the newer catalog was published before the waiter arrived")
	})
}

func TestReplicaRefreshCanceledLeaderDoesNotCancelWaiter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		be := faultbackend.Wrap(backend.Memory())
		e := New(Config{Backend: be, Prefix: "replica-retry"})
		ctx := t.Context()
		firstCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		entered := make(chan struct{})
		be.Add(faultbackend.Rule{
			Kind: faultbackend.ReadVersioned, Times: 1, Err: context.Canceled,
			Before: func(faultbackend.Op) {
				close(entered)
				<-firstCtx.Done()
			},
		})
		first, second := make(chan error, 1), make(chan error, 1)
		go func() { first <- e.RefreshReplica(firstCtx) }()
		<-entered
		go func() { second <- e.RefreshReplica(ctx) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-first, context.Canceled)
		require.NoError(t, <-second)
		require.False(t, e.IndexFenced())
	})
}
