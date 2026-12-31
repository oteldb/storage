package file

import (
	"context"
	"io/fs"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/internal/vfs"
	"github.com/oteldb/storage/internal/vfs/faultfs"
)

func TestListAndDeleteExpiredDeadline(t *testing.T) {
	t.Parallel()

	fsys := faultfs.New()
	b := newFS(fsys)
	const key = "t1/part/manifest"
	require.NoError(t, b.Write(t.Context(), key, []byte("data")))
	before := len(fsys.Calls())

	ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()
	keys, err := b.List(ctx, "t1/")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Nil(t, keys)
	require.ErrorIs(t, b.Delete(ctx, key), context.DeadlineExceeded)
	require.ErrorIs(t, b.DeleteDeferred(ctx, key), context.DeadlineExceeded)
	assert.Empty(t, fsys.Calls()[before:])
	assert.Equal(t, []byte("data"), read(t, b, key))
}

func TestCanceledOpeningRoot(t *testing.T) {
	t.Parallel()

	fsys := faultfs.New()
	b := newFS(fsys)
	open := b.open
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b.open = func() (vfs.FS, error) {
		cancel()
		return open()
	}

	_, err := b.List(ctx, "")
	require.ErrorIs(t, err, context.Canceled)
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	require.ErrorIs(t, b.Delete(ctx, "key"), context.Canceled)
	assert.Empty(t, fsys.Calls())
}

func TestListCanceledDuringWalk(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		op    faultfs.Op
		path  string
		err   error
		reads int
	}{
		{"stat", faultfs.OpStat, "t1", nil, 0},
		{"missing prefix", faultfs.OpStat, "t1", fs.ErrNotExist, 0},
		{"removed directory", faultfs.OpReadDir, "t1", fs.ErrNotExist, 1},
		{"first child", faultfs.OpReadDir, "t1/b", nil, 2},
		{"last child", faultfs.OpReadDir, "t1/c", nil, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fsys := faultfs.New()
			b := newFS(fsys)
			for _, key := range []string{"t1/a", "t1/b/manifest", "t1/c/manifest"} {
				require.NoError(t, b.Write(t.Context(), key, nil))
			}
			before := len(fsys.Calls())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fsys.Add(faultfs.Rule{
				Op:     tt.op,
				Match:  func(c faultfs.Call) bool { return c.Name == tt.path },
				Before: func(faultfs.Call) { cancel() },
				Err:    tt.err,
			})

			keys, err := b.List(ctx, "t1/")
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, keys, "discard partial results")
			assert.Equal(t, tt.reads, countOps(fsys.Calls()[before:], faultfs.OpReadDir))
		})
	}
}

func TestDeleteCanceledDuringPruning(t *testing.T) {
	t.Parallel()

	const key = "t1/part/manifest"
	for _, tt := range []struct {
		name   string
		op     faultfs.Op
		path   string
		reads  int
		synced []string
	}{
		{"unlink", faultfs.OpRemove, key, 0, []string{"t1/part"}},
		{"check empty", faultfs.OpReadDir, "t1/part", 1, []string{"t1/part"}},
		{"rmdir", faultfs.OpRemove, "t1/part", 1, []string{"t1/part", "t1"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fsys := faultfs.New()
			b := newFS(fsys)
			require.NoError(t, b.Write(t.Context(), key, nil))
			before := len(fsys.Calls())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fsys.Add(faultfs.Rule{
				Op:     tt.op,
				Match:  func(c faultfs.Call) bool { return c.Name == tt.path },
				Before: func(faultfs.Call) { cancel() },
			})

			require.NoError(t, b.Delete(ctx, key))
			require.ErrorIs(t, ctx.Err(), context.Canceled)
			calls := fsys.Calls()[before:]
			assert.Equal(t, tt.reads, countOps(calls, faultfs.OpReadDir))
			assert.Equal(t, len(tt.synced), countOps(calls, faultfs.OpRemove))
			assert.Equal(t, tt.synced, syncDirs(calls))
			_, durable := fsys.Durable(key)
			assert.False(t, durable)
		})
	}
}
