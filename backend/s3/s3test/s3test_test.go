package s3test_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/s3"
	"github.com/oteldb/storage/backend/s3/s3test"
	"github.com/oteldb/storage/reliability"
)

func TestBackendConformance(t *testing.T) {
	t.Parallel()

	backendtest.Run(t, func(t *testing.T) backend.Backend {
		t.Helper()

		return s3test.Backend(t, "conformance", s3.WithRetry(reliability.Default()))
	})
}

func TestCaseOpensItsOwnServer(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	c := s3test.Case("case")
	require.Equal(t, "s3", c.Name)

	first, second := c.Open(t), c.Open(t)
	require.NoError(t, first.Write(ctx, "k", []byte("v")))

	_, err := second.Read(ctx, "k")
	require.ErrorIs(t, err, backend.ErrNotExist)
}

func TestSharedSeesOneBucket(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	open := s3test.Shared(t, "shared")

	require.NoError(t, open().Write(ctx, "k", []byte("v")))

	got, err := open().Read(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, []byte("v"), got)
}

func TestNativeSize(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be := s3test.Shared(t, "native-size", s3.WithRetry(reliability.Default()))()
	for _, value := range [][]byte{nil, []byte("abc")} {
		require.NoError(t, be.Write(ctx, "exists", value))
		got, known, err := backend.NativeSizeOf(ctx, be, "exists")
		require.NoError(t, err)
		require.True(t, known)
		require.EqualValues(t, len(value), got)
	}
	_, known, err := backend.NativeSizeOf(ctx, be, "missing")
	require.ErrorIs(t, err, backend.ErrNotExist)
	require.True(t, known)
}
