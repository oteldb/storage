package block

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/encoding/compress"
)

func TestScanCacheCoalescesReaders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rows := gen(4, 40, func(r *rand.Rand, _, _ int) float64 { return r.Float64() }, 17)
	be := backendtest.NewByteCounter(writeRangedPart(t, rows, true, WithSortKey("ts"),
		WithGranuleSize(16), WithCompressBlockBytes(64), WithCompression(compress.AlgorithmZSTD)))
	const capacity = 1 << 20
	cache := NewScanCache(capacity)

	r, err := OpenPart(ctx, be, "p", WithScanCache(cache))
	require.NoError(t, err)
	defer r.Close()
	be.Reset()
	read := func(r *PartReader) error {
		d, err := r.ColumnBlocks(ctx, "ts")
		if err != nil {
			return err
		}
		defer d.Close()
		for _, blk := range []int{0, d.NumBlocks() - 1, 0} {
			got, err := d.DecodeInt64(blk)
			if err != nil {
				return err
			}
			lo := blk * d.BlockRows()
			if !slices.Equal(rows.ts[lo:lo+len(got)], got) {
				return errors.Errorf("cached block %d returned different timestamps", blk)
			}
		}
		return nil
	}
	require.NoError(t, read(r))
	coldReads := be.Reads()
	require.Positive(t, coldReads)
	require.NoError(t, read(r))
	assert.Equal(t, coldReads, be.Reads())
	assert.Positive(t, cache.Stats().Hits)

	d, err := r.ColumnBlocks(ctx, "ts")
	require.NoError(t, err)
	defer d.Close()
	before := cache.Stats()
	walk := newWalkStreams(d.streams.dir, d.streams.comp)
	_, err = walk.granule(0)
	walk.release()
	require.NoError(t, err)
	assert.Equal(t, before, cache.Stats(), "pooled scratch must not borrow a cached frame")

	// Reopen to put concurrent requests against a cold generation.
	other, err := OpenPart(ctx, be, "p", WithScanCache(cache))
	require.NoError(t, err)
	defer other.Close()
	be.Reset()
	start := make(chan struct{})
	failures := make(chan error, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			<-start
			failures <- read(other)
		})
	}
	close(start)
	wg.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	assert.Equal(t, coldReads, be.Reads())
	assert.LessOrEqual(t, cache.Stats().Bytes, int64(capacity))
}

func TestScanCacheDoesNotRetainRequestContext(t *testing.T) {
	t.Parallel()
	rows := gen(4, 40, func(r *rand.Rand, _, _ int) float64 { return r.Float64() }, 17)
	be := writeRangedPart(t, rows, true, WithSortKey("ts"), WithGranuleSize(16),
		WithCompressBlockBytes(64), WithCompression(compress.AlgorithmZSTD))
	r, err := OpenPart(t.Context(), contextRangeBackend{Backend: be}, "p", WithScanCache(NewScanCache(1<<20)))
	require.NoError(t, err)
	defer r.Close()
	ctx, cancel := context.WithCancel(t.Context())
	first, err := r.ColumnBlocks(ctx, "ts")
	require.NoError(t, err)
	defer first.Close()
	cancel()
	_, err = first.DecodeInt64(0)
	require.ErrorIs(t, err, context.Canceled)
	next, err := r.ColumnBlocks(t.Context(), "ts")
	require.NoError(t, err)
	defer next.Close()
	got, err := next.DecodeInt64(0)
	require.NoError(t, err)
	assert.Equal(t, rows.ts[:len(got)], got)
}
