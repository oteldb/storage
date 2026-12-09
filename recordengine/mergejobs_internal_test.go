package recordengine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/signal"
)

type mergeManifestGate struct {
	*file.File

	arrive chan<- struct{}
	resume <-chan struct{}
}

func (b *mergeManifestGate) WriteDeferred(ctx context.Context, key string, data []byte) error {
	if b.arrive != nil && strings.HasSuffix(key, "/manifest") {
		b.arrive <- struct{}{}
		select {
		case <-b.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.File.WriteDeferred(ctx, key, data)
}

func TestMergeJobsShareWorkspaceAndKeepRowOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		jobs   int
		hybrid bool
	}{
		{name: "horizontal/one job fits", jobs: 1},
		{name: "horizontal/two jobs fit", jobs: 2},
		{name: "hybrid/one job fits", jobs: 1, hybrid: true},
		{name: "hybrid/two jobs fit", jobs: 2, hybrid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			gate := &mergeManifestGate{File: be}
			buildPool := memlimit.NewPool(256 << 20)
			e := New(Config{
				Schema: streamedSchema, Backend: gate, Prefix: "t/concurrent",
				VerticalMerge: tc.hybrid, MergeMemoryBytes: 512 << 20,
				MinFreeBytes: -1, MinFreeInodes: -1,
				FlushAdmission: buildPool.Acquire,
			})
			e.mergeCap = 32 << 20
			ctx := t.Context()
			t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
			id := signal.Series{}
			for day := 1; day <= 3; day++ {
				for part := range 2 {
					b := Batch{
						Stream: id.Hash(), Identity: func() signal.Series { return id },
						Ts:   []int64{int64(day) * streamedDay},
						Ints: [][]int64{{1}, {int64(part)}}, Bytes: make([][][]byte, 6),
					}
					for k := range b.Bytes {
						b.Bytes[k] = [][]byte{nil}
					}
					b.Bytes[0][0] = fmt.Appendf(nil, "day%d part%d", day, part)
					_, err := e.AppendBatch(&b, AppendLimits{})
					require.NoError(t, err)
					require.NoError(t, e.Flush(ctx))
				}
			}
			want := rowsByStream(t, e.parts, minInt64)
			// Bound the workspace by the size of one or two independently planned jobs.
			opts := MergeOptions{Background: true, Parallelism: 2}
			plan := e.planMergePath(ctx, e.parts[:2], e.mergeCap, true)
			pool := memlimit.NewPool(int64(tc.jobs) * plan.bytes)
			e.cfg.MergeAdmission = poolAdmission(pool)
			if tc.jobs == 2 {
				arrive, resume := make(chan struct{}, 2), make(chan struct{})
				gate.arrive, gate.resume = arrive, resume
				done := make(chan error, 1)
				go func() {
					_, err := e.MergeStep(ctx, opts)
					done <- err
				}()
				// Time only the synchronization assertion. Slow filesystem setup and
				// merges finishing after the barrier do not share its deadline.
				barrier, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				for range 2 {
					select {
					case <-arrive:
					case <-barrier.Done():
						close(resume)
						<-done
						t.Fatal("both writers did not reach the publication barrier")
					}
				}
				close(resume)
				require.NoError(t, <-done)
				gate.arrive = nil
			} else {
				changed, err := e.MergeStep(ctx, opts)
				require.NoError(t, err)
				require.True(t, changed)
			}
			require.Len(t, e.parts, 6-tc.jobs)
			require.Equal(t, want, rowsByStream(t, e.parts, minInt64))
			require.Empty(t, unindexedParts(t, e))
			release, ok := pool.TryAcquire(pool.Total())
			require.True(t, ok, "all reservations must be returned")
			release()
		})
	}
}
