package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/faultbackend"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/wal"
)

// coverageFaultBackend preserves ranges while routing test reads through injected faults.
type coverageFaultBackend struct{ *faultbackend.Backend }

func (b coverageFaultBackend) ReadAt(ctx context.Context, key string, offset, n int64) ([]byte, error) {
	return backend.ReadViewAt(ctx, b.Backend, key, offset, n)
}

func TestReplicaFlushCoverageTrimsOnlyCoveredHead(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name          string
		tail          bool
		withoutProof  bool
		missingColumn bool
		twoFlushes    bool
	}{
		{name: "covered without sample reads"},
		{name: "uncovered tail", tail: true},
		{name: "missing optional proof", withoutProof: true},
		{name: "missing sample column", missingColumn: true},
		{name: "adjacent flush intervals", twoFlushes: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			w, err := wal.Create(t.TempDir(), 0)
			require.NoError(t, err)
			t.Cleanup(func() { _ = w.Close() })
			cfg := Config{
				Backend: be, Prefix: "coverage", WriterID: "primary", WAL: w,
				Term: func() uint64 { return 7 }, DiskSeries: true,
				SeparateSeries: true, MetricSeriesChunks: true, PrivateSeriesBackend: true,
				AsyncPressureFlush: true, PressureGenerations: 2, ResidentHeadBytes: 64 << 20,
				HeadRotationBytes: 32 << 20, MaxPartBytes: 64,
			}
			owner := New(cfg)
			checked := faultbackend.Wrap(be)
			cfg.Backend, cfg.WAL, cfg.WriterID = coverageFaultBackend{checked}, nil, "replica"
			cfg.Term = func() uint64 { return 0 }
			replica := New(cfg)
			s := stagedTestSeries("coverage")
			write := func(ts ...int64) {
				t.Helper()
				values := make([]float64, len(ts))
				for i, tick := range ts {
					values[i] = float64(tick)
				}
				payload := primaryPayload(t, seriesRun(s, ts, values))
				wire, result, tag, err := owner.ApplyPrimaryTagged(ctx, payload, AppendLimits{})
				require.NoError(t, err)
				require.Equal(t, len(ts), result.Accepted)
				require.NoError(t, replica.ApplyReplicatedTagged(wire, tag))
			}

			write(100, 110)
			if tt.twoFlushes {
				require.NoError(t, owner.Flush(ctx))
			}
			write(120, 130)
			require.NoError(t, owner.Flush(ctx))
			require.Greater(t, len(owner.parts), 1)
			proofKey := owner.parts[0].prefix + "/" + replbatch.CoverageObject
			raw, err := be.Read(ctx, proofKey)
			require.NoError(t, err)
			proof, err := replbatch.DecodeCoverage(raw)
			require.NoError(t, err)
			require.EqualValues(t, 1, proof.Span.First)
			if tt.twoFlushes {
				require.EqualValues(t, 1, proof.Span.Last)
				require.Len(t, proof.Parts, 1)
			} else {
				require.EqualValues(t, 2, proof.Span.Last)
				require.Len(t, proof.Parts, len(owner.parts))
			}

			if tt.withoutProof {
				require.NoError(t, be.Delete(ctx, proofKey))
			}
			if tt.tail {
				write(140)
			}
			if tt.missingColumn {
				require.NoError(t, be.Delete(ctx, owner.parts[0].prefix+"/c/0"))
				require.Error(t, replica.RefreshReplica(ctx))
				require.Positive(t, replica.HeadSampleCount())
				return
			}
			if !tt.withoutProof && !tt.tail {
				checked.Add(faultbackend.Rule{Kind: faultbackend.Read, Err: errInjectedWAL, Match: func(op faultbackend.Op) bool {
					child := strings.TrimPrefix(op.Key, "coverage/")
					return !strings.HasPrefix(child, "s-") && strings.Contains(child, "/c/")
				}})
			}
			require.NoError(t, replica.RefreshReplica(ctx))
			if tt.tail {
				require.Equal(t, []int64{140}, headTS(replica.head, s))
			} else {
				require.Zero(t, replica.HeadSampleCount())
			}
			require.Equal(t, 1, replica.SeriesCount())
		})
	}
}
