//go:build oteldb_metric_series_ids_64

package engine

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/internal/vfs"
	"github.com/oteldb/storage/internal/vfs/faultfs"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func newAssignedWALRecoveryFixture(t *testing.T, fs *faultfs.FS, segmentBytes int) (*Engine, Config) {
	t.Helper()
	be, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	return openAssignedWALRecoveryFixture(t, be, fs, segmentBytes)
}

func openAssignedWALRecoveryFixture(t *testing.T, be backend.Backend, fs *faultfs.FS, segmentBytes int) (*Engine, Config) {
	t.Helper()
	writer, err := wal.CreateFS(fs, segmentBytes)
	require.NoError(t, err)
	cfg := Config{Backend: be, Prefix: "assigned-wal-recovery", WAL: writer, DiskSeries: true,
		MetricSeriesChunks: true, SeparateSeries: true, AsyncPressureFlush: true, PressureGenerations: 2,
		ResidentHeadBytes: 16 << 20, HeadRotationBytes: 1 << 20}
	e := New(cfg)
	require.NoError(t, e.LoadParts(t.Context()))
	require.NotZero(t, e.metricFeatures&bucketindex.MetricFeatureAssignedWALReuse)
	t.Cleanup(func() { _ = e.CloseWAL() })
	return e, cfg
}

func appendAssignedRecoveryPoint(t *testing.T, e *Engine, s signal.Series, ts int64) {
	t.Helper()
	ok, err := e.Append(s, ts, float64(ts))
	require.NoError(t, err)
	require.True(t, ok)
}

func materializeRecoveryWAL(t *testing.T, fs vfs.FS) string {
	t.Helper()
	dir := t.TempDir()
	entries, err := fs.ReadDir(".")
	require.NoError(t, err)
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		raw, err := fs.ReadFile(entry.Name())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, entry.Name()), raw, 0o600))
	}
	return dir
}

func countAssignedRecoveryWAL(t *testing.T, dir string, epoch uint64) (registrations, samples int) {
	t.Helper()
	require.NoError(t, wal.ReplayDirFrom(dir, epoch, wal.Handlers{
		OnMetricRegistration: func(signal.MetricSeriesID, signal.Series) error {
			registrations++
			return nil
		},
		OnMetricSamples: func(_ signal.MetricSeriesID, ts []int64, _, _ []float64) error {
			samples += len(ts)
			return nil
		},
	}))
	return registrations, samples
}

func assertRecoveredAssignedPoints(t *testing.T, cfg Config, dir string, s signal.Series, timestamps []int64) {
	t.Helper()
	cfg.WAL = nil
	e := New(cfg)
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
	require.NoError(t, e.LoadParts(t.Context()))
	require.NoError(t, e.Replay(t.Context(), dir))
	id := assignedKey(signal.MetricFingerprint(s.AppendHashInput(nil)))
	actual, ok := e.head.series.Get(id)
	require.True(t, ok)
	require.True(t, actual.Equal(s))
	buf := e.head.sampleBuffer(id)
	require.NotNil(t, buf)
	require.Equal(t, timestamps, buf.ts)
	want := make([]float64, len(timestamps))
	for i, ts := range timestamps {
		want[i] = float64(ts)
	}
	require.Equal(t, want, buf.values)
}

var (
	errAssignedWALUnlink = errors.New("injected WAL unlink failure")
	errAssignedWALSync   = errors.New("injected defining segment sync failure")
)

func TestAssignedWALRecoversCatalogBindingAfterCheckpointAndRetention(t *testing.T) {
	t.Parallel()
	for _, failUnlink := range []bool{false, true} {
		name := "checkpoint"
		if failUnlink {
			name = "checkpoint-unlink-fails"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fs := faultfs.New()
			e, cfg := newAssignedWALRecoveryFixture(t, fs, 1)
			s := stagedTestSeries("recoverable")
			appendAssignedRecoveryPoint(t, e, s, 100)
			if failUnlink {
				fs.Add(faultfs.Rule{Op: faultfs.OpRemove, Match: func(c faultfs.Call) bool {
					return strings.HasSuffix(c.Name, ".wal")
				}, Times: 1, Err: errAssignedWALUnlink})
			}
			err := e.Flush(t.Context())
			if failUnlink {
				require.ErrorIs(t, err, errAssignedWALUnlink)
			} else {
				require.NoError(t, err)
			}
			appendAssignedRecoveryPoint(t, e, s, 200)
			appendAssignedRecoveryPoint(t, e, s, 300)
			require.NoError(t, cfg.WAL.Sync())

			// Expiring the original numeric part must leave the series binding visible.
			_, err = e.MergeSamplesStep(t.Context(), MergeOptions{RetainFrom: 150})
			require.NoError(t, err)
			require.Zero(t, e.PartCount())

			dir := materializeRecoveryWAL(t, fs.Crash())
			regs, samples := countAssignedRecoveryWAL(t, dir, e.flushedEpoch)
			require.Zero(t, regs)
			require.Equal(t, 2, samples)
			assertRecoveredAssignedPoints(t, cfg, dir, s, []int64{200, 300})
		})
	}
}

func TestAssignedWALRegistrationAcrossRotations(t *testing.T) {
	t.Parallel()
	for _, failSync := range []bool{false, true} {
		name := "healthy-rotation"
		if failSync {
			name = "rotation-sync-fails"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fs := faultfs.New()
			e, cfg := newAssignedWALRecoveryFixture(t, fs, 1)
			s := stagedTestSeries("not-published")
			appendAssignedRecoveryPoint(t, e, s, 100)
			epoch := cfg.WAL.Epoch()
			require.Empty(t, e.seriesTable.bindings())
			require.Equal(t, 1, cfg.WAL.Seq())
			if failSync {
				fs.Add(faultfs.Rule{Op: faultfs.OpSync, Err: errAssignedWALSync, Times: 1})
				ok, err := e.Append(s, 150, 150)
				require.ErrorIs(t, err, errAssignedWALSync)
				require.False(t, ok)
			}
			appendAssignedRecoveryPoint(t, e, s, 200)
			require.Equal(t, epoch, cfg.WAL.Epoch())
			require.Equal(t, 2, cfg.WAL.Seq())
			if failSync {
				require.ErrorIs(t, cfg.WAL.Sync(), errAssignedWALSync)
			}
			require.NoError(t, cfg.WAL.Sync())

			// A process restart sees both files. A power cut loses the segment whose fsync failed.
			regs, samples := countAssignedRecoveryWAL(t, materializeRecoveryWAL(t, fs), 0)
			wantAtCrash := []int64{100, 200}
			if failSync {
				require.Equal(t, 2, regs, "the newer segment needs an independent definition")
				wantAtCrash = []int64{200}
			} else {
				require.Equal(t, 1, regs)
			}
			require.Equal(t, 2, samples)
			assertRecoveredAssignedPoints(t, cfg, materializeRecoveryWAL(t, fs.Crash()), s, wantAtCrash)
		})
	}
}

var errAssignedWALTestCAS = errors.New("injected catalog CAS error")

type assignedWALTestBackend struct {
	*backendfile.File

	fail        atomic.Bool
	failConfirm atomic.Bool
	land        bool
}

func (b *assignedWALTestBackend) CompareAndSwap(ctx context.Context, key string, expected backend.Version,
	data []byte,
) (backend.Version, bool, error) {
	if !strings.HasSuffix(key, "/"+bucketindex.Object) || !b.fail.Swap(false) {
		return b.File.CompareAndSwap(ctx, key, expected, data)
	}
	if b.land {
		if version, ok, err := b.File.CompareAndSwap(ctx, key, expected, data); err != nil || !ok {
			return version, ok, err
		}
		b.failConfirm.Store(true)
	}
	return backend.VersionAbsent, false, errAssignedWALTestCAS
}

func (b *assignedWALTestBackend) ReadVersioned(ctx context.Context, key string) ([]byte, backend.Version, error) {
	if strings.HasSuffix(key, "/"+bucketindex.Object) && b.failConfirm.Swap(false) {
		return nil, backend.VersionAbsent, errAssignedWALTestCAS
	}
	return b.File.ReadVersioned(ctx, key)
}

func TestAssignedWALUnconfirmedCatalogRequiresRegistration(t *testing.T) {
	t.Parallel()
	for _, land := range []bool{false, true} {
		name := "not-committed"
		if land {
			name = "committed-without-confirmation"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			be, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			fault := &assignedWALTestBackend{File: be, land: land}
			fs := faultfs.New()
			e, cfg := openAssignedWALRecoveryFixture(t, fault, fs, 1)
			s := stagedTestSeries("ambiguous")
			appendAssignedRecoveryPoint(t, e, s, 100)
			fault.fail.Store(true)
			require.ErrorIs(t, e.Flush(t.Context()), errAssignedWALTestCAS)
			appendAssignedRecoveryPoint(t, e, s, 200)
			require.NoError(t, cfg.WAL.Sync())
			dir := materializeRecoveryWAL(t, fs.Crash())
			regs, samples := countAssignedRecoveryWAL(t, dir, 1)
			require.Equal(t, 1, regs, "an ambiguous CAS does not grant catalog coverage")
			require.Equal(t, 1, samples)
			want := []int64{100, 200}
			if land {
				want = want[1:]
			}
			assertRecoveredAssignedPoints(t, cfg, dir, s, want)
		})
	}
}

func TestAssignedWALCatalogAliasSurvivesCompaction(t *testing.T) {
	t.Parallel()
	fs := faultfs.New()
	e, cfg := newAssignedWALRecoveryFixture(t, fs, 1)
	ctx := t.Context()
	s := stagedTestSeries("catalog-alias")
	const alias = signal.MetricCollisionBit + 1
	var payload bytes.Buffer
	w := wal.NewWriter(&payload)
	require.NoError(t, w.WriteMetricRegistration(alias, s))
	require.NoError(t, w.WriteMetricSamples(alias, []int64{100}, []float64{1}, nil))
	require.NoError(t, e.ApplyReplicatedContext(ctx, payload.Bytes()))
	require.NoError(t, e.Flush(ctx))
	appendAssignedRecoveryPoint(t, e, stagedTestSeries("other-series"), 110)
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.seriesTable.roots, 2)
	appendAssignedRecoveryPoint(t, e, s, 200)
	require.NoError(t, cfg.WAL.Sync())
	changed, err := e.MergeSeriesStep(ctx, false)
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, e.seriesTable.roots, 1)
	dir := materializeRecoveryWAL(t, fs.Crash())
	regs, samples := countAssignedRecoveryWAL(t, dir, e.flushedEpoch)
	require.Zero(t, regs)
	require.Equal(t, 1, samples)

	cfg.WAL = nil
	recovered := New(cfg)
	t.Cleanup(func() { require.NoError(t, recovered.CloseWAL()) })
	require.NoError(t, recovered.LoadParts(ctx))
	require.NoError(t, recovered.Replay(ctx, dir))
	key := assignedKey(alias)
	actual, ok := recovered.head.series.Get(key)
	require.True(t, ok)
	require.True(t, actual.Equal(s))
	require.Equal(t, []int64{200}, recovered.head.sampleBuffer(key).ts)
	require.Contains(t, recovered.assignedAliases[signal.MetricFingerprint(s.AppendHashInput(nil))], alias)
}

func TestAssignedWALRejectsMissingOrConflictingCatalogBinding(t *testing.T) {
	t.Parallel()
	for _, conflict := range []bool{false, true} {
		name := "missing"
		if conflict {
			name = "conflicting"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fs := faultfs.New()
			e, cfg := newAssignedWALRecoveryFixture(t, fs, 1)
			const id = signal.MetricCollisionBit + 1
			if conflict {
				roots := make([]*seriesRootHandle, 0, 2)
				for _, name := range []string{"s-first", "s-second"} {
					prefix := cfg.Prefix + "/" + name
					descriptor := stagedTestSeries(name).AppendHashInput(nil)
					run, err := seriestable.WriteAssigned(t.Context(), cfg.Backend, prefix,
						[]seriesindex.MetricIdentity{{ID: id, Descriptor: descriptor}}, nil)
					require.NoError(t, err)
					roots = append(roots, &seriesRootHandle{
						binding: bucketindex.SeriesRoot{Prefix: prefix, ManifestDigest: run.Digest()}, run: run,
					})
				}
				e.mu.Lock()
				e.seriesTable = newSeriesSnapshot(roots)
				e.assignedHighWater.Store(uint64(id))
				err := e.updateIndexLocked(t.Context())
				e.mu.Unlock()
				require.NoError(t, err)
			}
			var frame bytes.Buffer
			encoder := wal.NewWriter(&frame)
			require.NoError(t, encoder.WriteMetricSamples(id, []int64{100}, []float64{1}, nil))
			require.NoError(t, cfg.WAL.WriteFrames(frame.Bytes()))
			require.NoError(t, cfg.WAL.Sync())
			dir := materializeRecoveryWAL(t, fs.Crash())

			cfg.WAL = nil
			recovered := New(cfg)
			t.Cleanup(func() { require.NoError(t, recovered.CloseWAL()) })
			require.NoError(t, recovered.LoadParts(t.Context()))
			err := recovered.Replay(t.Context(), dir)
			require.ErrorIs(t, err, wal.ErrCorrupt)
			require.ErrorContains(t, err, name)
			require.Zero(t, recovered.HeadSampleCount())
		})
	}
}
