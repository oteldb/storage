package engine

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/faultbackend"

	"github.com/oteldb/storage/internal/vfs/faultfs"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func primaryPayload(t *testing.T, runs ...func(w *wal.Writer) error) []byte {
	t.Helper()

	var buf bytes.Buffer

	w := wal.NewWriter(&buf)
	for _, run := range runs {
		require.NoError(t, run(w))
	}

	return buf.Bytes()
}

func seriesRun(s signal.Series, ts []int64, values []float64) func(w *wal.Writer) error {
	return func(w *wal.Writer) error {
		if err := w.WriteSeries(s.Hash(), s); err != nil {
			return err
		}

		return w.WriteSamples(s.Hash(), ts, values)
	}
}

func TestApplyPrimaryMalformedPayloadAppliesNothing(t *testing.T) {
	t.Parallel()

	e, fsys := newFaultWALEngine(t, 0)
	a, b := stagedTestSeries("a"), stagedTestSeries("b")

	payload := primaryPayload(t, seriesRun(a, []int64{10}, []float64{1}), seriesRun(b, []int64{20}, []float64{2}))

	accepted, res, err := e.ApplyPrimary(payload[:len(payload)-1], AppendLimits{})
	require.ErrorIs(t, err, wal.ErrCorrupt)
	assert.Nil(t, accepted)
	assert.Equal(t, AppendResult{}, res)
	assert.Zero(t, e.Stats().HeadSamples, "the payload's valid prefix is not applied either")
	assert.Zero(t, e.Stats().Series)
	assert.Empty(t, headTS(replayedHead(t, fsys), a), "nor logged")
}

// TestApplyPrimaryFramesCarryIdentityForAFreshReplica: a replica that joins, or restarts, between two
// writes to a series the primary already buffers still gets the series record with the second one.
func TestApplyPrimaryFramesCarryIdentityForAFreshReplica(t *testing.T) {
	t.Parallel()

	for _, logged := range []bool{false, true} {
		t.Run(fmt.Sprintf("WAL=%v", logged), func(t *testing.T) {
			t.Parallel()

			primary := New(Config{})
			if logged {
				primary, _ = newFaultWALEngine(t, 0)
			}

			s := stagedTestSeries("up")

			_, _, err := primary.ApplyPrimary(primaryPayload(t, seriesRun(s, []int64{10}, []float64{1})), AppendLimits{})
			require.NoError(t, err)

			accepted, _, err := primary.ApplyPrimary(primaryPayload(t, seriesRun(s, []int64{20}, []float64{2})), AppendLimits{})
			require.NoError(t, err)

			fresh := New(Config{})
			require.NoError(t, fresh.ApplyReplicated(accepted))
			assert.Equal(t, []int64{20}, headTS(fresh.head, s))
		})
	}
}

func TestApplyPrimaryTagsOnlyAcceptedBatches(t *testing.T) {
	t.Parallel()

	term := uint64(7)
	e := New(Config{Term: func() uint64 { return term }})
	s := stagedTestSeries("up")
	payload := primaryPayload(t, seriesRun(s, []int64{10}, []float64{1}))
	_, _, first, err := e.ApplyPrimaryTagged(t.Context(), payload, AppendLimits{})
	require.NoError(t, err)
	require.EqualValues(t, 1, first.Sequence)

	_, _, failed, err := e.ApplyPrimaryTagged(t.Context(), payload[:len(payload)-1], AppendLimits{})
	require.Error(t, err)
	require.Empty(t, failed)
	_, _, second, err := e.ApplyPrimaryTagged(t.Context(), payload, AppendLimits{})
	require.NoError(t, err)
	require.EqualValues(t, 2, second.Sequence)
	require.Equal(t, first.Stream, second.Stream)

	term++
	_, _, next, err := e.ApplyPrimaryTagged(t.Context(), payload, AppendLimits{})
	require.NoError(t, err)
	require.Equal(t, term, next.Term)
	require.EqualValues(t, 1, next.Sequence)
	require.NotEqual(t, second.Stream, next.Stream)
}

func TestPrimaryWALOmitsOnlyDescriptorsFromTheSameSegment(t *testing.T) {
	t.Parallel()

	e, fsys := newFaultWALEngine(t, 0)
	e.cfg.WAL.SetEpoch(1)
	s := stagedTestSeries("up")
	payload := func(ts int64) []byte {
		return primaryPayload(t, seriesRun(s, []int64{ts}, []float64{1}))
	}
	// A promoted replica can have an identity in RAM without a local WAL record.
	require.NoError(t, e.ApplyReplicated(payload(5)))
	for _, ts := range []int64{10, 20, 30} {
		if ts == 30 {
			_, err := e.cfg.WAL.Seal(2)
			require.NoError(t, err)
		}
		wire, result, err := e.ApplyPrimary(payload(ts), AppendLimits{})
		require.NoError(t, err)
		require.Equal(t, 1, result.Accepted)
		fresh := New(Config{})
		require.NoError(t, fresh.ApplyReplicated(wire))
		require.Equal(t, []int64{ts}, headTS(fresh.head, s), "every wire batch is self-contained")
	}
	entries, err := fsys.ReadDir(".")
	require.NoError(t, err)
	var segments int
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".wal") {
			continue
		}
		segments++
		data, err := fsys.ReadFile(entry.Name())
		require.NoError(t, err)
		var descriptors int
		require.NoError(t, wal.Replay(data, wal.Handlers{
			OnSeries: func(_ signal.SeriesID, _ signal.Series) error {
				descriptors++
				return nil
			},
		}))
		require.Equal(t, 1, descriptors, "each segment reintroduces the identity exactly once")
	}
	require.Equal(t, 2, segments)
	require.Equal(t, []int64{10, 20, 30}, headTS(replayedHead(t, fsys), s))
}

func TestPrimaryWALRelogsDescriptorsAfterRotation(t *testing.T) {
	t.Parallel()

	fsys := faultfs.New()
	writer, err := wal.CreateFS(fsys, 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	e := New(Config{WAL: writer})
	s := stagedTestSeries("rotation")
	for _, ts := range []int64{10, 20} {
		payload := primaryPayload(t, seriesRun(s, []int64{ts}, []float64{1}))
		_, result, err := e.ApplyPrimary(payload, AppendLimits{})
		require.NoError(t, err)
		require.Equal(t, 1, result.Accepted)
	}
	entries, err := fsys.ReadDir(".")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	for _, entry := range entries {
		data, err := fsys.ReadFile(entry.Name())
		require.NoError(t, err)
		fresh := New(Config{})
		require.NoError(t, fresh.ApplyReplicated(data))
		require.Len(t, headTS(fresh.head, s), 1)
	}
}

// TestStagedWriteAgesHeadFromAdmission: a write that fills an empty head starts the head's age when it
// is admitted, not when its log write returns, so a slow disk does not make the head look younger.
func TestStagedWriteAgesHeadFromAdmission(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		e, fsys := newFaultWALEngine(t, 0)

		const logLatency = time.Minute

		fsys.Add(faultfs.Rule{
			Op:     faultfs.OpWrite,
			Match:  func(c faultfs.Call) bool { return strings.HasSuffix(c.Name, ".wal") },
			Before: func(faultfs.Call) { time.Sleep(logLatency) },
		})

		_, err := e.Append(stagedTestSeries("up"), 10, 1)
		require.NoError(t, err)

		assert.GreaterOrEqual(t, e.head.age(), logLatency)
	})
}

// FuzzApplyPrimaryReplicatesHead drives the primary path through the admission limits — overflow
// routing included — with repeated and sampled runs of a series in one payload, with and without a
// log. detach flushes the heads before the payloads its bits select. The primary must admit each run as
// appending it directly would, and its accepted frames must rebuild its head on a replica that saw every
// write, and on a fresh one the write's own series.
func FuzzApplyPrimaryReplicatesHead(f *testing.F) {
	f.Add([]byte{1, 1, 10, 20, 5, 2, 0, 30, 31, 32, 1, 0, 3, 4, 50, 3, 1, 60, 1, 2}, uint8(20), uint8(3), uint8(2), uint8(30), true, uint16(0))
	f.Add([]byte{0, 0, 0, 0, 0, 7, 1, 255, 7, 0}, uint8(0), uint8(0), uint8(0), uint8(0), false, uint16(0))
	f.Add([]byte{1, 0, 1, 2, 3}, uint8(0), uint8(0), uint8(0), uint8(2), true, uint16(0))
	f.Add([]byte{
		1, 0, 10, 11, 12, 1, 0, 13, 14, 15, 1, 0, 16, 17, 18,
		1, 0, 20, 21, 22, 2, 1, 23, 24, 25,
	}, uint8(0), uint8(2), uint8(0), uint8(0), true, uint16(0b10))

	f.Fuzz(func(t *testing.T, script []byte, ooo, maxSeries, softSeries, inFlight uint8, logged bool, detach uint16) {
		limits := AppendLimits{
			MaxSeries:        int64(maxSeries % 8),
			MaxSeriesSoft:    int64(softSeries % 8),
			MaxInFlightBytes: int64(inFlight) * SampleBytes,
			Overflow:         func(signal.Series) signal.Series { return stagedTestSeries("overflow") },
		}

		var fsys *faultfs.FS

		primary := New(Config{OOOWindow: int64(ooo)})
		if logged {
			primary, fsys = newFaultWALEngine(t, int64(ooo))
		}

		direct := New(Config{OOOWindow: int64(ooo)})
		replica := New(Config{})

		k := 0

		// Each run is 5 bytes: series, sampled, three timestamps; each payload is 3 runs.
		for payloadRuns := range slices.Chunk(script, 15) {
			if detach&(1<<(k%16)) != 0 {
				primary.head.detach()
				direct.head.detach()
				replica.head.detach()
			}

			k++

			var (
				buf  bytes.Buffer
				want AppendResult
			)

			w := wal.NewWriter(&buf)

			for r := range slices.Chunk(payloadRuns, 5) {
				if len(r) < 5 {
					break
				}

				s := stagedTestSeries(fmt.Sprintf("s%d", r[0]%5))
				ts := []int64{int64(r[2]), int64(r[3]), int64(r[4])}
				values := []float64{float64(r[2]), float64(r[3]), float64(r[4])}
				ids := []signal.SeriesID{s.Hash(), s.Hash(), s.Hash()}

				var sf []float64
				if r[1]&1 == 1 {
					sf = []float64{float64(1 + r[2]%2), float64(1 + r[3]%2), float64(1 + r[4]%2)}
				}

				require.NoError(t, w.WriteSeries(s.Hash(), s))

				if sf != nil {
					require.NoError(t, w.WriteSamplesSF(s.Hash(), ts, values, sf))
				} else {
					require.NoError(t, w.WriteSamples(s.Hash(), ts, values))
				}

				got, err := direct.AppendBatch(ids, ts, values, sf, func(int) signal.Series { return s }, limits)
				require.NoError(t, err)

				want.Accepted += got.Accepted
				want.RejectedOOO += got.RejectedOOO
				want.RejectedCardinality += got.RejectedCardinality
				want.RejectedBytes += got.RejectedBytes
				want.Overflowed += got.Overflowed
			}

			accepted, res, err := primary.ApplyPrimary(buf.Bytes(), limits)
			require.NoError(t, err)
			require.Equal(t, want, res)
			require.Equal(t, snapshotHead(direct.head), snapshotHead(primary.head))

			require.NoError(t, replica.ApplyReplicated(accepted))
			require.Equal(t, snapshotHead(primary.head), snapshotHead(replica.head))

			fresh := New(Config{})
			require.NoError(t, fresh.ApplyReplicated(accepted))

			require.Equal(t, int64(res.Accepted)*SampleBytes, fresh.head.bytes,
				"a fresh replica keeps every accepted sample")
		}

		if logged && detach == 0 {
			require.Equal(t, snapshotHead(primary.head), snapshotHead(replayedHead(t, fsys)))
		}
	})
}

// TestFailedFlushKeepsHeadAgeAcrossStagedAppend: a staged append that refills the head a flush has
// detached starts a new age, and the flush failing must give the head back the older one.
func TestFailedFlushKeepsHeadAgeAcrossStagedAppend(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fsys := faultfs.New()

		w, err := wal.CreateFS(fsys, 0)
		require.NoError(t, err)
		t.Cleanup(func() { _ = w.Close() })

		be := faultbackend.Wrap(backend.Memory())
		e := New(Config{WAL: w, Backend: be, Prefix: "t/m"})
		s := stagedTestSeries("up")

		_, err = e.Append(s, 100, 1)
		require.NoError(t, err)

		gate := faultbackend.NewGate()
		be.Add(gate.Rule(faultbackend.Write, nil))

		errFlush := errors.New("injected part write failure")
		for _, kind := range []faultbackend.Kind{faultbackend.Write, faultbackend.PutIfAbsent, faultbackend.CompareAndSwap} {
			be.Add(faultbackend.Rule{Kind: kind, Err: errFlush})
		}

		var (
			wg       sync.WaitGroup
			flushErr error
		)

		wg.Go(func() { flushErr = e.Flush(context.Background()) })

		gate.Await(t)

		const lag = time.Minute

		time.Sleep(lag)

		_, err = e.Append(s, 200, 2)
		require.NoError(t, err)

		gate.Release()
		wg.Wait()
		require.ErrorIs(t, flushErr, errFlush)

		assert.EqualValues(t, 2, e.Stats().HeadSamples)
		assert.GreaterOrEqual(t, e.head.age(), lag, "the head is as old as its first sample")
	})
}

func TestApplyPrimaryDecodesBeforeWriterAdmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := New(Config{})
		s := stagedTestSeries("decode")
		payload := primaryPayload(t, seriesRun(s, []int64{10}, []float64{1}))
		e.mu.LockWriter()
		defer e.mu.UnlockWriter()

		// A malformed frame needs no head admission, even while a writer owns the engine.
		p := primaryPreparation{seen: make(map[signal.SeriesID]signal.Series)}
		accepted, res, err := e.applyPreparedPrimary(t.Context(), payload[:len(payload)-1], AppendLimits{}, &p, nil, true)
		require.ErrorIs(t, err, wal.ErrCorrupt)
		require.Empty(t, accepted)
		require.Equal(t, AppendResult{}, res)
	})
}

func TestPreparedPrimaryMatchesOrderedAdmission(t *testing.T) {
	t.Parallel()
	ordered := New(Config{OOOWindow: 3})
	prepared := New(Config{OOOWindow: 3})
	s, other := stagedTestSeries("known"), stagedTestSeries("rejected")
	id := s.Hash()
	p := primaryPreparation{seen: make(map[signal.SeriesID]signal.Series)}
	limits := AppendLimits{MaxSeries: 1, MinTimestamp: 5, EnforceMinTimestamp: true}
	for _, data := range [][]byte{
		primaryPayload(t, seriesRun(s, []int64{10}, []float64{5})),
		primaryPayload(t, func(w *wal.Writer) error {
			return w.WriteCounterStart(id, 20, 30)
		}, func(w *wal.Writer) error {
			if err := w.WriteSeries(id, s); err != nil {
				return err
			}
			return w.WriteSamplesSF(id, []int64{30, 2, 15}, []float64{5, 6, 7}, []float64{4, 4, 4})
		}, seriesRun(other, []int64{30}, []float64{1})),
	} {
		wantFrames, want, err := ordered.ApplyPrimary(data, limits)
		require.NoError(t, err)
		gotFrames, got, err := prepared.applyPreparedPrimary(t.Context(), data, limits, &p, nil, true)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, wantFrames, gotFrames)
		clear(p.seen)
		clear(p.runs)
		p.runs = p.runs[:0]
	}
	require.Equal(t, []int64{10, 20, 30}, headTS(prepared.head, s))
}

func TestApplyPrimaryLocalPreservesAdmissionAndRecovery(t *testing.T) {
	t.Parallel()
	for _, logged := range []bool{false, true} {
		t.Run(fmt.Sprintf("WAL=%v", logged), func(t *testing.T) {
			t.Parallel()
			e := New(Config{DiskSeries: true})
			var fsys *faultfs.FS
			if logged {
				e, fsys = newFaultWALEngine(t, 0)
			}
			s := stagedTestSeries("up")
			for _, timestamp := range []int64{10, 20} {
				result, err := e.ApplyPrimaryLocal(t.Context(),
					primaryPayload(t, seriesRun(s, []int64{timestamp}, []float64{1})), AppendLimits{})
				require.NoError(t, err)
				require.Equal(t, 1, result.Accepted)
			}
			require.Equal(t, []int64{10, 20}, headTS(e.head, s))
			if logged {
				require.Equal(t, []int64{10, 20}, headTS(replayedHead(t, fsys), s))
			}
		})
	}
}
