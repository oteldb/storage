package engine

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestFixedHeadRotationUsesSeparateCredit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e, _ := newFaultWALEngine(t, 10)
		be := &generationGateBackend{
			Backend: backend.Memory(), first: make(chan struct{}), resume: make(chan struct{}),
		}
		resume := sync.OnceFunc(func() { close(be.resume) })
		defer resume()
		e.cfg.Backend, e.cfg.Prefix = be, "rotation"
		e.cfg.DiskSeries, e.cfg.AsyncPressureFlush, e.cfg.PressureGenerations = true, true, 2
		e.cfg.ResidentHeadBytes = 1 << 30
		e.head.disk = newDiskHeadState()
		for i := range 16 {
			_, err := e.Append(benchSeries(i), 100, 1)
			require.NoError(t, err)
		}
		e.cfg.HeadRotationBytes = e.head.ownedIdentityBytes() + e.head.bytes
		require.NoError(t, e.flushResidentHead())
		<-be.first
		synctest.Wait()
		require.Len(t, e.pressureGenerations, 1)
		require.Zero(t, e.head.bytes)
		for i := range 16 {
			_, err := e.Append(benchSeries(i), 200, 2)
			require.NoError(t, err)
		}
		require.NoError(t, e.flushResidentHead())
		synctest.Wait()
		require.Len(t, e.pressureGenerations, 2)
		require.True(t, e.pressureGenerations[1].ready)
		require.Zero(t, e.flushedEpoch)
		resume()
		synctest.Wait()
		require.NoError(t, e.Close(t.Context()))
	})
}

type plannerBuildGate struct {
	*backendfile.File

	descriptor, numeric, resume chan struct{}
	descriptorOnce, numericOnce sync.Once
}

func (b *plannerBuildGate) CreateObjectDeferred(ctx context.Context, key string) (backend.ObjectWriter, error) {
	if strings.HasSuffix(key, "/series-index") {
		b.descriptorOnce.Do(func() { close(b.descriptor) })
		select {
		case <-b.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.File.CreateObjectDeferred(ctx, key)
}

func (b *plannerBuildGate) WriteDeferred(ctx context.Context, key string, data []byte) error {
	if err := b.File.WriteDeferred(ctx, key, data); err != nil {
		return err
	}
	if strings.HasSuffix(key, "/series-ref") {
		b.numericOnce.Do(func() { close(b.numeric) })
	}
	return nil
}

func TestHeadPlannerBuildsNumericWhileDescriptorsAreBlocked(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		file, err := backendfile.New(t.TempDir())
		require.NoError(t, err)
		gate := &plannerBuildGate{File: file, descriptor: make(chan struct{}), numeric: make(chan struct{}), resume: make(chan struct{})}
		resume := sync.OnceFunc(func() { close(gate.resume) })
		defer resume()
		e, fs := newFaultWALEngine(t, 10)
		e.cfg.Backend, e.cfg.Prefix = gate, "planner"
		e.cfg.DiskSeries, e.cfg.AsyncPressureFlush, e.cfg.PressureGenerations = true, true, 2
		e.cfg.SeparateSeries, e.cfg.MetricSeriesChunks = true, true
		e.cfg.ResidentHeadBytes, e.cfg.HeadRotationBytes, e.cfg.FlushMemoryBytes = 1<<30, 256<<20, 64<<20
		e.cfg.MaxPartBytes = 4 * partRowBytes
		pool := memlimit.NewPool(512 << 20)
		e.cfg.FlushAdmission, e.cfg.TryFlushAdmission = pool.Acquire, pool.TryAcquire
		e.head.disk = newDiskHeadState()
		for i := range 16 {
			_, err := e.Append(benchSeries(i), 100, 1)
			require.NoError(t, err)
		}
		done := make(chan error, 1)
		go func() { done <- e.Flush(t.Context()); close(done) }()
		defer func() {
			resume()
			<-done
		}()
		select {
		case <-gate.descriptor:
		case err := <-done:
			t.Fatalf("flush finished before reaching descriptor write: %v", err)
		}
		synctest.Wait()
		select {
		case <-gate.numeric:
		default:
			t.Fatal("numeric output did not reach its writer before descriptor completion")
		}
		require.Zero(t, e.PartCount())
		require.Zero(t, e.flushedEpoch)
		require.Len(t, replayedHead(t, fs).samples, 16)
		resume()
		require.NoError(t, <-done)
		require.Equal(t, 4, e.PartCount())
		require.NoError(t, e.LoadParts(t.Context()))
		it, err := e.Fetch(t.Context(), fetch.Request{Start: 100, End: 100})
		require.NoError(t, err)
		batches, err := fetch.Drain(t.Context(), it)
		require.NoError(t, err)
		require.Len(t, batches, 16)
		require.NoError(t, e.Close(t.Context()))
	})
}

func TestSelectiveCountFitsLargeHeadBudget(t *testing.T) {
	t.Parallel()
	e := New(Config{Backend: backend.Memory(), DiskSeries: true, ResidentHeadBytes: 1 << 30})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	in := nodeExporterInputBatch(4096, 0)
	res := in.append(e)
	require.NoError(t, res.err)
	require.Equal(t, 4096, res.result.Accepted)
	exact := func(name, value string) fetch.Matcher {
		eq := fetch.EqualMatcher{Name: name, Value: value}
		return fetch.Matcher{Name: []byte(name), Match: eq.Predicate(), Spec: &eq}
	}
	const metric = "node_cpu_seconds_total"
	host := cpuHost(0)
	for _, name := range []string{metric, "another_metric"} {
		_, err := e.Append(signal.Series{Attributes: signal.Attributes{
			{Key: []byte("__name__"), Value: signal.StringValue([]byte(name))},
			{Key: []byte("instance"), Value: signal.StringValue([]byte(host))},
		}}, cpuFixtureBase, 1)
		require.NoError(t, err)
	}

	instance, metricName := exact("instance", host), exact("__name__", metric)
	idle := fetch.EqualMatcher{Value: "idle"}.Predicate()
	notIdle := fetch.Matcher{Name: []byte("mode"), Match: func(v signal.Value) bool { return !idle(v) }}
	missing := fetch.Matcher{Name: []byte("mode"), Match: func(v signal.Value) bool { return v.Kind() == signal.KindEmpty }}

	for _, tt := range []struct {
		name     string
		matchers []fetch.Matcher
		want     int
	}{
		{name: "exact", matchers: []fetch.Matcher{instance, metricName}, want: len(cpuFixtureModes) + 1},
		{name: "negative first", matchers: []fetch.Matcher{notIdle, instance, metricName}, want: len(cpuFixtureModes)},
		{name: "negative last", matchers: []fetch.Matcher{metricName, instance, notIdle}, want: len(cpuFixtureModes)},
		{name: "absent", matchers: []fetch.Matcher{instance, metricName, missing}, want: 1},
		{name: "disjoint positives", matchers: []fetch.Matcher{metricName, instance, exact("instance", cpuHost(1)), notIdle}},
		{name: "absent metric", matchers: []fetch.Matcher{notIdle, instance, exact("__name__", "absent_metric")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b := readbudget.New(64 << 10)
			ctx := readbudget.With(t.Context(), b)
			r := fetch.Request{Start: cpuFixtureBase, End: cpuFixtureBase, Matchers: tt.matchers}
			count, err := e.Count(ctx, r)
			require.NoError(t, err)
			require.Equal(t, tt.want, count)
			series, err := e.Series(ctx, r)
			require.NoError(t, err)
			require.Len(t, series, tt.want)
			require.EqualValues(t, 64<<10, b.Remaining())
		})
	}
}
