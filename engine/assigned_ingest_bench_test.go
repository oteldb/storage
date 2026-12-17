//go:build oteldb_metric_series_ids_64

package engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/signal"
)

const (
	assignedBenchBatchPoints = 4096
	// This prime strides across every block for the supported fixture sizes.
	assignedBenchStride = 104729
)

type assignedBenchSeries struct {
	series signal.Series
	raw    []byte
	id     signal.SeriesID
}

func makeAssignedBenchSeries(b *testing.B, long bool) []assignedBenchSeries {
	b.Helper()

	n := cpuBenchInt(b, "OTELDB_BENCH_ASSIGNED_SERIES", 64<<10, 1<<20)
	if n%assignedBenchBatchPoints != 0 {
		b.Fatalf("OTELDB_BENCH_ASSIGNED_SERIES must be a multiple of %d", assignedBenchBatchPoints)
	}
	input := nodeExporterInputBatch(n, 0)
	fixture := make([]assignedBenchSeries, n)
	payload := signal.StringValue([]byte(strings.Repeat("x", 1024)))
	for i := range fixture {
		s := input.series[i]
		if long {
			s.Attributes = signal.NewAttributes(append(s.Attributes, signal.KeyValue{
				Key: []byte("benchmark.payload"), Value: payload,
			})...)
		}
		raw := s.AppendHashInput(nil)
		fixture[i] = assignedBenchSeries{series: s, raw: raw, id: assignedKey(signal.MetricFingerprint(raw))}
	}
	return fixture
}

// BenchmarkAssignedIdentityMatch isolates a warm fingerprint hit after hashing the incoming descriptor.
func BenchmarkAssignedIdentityMatch(b *testing.B) {
	for _, descriptor := range []struct {
		name string
		long bool
	}{{"node-exporter", false}, {"long", true}} {
		b.Run(descriptor.name, func(b *testing.B) {
			fixture := makeAssignedBenchSeries(b, descriptor.long)
			for _, layout := range []string{"interned", "templated", "encoded"} {
				b.Run(layout, func(b *testing.B) {
					benchmarkAssignedIdentityMatch(b, fixture, layout)
				})
			}
		})
	}
}

func benchmarkAssignedIdentityMatch(b *testing.B, fixture []assignedBenchSeries, layout string) {
	b.Helper()

	var cfg Config
	if layout == "templated" {
		cfg.SeriesTemplates = series.NewAttributeTemplates(8<<20, []byte("instance"))
	}
	e := New(cfg)
	for i := range fixture {
		item := &fixture[i]
		if layout == "encoded" {
			e.head.series.AddEncoded(item.id, item.raw)
		} else {
			e.head.series.AddEntry(series.Entry{ID: item.id, Series: item.series})
		}
	}
	require.Equal(b, len(fixture), e.head.series.Len())
	b.ReportAllocs()

	at := 0
	for b.Loop() {
		item := &fixture[at]
		if _, equal, present := e.matchAssignedIdentity(item.id, item.raw); !equal || !present {
			b.Fatalf("warm descriptor %d did not match", at)
		}
		at = (at + assignedBenchStride) % len(fixture)
	}
	b.ReportMetric(float64(len(fixture)), "resident-series")
}

// BenchmarkAssignedMetricAppend measures warm local appends after projection, with WAL disabled.
func BenchmarkAssignedMetricAppend(b *testing.B) {
	fixture := makeAssignedBenchSeries(b, false)
	for _, shape := range []struct {
		points      int
		interleaved bool
	}{{1, false}, {8, true}, {64, false}, {64, true}} {
		order := "grouped"
		if shape.interleaved {
			order = "interleaved"
		}
		name := fmt.Sprintf("points-per-series=%d/%s", shape.points, order)
		b.Run(name, func(b *testing.B) {
			benchmarkAssignedMetricAppend(b, fixture, shape.points, shape.interleaved)
		})
	}
}

func benchmarkAssignedMetricAppend(b *testing.B, fixture []assignedBenchSeries, pointsPerSeries int, interleaved bool) {
	b.Helper()

	e, ts, values := warmAssignedBenchEngine(b, fixture)
	start := 0
	seriesPerBatch := assignedBenchBatchPoints / pointsPerSeries
	refs := make([]int, assignedBenchBatchPoints)
	for i := range refs {
		if interleaved {
			refs[i] = i % seriesPerBatch
		} else {
			refs[i] = i / pointsPerSeries
		}
	}

	descriptor := func(dst []byte, i int) []byte {
		return append(dst, fixture[start+refs[i]].raw...)
	}
	materialize := func(int) signal.Series {
		b.Fatal("warm append materialized an identity")
		return signal.Series{}
	}

	const batchesPerWindow = 64
	batchesPerSweep := len(fixture) / seriesPerBatch
	writesPerSeries := (batchesPerWindow + batchesPerSweep - 1) / batchesPerSweep * pointsPerSeries
	buffers := make([]*sampleBuf, len(fixture))
	for i := range fixture {
		buf := e.head.samples[fixture[i].id]
		require.NotNil(b, buf)
		require.Len(b, buf.ts, 1)
		buf.ts = slices.Grow(buf.ts, writesPerSeries)
		buf.values = slices.Grow(buf.values, writesPerSeries)
		buffers[i] = buf
	}
	for i := range seriesPerBatch {
		acc := &e.walB.accs[i]
		acc.ts = slices.Grow(acc.ts[:0], pointsPerSeries)
		acc.values = slices.Grow(acc.values[:0], pointsPerSeries)
		acc.sf = slices.Grow(acc.sf[:0], pointsPerSeries)
	}
	seedBytes := e.head.bytes
	batches := 0
	b.SetBytes(assignedBenchBatchPoints * 16)
	b.ReportAllocs()
	for b.Loop() {
		got, err := e.AppendMetricBatch(ts, values, nil, descriptor, materialize, AppendLimits{})
		if err != nil || got.Accepted != assignedBenchBatchPoints {
			b.Fatalf("warm append accepted %d points: %v", got.Accepted, err)
		}
		start = (start + assignedBenchStride*seriesPerBatch) % len(fixture)
		batches++
		if batches == batchesPerWindow {
			b.StopTimer()
			// Keep the warm registry, slots, and allocated buffers while bounding the live rows.
			// Every sample uses the seed timestamp, so truncation preserves the watermarks.
			for _, buf := range buffers {
				buf.ts, buf.values = buf.ts[:1], buf.values[:1]
			}
			e.head.bytes = seedBytes
			batches = 0
			b.StartTimer()
		}
	}
	require.Zero(b, e.PartCount())
	b.ReportMetric(float64(len(fixture)), "resident-series")
	samples := float64(b.N) * assignedBenchBatchPoints
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/samples, "ns/sample")
	b.ReportMetric(samples/b.Elapsed().Seconds(), "samples/s")
}

func warmAssignedBenchEngine(b *testing.B, fixture []assignedBenchSeries) (*Engine, []int64, []float64) {
	b.Helper()

	const ts = 100
	be, err := backendfile.New(b.TempDir())
	require.NoError(b, err)
	e := New(Config{
		Backend: be, Prefix: "assigned-append", SeparateSeries: true,
		DiskSeries: true, MetricSeriesChunks: true, ResidentHeadBytes: 2 << 30,
	})
	b.Cleanup(func() { require.NoError(b, e.CloseWAL()) })
	require.True(b, e.uses64BitMetricIDs())
	require.NoError(b, e.LoadParts(b.Context()))

	timestamps := make([]int64, assignedBenchBatchPoints)
	values := make([]float64, assignedBenchBatchPoints)
	for i := range timestamps {
		timestamps[i], values[i] = ts, float64(i)
	}

	for start := 0; start < len(fixture); start += assignedBenchBatchPoints {
		descriptor := func(dst []byte, i int) []byte {
			return append(dst, fixture[start+i].raw...)
		}
		materialize := func(i int) signal.Series { return fixture[start+i].series }
		got, err := e.AppendMetricBatch(timestamps, values, nil, descriptor, materialize, AppendLimits{})
		require.NoError(b, err)
		require.Equal(b, assignedBenchBatchPoints, got.Accepted)
	}
	return e, timestamps, values
}
