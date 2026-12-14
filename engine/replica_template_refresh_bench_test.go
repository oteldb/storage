package engine

import (
	"bytes"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/index/series"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

const replicaTemplateWidth = 4096

type replicaTemplateFixture struct {
	cfg            Config
	seed, next     []byte
	incoming, live []signal.Series
}

// BenchmarkReplicaTemplateRefresh measures a second apply and trim after a prior
// refresh rebuilt (or emptied) the head. Publishing the parts is outside the timer.
func BenchmarkReplicaTemplateRefresh(b *testing.B) {
	input := capturedEngineInput(b)[0]
	if len(input) < 2*replicaTemplateWidth {
		b.Fatalf("need %d captured identities, got %d", 2*replicaTemplateWidth, len(input))
	}
	for _, layout := range []string{"returning", "unique_labels"} {
		b.Run(layout, func(b *testing.B) {
			old := input[:replicaTemplateWidth]
			incoming := old
			live := input[replicaTemplateWidth : 2*replicaTemplateWidth]
			if layout == "unique_labels" {
				old = replicaTemplateChurn(old, 0)
				incoming = replicaTemplateChurn(incoming, replicaTemplateWidth)
				live = replicaTemplateChurn(live, 2*replicaTemplateWidth)
			}
			for _, cleanup := range []string{"partial", "full"} {
				b.Run(cleanup, func(b *testing.B) {
					tail := live
					if cleanup == "full" {
						tail = nil
					}
					f := buildReplicaTemplateFixture(b, old, incoming, tail)
					for _, policy := range []string{"flat", "templates"} {
						b.Run(policy, func(b *testing.B) {
							runReplicaTemplateRefresh(b, f, policy == "templates")
						})
					}
				})
			}
		})
	}
}

func replicaTemplateChurn(input []signal.Series, base int) []signal.Series {
	out := make([]signal.Series, len(input))
	for i := range input {
		s := input[i]
		attrs := make(signal.Attributes, 0, len(s.Attributes)+1)
		attrs = append(attrs, s.Attributes...)
		attrs = append(attrs, signal.KeyValue{
			Key:   []byte("benchmark_unique_label"),
			Value: signal.StringValue([]byte(strconv.Itoa(base + i))),
		})
		s.Attributes = signal.NewAttributes(attrs...)
		out[i] = s
	}
	return out
}

func buildReplicaTemplateFixture(b *testing.B, old, incoming, live []signal.Series) replicaTemplateFixture {
	b.Helper()
	dir := b.TempDir()
	be, err := backendfile.New(filepath.Join(dir, "parts"))
	if err != nil {
		b.Fatal(err)
	}
	journal, err := wal.Create(filepath.Join(dir, "wal"), 0)
	if err != nil {
		b.Fatal(err)
	}
	cfg := Config{
		Backend: be, Prefix: "replica-templates", DiskSeries: true,
		MetricSeriesChunks: true, SeparateSeries: true, PrivateSeriesBackend: true,
		WAL: journal, WriterID: "owner", Term: func() uint64 { return 7 },
		ResidentHeadBytes: 512 << 20, SeriesCacheBytes: 32 << 20,
	}
	owner := New(cfg)
	b.Cleanup(func() {
		owner.head.memory.release()
		if err := owner.CloseWAL(); err != nil {
			b.Error(err)
		}
	})
	first, next := replicaTemplateFrames(b, old, 100), replicaTemplateFrames(b, incoming, 200)
	for _, data := range [][]byte{first, next} {
		if err := owner.ApplyReplicated(data); err != nil {
			b.Fatal(err)
		}
		if err := owner.Flush(b.Context()); err != nil {
			b.Fatal(err)
		}
	}

	cfg.WAL, cfg.WriterID, cfg.Term = nil, "replica", func() uint64 { return 0 }
	return replicaTemplateFixture{
		cfg: cfg, seed: append(first, replicaTemplateFrames(b, live, 300)...), next: next,
		incoming: incoming, live: live,
	}
}

func replicaTemplateFrames(b *testing.B, batch []signal.Series, ts int64) []byte {
	b.Helper()
	var raw bytes.Buffer
	w := wal.NewWriter(&raw)
	for i := range batch {
		s := &batch[i]
		id := s.Hash()
		if err := w.WriteSeries(id, *s); err != nil {
			b.Fatal(err)
		}
		if err := w.WriteSamples(id, []int64{ts}, []float64{1}); err != nil {
			b.Fatal(err)
		}
	}
	return raw.Bytes()
}

func runReplicaTemplateRefresh(b *testing.B, f replicaTemplateFixture, enable bool) {
	b.Helper()
	b.ReportAllocs()
	var apply, refresh time.Duration
	var registered, rebuilt, rebuilds int
	var poolBytes, identityBytes, idleBytes int64
	for b.Loop() {
		b.StopTimer()
		cfg := f.cfg
		if enable {
			cfg.SeriesTemplates = series.NewAttributeTemplates(8<<20,
				[]byte("instance"), []byte("cpu"), []byte("mode"), []byte("device"),
				[]byte("mountpoint"), []byte("quantile"))
		}
		replica := New(cfg)
		if err := replica.LoadPartsReadOnly(b.Context()); err != nil {
			b.Fatal(err)
		}
		if err := replica.ApplyReplicated(f.seed); err != nil {
			b.Fatal(err)
		}
		if err := replica.RefreshReplica(b.Context()); err != nil {
			b.Fatal(err)
		}
		if got := replica.HeadSampleCount(); got != len(f.live) {
			b.Fatalf("initial refresh retained %d rows, want %d", got, len(f.live))
		}

		before := replica.head.series.Len()
		b.StartTimer()
		t0 := time.Now()
		if err := replica.ApplyReplicated(f.next); err != nil {
			b.Fatal(err)
		}
		apply += time.Since(t0)
		b.StopTimer()
		added := replica.head.series.Len() - before
		if added != len(f.incoming) {
			b.Fatalf("registered %d series, want %d after the initial cleanup", added, len(f.incoming))
		}
		registered += added
		poolBytes = max(poolBytes, cfg.SeriesTemplates.SizeBytes())
		identityBytes = max(identityBytes, replica.head.residentIdentityBytes()+cfg.SeriesTemplates.SizeBytes())
		registry := replica.head.series
		b.StartTimer()
		t0 = time.Now()
		if err := replica.RefreshReplica(b.Context()); err != nil {
			b.Fatal(err)
		}
		refresh += time.Since(t0)
		b.StopTimer()
		if got := replica.HeadSampleCount(); got != len(f.live) {
			b.Fatalf("second refresh retained %d rows, want %d", got, len(f.live))
		}
		if replica.head.series != registry {
			rebuilds++
			rebuilt += replica.head.series.Len()
		}
		idleBytes = max(idleBytes, replica.head.residentIdentityBytes()+cfg.SeriesTemplates.SizeBytes())
		verifyReplicaTemplateFetch(b, replica, f.incoming, 200)
		if len(f.live) != 0 {
			verifyReplicaTemplateFetch(b, replica, f.live, 300)
		}
		replica.head.memory.release()
		if err := replica.CloseWAL(); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(apply.Nanoseconds())/float64(b.N), "apply-ns/op")
	b.ReportMetric(float64(refresh.Nanoseconds())/float64(b.N), "refresh-ns/op")
	b.ReportMetric(float64(registered)/float64(b.N), "added-posting-series/op")
	b.ReportMetric(float64(rebuilt)/float64(b.N), "rebuilt-posting-series/op")
	b.ReportMetric(float64(rebuilds)/float64(b.N), "rebuilds/op")
	b.ReportMetric(float64(poolBytes), "pool-B")
	b.ReportMetric(float64(identityBytes), "peak-sampled-metadata-B")
	b.ReportMetric(float64(idleBytes), "post-trim-metadata-B")
}

func verifyReplicaTemplateFetch(b *testing.B, e *Engine, input []signal.Series, ts int64) {
	b.Helper()
	name := []byte("instance")
	selected, ok := input[0].Attributes.Get(name)
	if !ok {
		b.Fatal("captured series is missing instance")
	}
	match := func(v signal.Value) bool { return v.Equal(selected) }
	want := make(map[signal.SeriesID]struct{})
	for i := range input {
		s := &input[i]
		if v, ok := s.Attributes.Get(name); ok && match(v) {
			want[s.Hash()] = struct{}{}
		}
	}
	it, err := e.Fetch(b.Context(), fetch.Request{
		Start: ts, End: ts,
		Matchers: []fetch.Matcher{{Name: name, Match: match, StringValues: [][]byte{selected.Str()}}},
	})
	if err != nil {
		b.Fatal(err)
	}
	got, err := fetch.Drain(b.Context(), it)
	if err != nil {
		b.Fatal(err)
	}
	if len(got) != len(want) {
		b.Fatalf("selector returned %d series, want %d", len(got), len(want))
	}
	for _, batch := range got {
		id := batch.Series.Hash()
		if _, ok := want[id]; !ok || len(batch.Timestamps) != 1 || batch.Timestamps[0] != ts || batch.Values[0] != 1 {
			b.Fatalf("unexpected series %v, timestamps %v, or values %v", id, batch.Timestamps, batch.Values)
		}
		delete(want, id)
	}
	if len(want) != 0 {
		b.Fatalf("selector missed %d series", len(want))
	}
}
