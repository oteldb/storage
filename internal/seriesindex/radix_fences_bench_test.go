package seriesindex

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/readerpool"
	"github.com/oteldb/storage/signal"
)

func binaryFencePredecessor(fences []metricFence, id uint64) int {
	lo, hi := 0, len(fences)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if fences[mid].id <= id {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

func testFenceIDs(n int) []uint64 {
	random := rand.New(rand.NewPCG(1097, 1152))
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = random.Uint64() >> 1
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func TestRadixFencePredecessor(t *testing.T) {
	t.Parallel()
	d := metricRadixDirectory{fences: []metricFence{{id: 5}, {id: 1 << 60}, {id: 1 << 63}, {id: 1<<63 + 4}}}
	d.buildDispatch()
	for _, tc := range []struct {
		id   uint64
		want int
	}{{0, -1}, {5, 0}, {1<<60 - 1, 0}, {1 << 60, 1}, {1<<63 - 1, 1}, {1 << 63, 2}, {^uint64(0), 3}} {
		require.Equal(t, tc.want, d.predecessor(tc.id), "ID %x", tc.id)
	}
}

func BenchmarkRadixFenceMemory(b *testing.B) {
	keys := testFenceIDs(8192)
	random := rand.New(rand.NewPCG(82, 91))
	random.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for _, pages := range []int{1024, 4096, 40_000} {
		fences := make([]metricFence, 0, pages)
		for _, id := range testFenceIDs(pages) {
			fences = append(fences, metricFence{id: id})
		}
		b.Run(fmt.Sprintf("pages=%d", pages), func(b *testing.B) {
			d := metricRadixDirectory{fences: fences}
			d.buildDispatch()
			b.Run("packed", func(b *testing.B) {
				b.ReportAllocs()
				var sequence int
				for b.Loop() {
					_ = binaryFencePredecessor(fences, keys[sequence&(len(keys)-1)])
					sequence++
				}
			})
			b.Run("radix-12", func(b *testing.B) {
				b.ReportAllocs()
				var sequence int
				for b.Loop() {
					_ = d.predecessor(keys[sequence&(len(keys)-1)])
					sequence++
				}
			})
		})
	}
}

func BenchmarkRadixFenceFile(b *testing.B) {
	files, err := backendfile.New(b.TempDir())
	require.NoError(b, err)
	ids := testFenceIDs(262_144)
	var data bytes.Buffer
	w := NewTableWriter(&data)
	// Mixed-section boundary pages are part of the production table layout.
	require.NoError(b, w.Append([]byte("alias"), nil))
	var key [9]byte
	var descriptor [192]byte
	for _, id := range ids {
		binary.LittleEndian.PutUint64(descriptor[:8], id)
		require.NoError(b, w.Append(appendMetricDictionaryKey(key[:0], 'i', signal.MetricSeriesID(id)), descriptor[:]))
	}
	require.NoError(b, w.Append([]byte("postings"), nil))
	require.NoError(b, w.Finish())
	require.NoError(b, files.Write(b.Context(), "index", data.Bytes()))

	random := rand.New(rand.NewPCG(20, 25))
	probes := make([]uint64, 8192)
	for i := range probes {
		probes[i] = random.Uint64() >> 1
		if i%2 == 0 {
			probes[i] = ids[random.IntN(len(ids))]
		}
	}
	probes[0], probes[1] = 0, ^uint64(0)

	for _, cached := range []bool{false, true} {
		mode := "file"
		if cached {
			mode = "object-cache"
		}
		b.Run(mode, func(b *testing.B) {
			for _, strategy := range []string{"cursor", "radix-12"} {
				b.Run(strategy, func(b *testing.B) {
					counter := &countedPageFile{File: files}
					var be backend.Backend = counter
					if cached {
						be = backend.Cached(be, 128<<20)
					}
					owner := readerpool.NewScope()
					b.Cleanup(func() { require.NoError(b, owner.Close()) })
					ctx := owner.Context(b.Context())
					owner.Acquire()
					defer owner.Release()
					table, err := OpenTable(ctx, be, "index")
					require.NoError(b, err)
					control, candidate := MetricDictionary{table: table}, MetricDictionary{table: table}
					start := time.Now()
					beforePrepare := counter.reads
					prepared, err := candidate.PrepareRadix(ctx)
					require.NoError(b, err)
					require.True(b, prepared)
					prepareTime := time.Since(start)
					prepareReads := counter.reads - beforePrepare
					lookup := &control
					if strategy == "radix-12" {
						lookup = &candidate
					}
					// Validate the optimized path against ordinary Seek and warm identical keys.
					warm := probes
					if !cached {
						warm = probes[:1024]
					}
					for _, id := range warm {
						k := appendMetricDictionaryKey(key[:0], 'i', signal.MetricSeriesID(id))
						ordinary, indexed := control.Reader(ctx).ids, candidate.Reader(ctx).ids
						require.True(b, ordinary.Seek(k))
						require.True(b, indexed.Seek(k), "%v", indexed.Err())
						require.Equal(b, ordinary.Key(), indexed.Key())
						require.Equal(b, ordinary.Value(), indexed.Value())
					}
					startReads := counter.reads
					b.ReportAllocs()
					sequence := 0
					for b.Loop() {
						id := probes[sequence&(len(probes)-1)]
						sequence++
						k := appendMetricDictionaryKey(key[:0], 'i', signal.MetricSeriesID(id))
						c := lookup.Reader(ctx).ids
						if !c.Seek(k) {
							b.Fatal(c.Err())
						}
					}
					b.ReportMetric(float64(counter.reads-startReads)/float64(b.N), "file-reads/op")
					b.ReportMetric(float64(table.pages), "pages")
					if strategy == "radix-12" {
						b.ReportMetric(float64(candidate.RadixBytes()), "fence-resident-B")
						b.ReportMetric(float64(prepareTime.Nanoseconds()), "prepare-ns")
						b.ReportMetric(float64(prepareReads), "prepare-file-reads")
					}
				})
			}
		})
	}
}
