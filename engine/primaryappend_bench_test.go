package engine

import (
	"bytes"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/oteldb/storage/wal"
)

func BenchmarkApplyPrimary(b *testing.B) {
	benchmarkApplyPrimary(b, 0)
}

func BenchmarkApplyPrimaryAcrossSegments(b *testing.B) {
	benchmarkApplyPrimary(b, 128<<10)
}

func benchmarkApplyPrimary(b *testing.B, maxSegmentBytes int) {
	b.Helper()
	const rows = 1024
	for _, writers := range []int{1, 8} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			payloads := make([][]byte, writers)
			for i := range payloads {
				var buf bytes.Buffer
				w := wal.NewWriter(&buf)
				for j := range rows {
					s := stagedTestSeries("host_" + strconv.Itoa(i*rows+j))
					if err := seriesRun(s, []int64{1000}, []float64{1})(w); err != nil {
						b.Fatal(err)
					}
				}
				payloads[i] = buf.Bytes()
			}
			log, err := wal.Create(b.TempDir(), maxSegmentBytes)
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := log.Close(); err != nil {
					b.Error(err)
				}
			}()
			e := New(Config{WAL: log, WriterID: "primary", Term: func() uint64 { return 1 }})
			for _, payload := range payloads {
				if _, _, err := e.ApplyPrimary(payload, AppendLimits{}); err != nil {
					b.Fatal(err)
				}
			}
			walStart := log.Bytes()
			b.ReportAllocs()
			b.SetBytes(int64(writers*rows) * SampleBytes)
			for b.Loop() {
				var group sync.WaitGroup
				for _, payload := range payloads {
					group.Go(func() {
						_, result, err := e.ApplyPrimary(payload, AppendLimits{})
						if err != nil || result.Accepted != rows {
							b.Errorf("accepted %d of %d: %v", result.Accepted, rows, err)
						}
					})
				}
				group.Wait()
			}
			b.ReportMetric(float64(writers*rows*b.N)/b.Elapsed().Seconds(), "samples/s")
			b.ReportMetric(float64(log.Bytes()-walStart)/float64(writers*rows*b.N), "wal-B/sample")
		})
	}
}
