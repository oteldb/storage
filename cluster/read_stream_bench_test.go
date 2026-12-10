package cluster_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func BenchmarkFetchRPC(b *testing.B) {
	for _, workload := range []struct {
		name    string
		signal  signal.Signal
		batches []*fetch.Batch
		bytes   int64
	}{
		{"small-metrics", signal.Metric, benchMetricBatches(8, 24, true), 8 * 24 * 16},
		{"wide-metrics", signal.Metric, benchMetricBatches(4096, 240, true), 4096 * 240 * 16},
		{"large-logs", signal.Log, benchLogBatches(4, 8192), 0},
	} {
		b.Run(workload.name, func(b *testing.B) {
			bytes := workload.bytes
			if workload.signal == signal.Log {
				for _, batch := range workload.batches {
					logicalBytes := 8 * len(batch.Timestamps)
					for _, col := range batch.Columns {
						logicalBytes += 8 * len(col.Int64)
						for _, cell := range col.Bytes {
							logicalBytes += len(cell)
						}
					}
					bytes += int64(logicalBytes)
				}
			}
			handler := cluster.NewIteratorReadHandler(func(context.Context, fetch.Request) (fetch.Iterator, error) {
				return fetch.NewSliceIterator(workload.batches), nil
			})
			var wireBytes atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handler.ServeHTTP(&fetchWireCounter{ResponseWriter: w, bytes: &wireBytes}, r)
			}))
			defer srv.Close()
			remote := cluster.NewRemoteFetcher(workload.signal, strings.TrimPrefix(srv.URL, "http://"), srv.Client())
			for _, variant := range []struct {
				name  string
				open  func(context.Context, fetch.Request) (fetch.Iterator, error)
				first bool
			}{
				{"buffered/all", remote.Fetch, false},
				{"stream/all", remote.FetchStream, false},
				{"buffered/first", remote.Fetch, true},
				{"stream/first", remote.FetchStream, true},
			} {
				b.Run(variant.name, func(b *testing.B) {
					b.ReportAllocs()
					if !variant.first {
						b.SetBytes(bytes)
					}
					start := wireBytes.Load()
					for b.Loop() {
						it, err := variant.open(b.Context(), fetch.Request{})
						if err != nil {
							b.Fatal(err)
						}
						for {
							batch, err := it.Next(b.Context())
							if err != nil {
								if !errors.Is(err, io.EOF) {
									b.Fatal(err)
								}
								break
							}
							batch.Release()
							if variant.first {
								break
							}
						}
						if err := it.Close(); err != nil {
							b.Fatal(err)
						}
					}
					if !variant.first {
						b.ReportMetric(float64(wireBytes.Load()-start)/float64(b.N), "wire-B/op")
					}
				})
			}
		})
	}
}

type fetchWireCounter struct {
	http.ResponseWriter

	bytes *atomic.Int64
}

func (w *fetchWireCounter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.bytes.Add(int64(n))
	return n, err
}

func (w *fetchWireCounter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
