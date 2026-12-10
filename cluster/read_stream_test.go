package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func TestFetchStreamSmall(t *testing.T) {
	t.Parallel()

	batches := []*fetch.Batch{{Timestamps: []int64{100}, Values: []float64{2}}}
	remote := streamTestPeer(t, signal.Metric, NewIteratorReadHandler(func(context.Context, fetch.Request) (fetch.Iterator, error) {
		return fetch.NewSliceIterator(batches), nil
	}))
	it, err := remote.FetchStream(t.Context(), fetch.Request{})
	require.NoError(t, err)
	require.IsType(t, &fetch.SliceIterator{}, it, "one small result should use the buffered encoding")
	got, err := fetch.Drain(t.Context(), it)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, batches[0].Values, got[0].Values)
}

func TestFetchStreamBeforeProducerFinishes(t *testing.T) {
	t.Parallel()

	for _, sig := range []signal.Signal{signal.Metric, signal.Log} {
		t.Run(sig.String(), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			closed := make(chan struct{})
			var b fetch.Batch
			switch sig { //nolint:exhaustive // The test only runs for metrics and logs.
			case signal.Metric:
				b.Timestamps = make([]int64, streamTargetBytes/8)
				b.Values = make([]float64, len(b.Timestamps))
				b.ScaleFactors = make([]float64, len(b.Timestamps))
				b.ScaleFactors[0] = 4
			case signal.Log:
				b.Timestamps = make([]int64, 4096)
				body := make([][]byte, len(b.Timestamps))
				for i := range body {
					body[i] = []byte(strings.Repeat("x", 512))
				}
				b.Columns = []fetch.NamedColumn{fetch.BytesColumn("body", body)}
			}
			remote := streamTestPeer(t, sig, NewIteratorReadHandler(func(context.Context, fetch.Request) (fetch.Iterator, error) {
				return &blockedStreamInput{batch: &b, closed: closed}, nil
			}))

			it, err := remote.FetchStream(ctx, fetch.Request{})
			require.NoError(t, err)
			t.Cleanup(func() { _ = it.Close() })
			got, err := it.Next(ctx)
			require.NoError(t, err)
			switch sig { //nolint:exhaustive // The test only runs for metrics and logs.
			case signal.Metric:
				require.Equal(t, b.ScaleFactors, got.ScaleFactors)
				require.Equal(t, b.Timestamps, got.Timestamps)
			case signal.Log:
				require.NotEmpty(t, got.Timestamps)
				require.Less(t, len(got.Timestamps), len(b.Timestamps))
				require.LessOrEqual(t, len(got.Timestamps), streamLogRows)
				require.Equal(t, b.Columns[0].Bytes[:len(got.Timestamps)], got.Columns[0].Bytes)
			}
			require.NoError(t, it.Close())
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("closing the client iterator did not stop the owner scan")
			}
		})
	}
}

func TestFetchStreamCompletionAndErrors(t *testing.T) {
	t.Parallel()

	// A data frame alone is never a successful answer, even when the network returns a clean EOF.
	batchBytes := EncodeBatches([]*fetch.Batch{{Timestamps: []int64{1}, Values: []float64{1}}})
	for _, tc := range []struct {
		name string
		tail []byte
		want error
	}{
		{"complete", []byte{streamEnd, 0, 0, 0, 0}, io.EOF},
		{"truncated", nil, io.ErrUnexpectedEOF},
		{"truncated error", []byte{streamError, 0, 0, 0, 1}, io.ErrUnexpectedEOF},
		{"budget", []byte{streamBudgetError, 0, 0, 0, 1, 'x'}, readbudget.ErrExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			remote := streamTestPeer(t, signal.Metric, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writer := fetchStreamWriter{w: w}
				_ = writer.frame(streamRaw, batchBytes)
				_, _ = w.Write(tc.tail)
			}))
			it, err := remote.FetchStream(t.Context(), fetch.Request{})
			require.NoError(t, err)
			t.Cleanup(func() { _ = it.Close() })
			_, err = it.Next(t.Context())
			require.NoError(t, err)
			_, err = it.Next(t.Context())
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func streamTestPeer(t *testing.T, sig signal.Signal, handler http.Handler) *RemoteFetcher {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return NewRemoteFetcher(sig, strings.TrimPrefix(srv.URL, "http://"), srv.Client())
}

type blockedStreamInput struct {
	batch  *fetch.Batch
	closed chan struct{}
}

func (i *blockedStreamInput) Next(ctx context.Context) (*fetch.Batch, error) {
	if b := i.batch; b != nil {
		i.batch = nil
		return b, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (i *blockedStreamInput) Close() error {
	close(i.closed)
	return nil
}

func FuzzFetchStreamFrame(f *testing.F) {
	data := EncodeBatches([]*fetch.Batch{{Timestamps: []int64{1}, Values: []float64{2}}})
	header := binary.BigEndian.AppendUint32([]byte{streamRaw}, uint32(len(data)))
	f.Add(append(header, data...))
	f.Add([]byte{streamEnd, 0, 0, 0, 0})
	f.Add([]byte{streamRaw, 0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		it := fetchStreamIterator{body: io.NopCloser(bytes.NewReader(data)), decode: DecodeBatches, budget: readbudget.New(64 << 10)}
		defer func() { _ = it.Close() }()
		for {
			b, err := it.Next(t.Context())
			if err != nil {
				return
			}
			b.Release()
		}
	})
}
