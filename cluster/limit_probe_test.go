package cluster_test

import (
	"context"
	"encoding/base64"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestRemoteLogLimitProbe(t *testing.T) {
	t.Parallel()

	const want = "YXBp"
	const label = "service.name"
	stream := func(v signal.Value, ts int64) *fetch.Batch {
		return &fetch.Batch{
			Series: signal.Series{Resource: signal.Resource{Attributes: signal.NewAttributes(
				signal.KeyValue{Key: []byte(label), Value: v})}},
			Timestamps: []int64{ts},
		}
	}
	str := signal.StringValue([]byte(want))
	matchingBytes := signal.BytesValue([]byte("api"))
	otherBytes := signal.BytesValue([]byte("other"))
	type limitOrder struct {
		limit   int
		reverse bool
	}
	for _, tc := range []struct {
		name     string
		probe    []*fetch.Batch
		reverse  bool
		requests []limitOrder
		want     []int64
	}{
		{
			name:     "enough matches at a timestamp tie",
			probe:    []*fetch.Batch{stream(otherBytes, 10), stream(str, 9), stream(matchingBytes, 9)},
			reverse:  true,
			requests: []limitOrder{{2, true}},
			want:     []int64{9, 9},
		},
		{
			name:     "retry recovers an older byte match",
			probe:    []*fetch.Batch{stream(otherBytes, 10), stream(str, 9)},
			reverse:  true,
			requests: []limitOrder{{2, true}, {}},
			want:     []int64{9, 8},
		},
		{
			name:     "short response exhausted the window",
			probe:    []*fetch.Batch{stream(matchingBytes, 8)},
			requests: []limitOrder{{2, false}},
			want:     []int64{8},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var requests []limitOrder
			srv := httptest.NewServer(cluster.NewReadHandler(func(_ context.Context, r fetch.Request) ([]*fetch.Batch, error) {
				mu.Lock()
				requests = append(requests, limitOrder{r.Limit, r.Reverse})
				mu.Unlock()
				if r.Limit > 0 {
					return tc.probe, nil
				}
				return []*fetch.Batch{stream(otherBytes, 10), stream(str, 9), stream(matchingBytes, 8)}, nil
			}))
			t.Cleanup(srv.Close)
			remote := cluster.NewRemoteFetcher(signal.Log, strings.TrimPrefix(srv.URL, "http://"), srv.Client())
			it, err := fetch.Filter(remote).Fetch(t.Context(), fetch.Request{
				Limit: 2, Reverse: tc.reverse,
				Matchers: []fetch.Matcher{{
					Name: []byte(label), StringValues: [][]byte{[]byte(want)},
					Match: func(v signal.Value) bool {
						switch v.Kind() {
						case signal.KindStr:
							return string(v.Str()) == want
						case signal.KindBytes:
							return base64.StdEncoding.EncodeToString(v.Bytes()) == want
						default:
							return false
						}
					},
				}},
			})
			require.NoError(t, err)
			batches, err := fetch.Drain(t.Context(), it)
			require.NoError(t, err)
			var got []int64
			for _, batch := range batches {
				got = append(got, batch.Timestamps...)
			}
			require.Equal(t, tc.want, got)
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, tc.requests, requests)
		})
	}
}
