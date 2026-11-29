package recordengine

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
)

func emptyGranuleFixture(t *testing.T) (*Engine, backendtest.SizedByteCounter, int64) {
	t.Helper()
	ctx := t.Context()
	fs, err := file.New(t.TempDir())
	require.NoError(t, err)
	be := backendtest.NewSizedByteCounter(fs)
	e := New(Config{
		Schema:  NewSchema(Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict}),
		Backend: be,
		Prefix:  "empty-granules",
	})

	// Full stream granules with disjoint time bounds. The late stream keeps the part in the
	// requested time window, but every granule belonging to the requested early stream misses it.
	const rows = 32 << 10
	const stride = 100000
	for stream, service := range []string{"early", "late"} {
		series := signal.Series{Resource: signal.Resource{Attributes: signal.NewAttributes(
			signal.KeyValue{Key: []byte("service.name"), Value: signal.StringValue([]byte(service))},
		)}}
		ts := make([]int64, rows)
		bodies := make([][]byte, rows)
		body := []byte(service)
		for i := range ts {
			ts[i] = int64(stream*stride + i)
			bodies[i] = body
		}
		_, err := e.AppendBatch(&Batch{
			Stream: series.Hash(), Identity: func() signal.Series { return series },
			Ts: ts, Bytes: [][][]byte{bodies},
		}, AppendLimits{})
		require.NoError(t, err)
	}
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 1)
	require.NotEmpty(t, e.parts[0].granuleTimes(ctx))
	require.Zero(t, rows%e.parts[0].reader.Manifest().GranuleSize, "fixture must separate the streams")

	return e, be, stride
}

func TestFetchSkipsPartWithNoMatchingGranules(t *testing.T) {
	t.Parallel()

	for _, budgeted := range []bool{false, true} {
		for _, filtered := range []bool{false, true} {
			t.Run(fmt.Sprintf("budgeted=%t/filtered=%t", budgeted, filtered), func(t *testing.T) {
				t.Parallel()
				e, be, stride := emptyGranuleFixture(t)
				ctx := t.Context()
				budget := readbudget.New(16 << 20)
				if budgeted {
					ctx = readbudget.With(ctx, budget)
				}
				spec := &fetch.EqualMatcher{Name: "service.name", Value: "early"}
				req := fetch.Request{
					Start: stride, End: stride + 3,
					Matchers: []fetch.Matcher{{Name: []byte(spec.Name), Match: spec.Predicate(), Spec: spec}},
				}
				if filtered {
					req.AllConditions = true
					req.Conditions = []fetch.Condition{{Column: "body", Match: func(signal.Value) bool { return true }}}
				}
				be.Reset()
				it, err := e.Fetch(ctx, req)
				require.NoError(t, err)
				batches, err := fetch.Drain(ctx, it)
				require.NoError(t, err)
				assert.Empty(t, batches)
				assert.Zero(t, be.Reads(), be.Report())
				assert.EqualValues(t, 16<<20, budget.Remaining())
			})
		}
	}
}
