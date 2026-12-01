package recordengine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestByteVolumeMixedPartsAndHead(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	series := signal.Series{Resource: signal.Resource{Attributes: signal.NewAttributes(
		signal.KeyValue{Key: []byte("service.name"), Value: signal.StringValue([]byte("api"))},
	)}}
	appendRows := func(e *Engine, ts []int64, values ...string) {
		t.Helper()
		body := make([][]byte, len(values))
		for i, value := range values {
			body[i] = []byte(value)
		}
		_, err := e.AppendBatch(&Batch{
			Stream: series.Hash(), Identity: func() signal.Series { return series },
			Ts: ts, Bytes: [][][]byte{body},
		}, AppendLimits{})
		require.NoError(t, err)
	}

	body := Column{Name: "body", Kind: KindBytes, Codec: chunk.CodecDict}
	old := New(Config{Schema: NewSchema(body), Backend: be, Prefix: "t/volume"})
	appendRows(old, []int64{5, 8, 10}, "excluded", "é", "")
	require.NoError(t, old.Close(ctx))

	body.LengthColumn = "body_len"
	e := New(Config{Schema: NewSchema(body), Backend: be, Prefix: "t/volume"})
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	require.NoError(t, e.LoadParts(ctx))
	require.Len(t, e.parts, 1)
	_, ok := e.parts[0].reader.ColumnDescByName("body_len")
	require.False(t, ok)

	appendRows(e, []int64{12, 15}, "abc", "ok")
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 2)
	_, ok = e.parts[1].reader.ColumnDescByName("body_len")
	require.True(t, ok)
	appendRows(e, []int64{17}, "end")

	check := func() {
		t.Helper()
		grid := fetch.WindowGrid{Start: 10, Step: 5, Width: 5, NumSteps: 3}
		got, err := e.ByteVolumes(ctx, fetch.Request{Start: 5, End: 20}, grid, "body")
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, series, got[0].Series)
		require.Equal(t, []ByteVolume{{Rows: 2, Bytes: 2}, {Rows: 2, Bytes: 5}, {Rows: 1, Bytes: 3}}, got[0].Windows)
	}

	check()
	require.NoError(t, e.Flush(ctx))
	for range len(e.parts) - 1 {
		require.NoError(t, e.MergeWith(ctx, MergeOptions{Force: true}))
	}
	require.Len(t, e.parts, 1)
	_, ok = e.parts[0].reader.ColumnDescByName("body_len")
	require.True(t, ok)
	check()
}
