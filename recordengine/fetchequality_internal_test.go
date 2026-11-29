package recordengine

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

func TestBudgetedFixedEquality(t *testing.T) {
	t.Parallel()
	for _, location := range []string{"part", "head", "flushing", "reattached", "replayed"} {
		t.Run(location, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			cfg := Config{Schema: NewSchema(
				Column{Name: traceColumnName, Kind: KindBytes, Codec: chunk.CodecBytesRaw, Bloom: BloomEquality},
				Column{Name: "payload", Kind: KindBytes, Codec: chunk.CodecDict},
			), Backend: be, Prefix: "test/equality", Signal: "trace"}
			var walDir string
			if location == "replayed" {
				walDir = t.TempDir()
				cfg.WAL, err = wal.Create(walDir, 0)
				require.NoError(t, err)
				t.Cleanup(func() { _ = cfg.WAL.Close() })
			}
			e := New(cfg)

			var target [16]byte
			target[15] = 100
			// Mixed lengths exercise the local fallback within a frame.
			odd := []byte("wrong width")
			const rows = 64 << 10
			ids := make([][16]byte, rows)
			payload := []byte("payload")
			want := []int64{100, rows - 2}
			for stream := range 2 {
				series := signal.Series{Attributes: signal.Attributes{{Key: []byte("stream"), Value: signal.IntValue(int64(stream))}}}
				b := &Batch{Stream: series.Hash(), Identity: func() signal.Series { return series }, Bytes: make([][][]byte, 2)}
				for row := range rows {
					at := int64(row)
					id := ids[row][:]
					binary.BigEndian.PutUint64(id, uint64(row+1))
					switch at {
					case 100, rows - 2, rows - 1:
						id = target[:]
					case rows - 3:
						id = odd
					}
					b.Ts = append(b.Ts, at)
					b.Bytes[0] = append(b.Bytes[0], id)
					b.Bytes[1] = append(b.Bytes[1], payload)
				}
				_, err := e.AppendBatch(b, AppendLimits{})
				require.NoError(t, err)
			}
			switch location {
			case "part":
				require.NoError(t, e.Flush(ctx))
				require.Len(t, e.parts, 1)
				desc, ok := e.parts[0].reader.ColumnDescByName(traceColumnName)
				require.True(t, ok && desc.Framed && desc.HasSizing)
			case "flushing":
				e.flushing, _ = e.head.detach()
				require.NotEmpty(t, e.head.detachedTrace.first)
			case "reattached":
				detached, size := e.head.detach()
				e.head.reattach(detached, size)
				require.True(t, e.head.trace.incomplete)
			case "head":
				require.NotEmpty(t, e.head.trace.first)
			case "replayed":
				require.NoError(t, cfg.WAL.Close())
				replayCfg := cfg
				replayCfg.WAL = nil
				e = New(replayCfg)
				require.NoError(t, e.Replay(ctx, walDir))
				require.NotEmpty(t, e.head.trace.first)
			}

			limit := int64(5 << 20)
			budget := readbudget.New(limit)
			bctx := readbudget.With(ctx, budget)
			r := fetch.Request{
				Start: 100, End: rows - 2, AllConditions: true,
				Conditions: []fetch.Condition{{
					Column: traceColumnName, Equal: &fetch.EqualMatcher{Name: traceColumnName, Value: string(target[:])},
					Match: func(v signal.Value) bool { return bytes.Equal(v.Str(), target[:]) },
				}},
			}
			it, err := e.Fetch(bctx, r)
			require.NoError(t, err)
			got, err := fetch.Drain(bctx, it)
			require.NoError(t, err)
			require.Len(t, got, 2)
			for _, b := range got {
				assert.Equal(t, want, b.Timestamps)
				require.Len(t, b.Columns, 2)
				require.Equal(t, [][]byte{target[:], target[:]}, b.Columns[0].Bytes)
				require.Equal(t, [][]byte{payload, payload}, b.Columns[1].Bytes)
			}
			assert.Equal(t, limit, budget.Remaining())

			r.Conditions[0].Match = func(signal.Value) bool { return false }
			it, err = e.Fetch(bctx, r)
			require.NoError(t, err)
			got, err = fetch.Drain(bctx, it)
			require.NoError(t, err)
			assert.Empty(t, got)
			assert.Equal(t, limit, budget.Remaining())
		})
	}
}

func TestSharedRecordReadAdmission(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	first := projectedBudgetEngine(t, 16, "head")
	second := projectedBudgetEngine(t, 16, "head")
	request := fetch.Request{Start: 0, End: math.MaxInt64}

	const limit = 1 << 20
	probe := readbudget.New(limit)
	it, err := first.Fetch(readbudget.With(ctx, probe), request)
	require.NoError(t, err)
	headroom := int64(limit) - probe.Remaining()
	require.Positive(t, headroom)
	require.NoError(t, it.Close())

	shared := readbudget.New(headroom)
	first.cfg.ReadAdmission, second.cfg.ReadAdmission = shared, shared
	it, err = first.Fetch(ctx, request)
	require.NoError(t, err)
	require.Zero(t, shared.Remaining())
	other := readbudget.New(limit)
	_, err = second.Fetch(readbudget.With(ctx, other), request)
	require.ErrorIs(t, err, readbudget.ErrExceeded)
	require.ErrorContains(t, err, "shared record read memory")
	assert.EqualValues(t, limit, other.Remaining())
	require.NoError(t, it.Close())
	assert.Equal(t, headroom, shared.Remaining())
	it, err = second.Fetch(ctx, request)
	require.NoError(t, err)
	require.NoError(t, it.Close())
	assert.Equal(t, headroom, shared.Remaining())
}
