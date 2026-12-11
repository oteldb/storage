package wal

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func FuzzCounterStartHint(f *testing.F) {
	id := signal.SeriesID{Hi: 120, Lo: 10}
	var data bytes.Buffer
	if err := NewWriter(&data).WriteCounterStart(id, 100, 120); err != nil {
		f.Fatal(err)
	}
	f.Add(data.Bytes())
	f.Add([]byte{0})
	f.Fuzz(func(t *testing.T, data []byte) {
		_ = Replay(data, Handlers{OnCounterStart: func(id signal.SeriesID, start, timestamp int64) error {
			require.Positive(t, start)
			require.Greater(t, timestamp, start)
			var roundtrip bytes.Buffer
			require.NoError(t, NewWriter(&roundtrip).WriteCounterStart(id, start, timestamp))
			require.NoError(t, Replay(roundtrip.Bytes(), Handlers{OnCounterStart: func(got signal.SeriesID, a, b int64) error {
				require.Equal(t, id, got)
				require.Equal(t, start, a)
				require.Equal(t, timestamp, b)
				return nil
			}}))
			return nil
		}})
	})
}
