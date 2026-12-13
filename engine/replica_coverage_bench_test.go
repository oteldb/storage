package engine

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/wal"
)

func BenchmarkReplicaCoverageRefresh(b *testing.B) {
	const series = 4096
	be, err := file.New(b.TempDir())
	require.NoError(b, err)
	writer, err := wal.Create(b.TempDir(), 0)
	require.NoError(b, err)
	b.Cleanup(func() { _ = writer.Close() })
	cfg := Config{
		Backend: be, Prefix: "coverage", WriterID: "primary", WAL: writer,
		Term: func() uint64 { return 7 }, DiskSeries: true,
		SeparateSeries: true, MetricSeriesChunks: true, PrivateSeriesBackend: true,
		AsyncPressureFlush: true, PressureGenerations: 2, ResidentHeadBytes: 64 << 20,
		HeadRotationBytes: 32 << 20,
	}
	owner := New(cfg)
	var payload bytes.Buffer
	w := wal.NewWriter(&payload)
	for i := range series {
		s := stagedTestSeries(strconv.Itoa(i))
		require.NoError(b, seriesRun(s, []int64{100, 110}, []float64{1, 2})(w))
	}
	wire, result, tag, err := owner.ApplyPrimaryTagged(b.Context(), payload.Bytes(), AppendLimits{})
	require.NoError(b, err)
	require.Equal(b, 2*series, result.Accepted)
	require.NoError(b, owner.Flush(b.Context()))

	cfg.WAL, cfg.WriterID, cfg.Term = nil, "replica", func() uint64 { return 0 }
	for _, tt := range []struct {
		name string
		tag  replbatch.Tag
	}{
		{name: "exact"},
		{name: "covered", tag: tag},
	} {
		b.Run(tt.name, func(b *testing.B) {
			e := New(cfg)
			require.NoError(b, e.RefreshReplica(b.Context()))
			b.ReportAllocs()
			b.SetBytes(2 * series * SampleBytes)
			for b.Loop() {
				b.StopTimer()
				require.NoError(b, e.ApplyReplicatedTagged(wire, tt.tag))
				b.StartTimer()
				require.NoError(b, e.RefreshReplica(b.Context()))
				require.Zero(b, e.HeadSampleCount())
			}
		})
	}
}
