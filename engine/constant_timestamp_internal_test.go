package engine

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

type constantTimestampProbe struct {
	*backendfile.File

	samplePrefix string
	wholeReads   atomic.Int64
}

func (p *constantTimestampProbe) Read(ctx context.Context, key string) ([]byte, error) {
	if p.samplePrefix != "" && strings.HasPrefix(key, p.samplePrefix) {
		p.wholeReads.Add(1)
	}
	return p.File.Read(ctx, key)
}

func TestConstantTimestampSingletonChunkSeek(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		constantValue bool
	}{
		{name: "value geometry"},
		{name: "scale factor geometry", constantValue: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			files, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			probe := &constantTimestampProbe{File: files}
			cfg := Config{
				Backend: probe, Prefix: "constant-chunks", DiskSeries: true, SeparateSeries: true,
				MetricSeriesChunks: true, DecodeCacheBytes: 8 << 20, DecodeBudget: NewDecodeBudget(8 << 20),
			}
			e := newCanonicalTestEngine(cfg)
			series := sparseChunkFixture(4096)
			const ts, target = int64(100), 35
			for i, s := range series {
				value := float64(i + 1)
				if tc.constantValue {
					value = 1
				}
				_, err := e.AppendBatch([]signal.SeriesID{s.Hash()}, []int64{ts}, []float64{value}, []float64{float64(i%3 + 1)},
					func(int) signal.Series { return s }, AppendLimits{})
				require.NoError(t, err)
			}
			require.NoError(t, e.Flush(ctx))
			require.NoError(t, e.Close(ctx))
			e = newCanonicalTestEngine(cfg)
			require.NoError(t, e.LoadParts(ctx))
			t.Cleanup(func() { require.NoError(t, e.Close(ctx)) })
			require.Len(t, e.parts, 1)
			p := e.parts[0]
			desc, ok := p.reader.ColumnDescByName(colTs)
			require.True(t, ok && desc.Const && p.variable)
			valueDesc, ok := p.reader.ColumnDescByName(colValue)
			require.True(t, ok)
			require.Equal(t, tc.constantValue, valueDesc.Const)
			probe.samplePrefix = p.prefix + "/c/"
			want := float64(target + 1)
			if tc.constantValue {
				want = 1
			}
			req := fetch.Request{Start: ts, End: ts, Matchers: []fetch.Matcher{{
				Name: []byte("host"), Match: func(v signal.Value) bool {
					return v.Equal(series[target].Attributes[0].Value)
				},
			}}}
			for range 2 {
				it, err := e.Fetch(ctx, req)
				require.NoError(t, err)
				batches, err := fetch.Drain(ctx, it)
				require.NoError(t, err)
				require.Len(t, batches, 1)
				require.Equal(t, []int64{ts}, batches[0].Timestamps)
				require.Equal(t, []float64{want}, batches[0].Values)
				require.Equal(t, []float64{float64(target%3 + 1)}, batches[0].ScaleFactors)
			}
			req.Start, req.End = ts+1, ts+2
			it, err := e.Fetch(ctx, req)
			require.NoError(t, err)
			batches, err := fetch.Drain(ctx, it)
			require.NoError(t, err)
			require.Empty(t, batches)
			require.Zero(t, probe.wholeReads.Load(), "selective reads must not load whole sample columns")
			require.Zero(t, e.budget.inFlight())
		})
	}
}

func TestConstantTimestampMultipleRowsKeepTieGrouping(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := newCanonicalTestEngine(Config{
		Backend: files, Prefix: "constant-ties", DiskSeries: true, SeparateSeries: true,
		MetricSeriesChunks: true, MetricBlockRows: 2, DecodeCacheBytes: 8 << 20,
	})
	t.Cleanup(func() { require.NoError(t, e.Close(ctx)) })
	s := apiSeries()
	id := s.Hash()
	res, err := e.AppendBatch([]signal.SeriesID{id, id, id}, []int64{100, 100, 100}, []float64{1, 2, 3}, nil,
		func(int) signal.Series { return s }, AppendLimits{})
	require.NoError(t, err)
	require.Equal(t, 3, res.Accepted)
	require.NoError(t, e.Flush(ctx))
	require.Len(t, e.parts, 1)
	p := e.parts[0]
	desc, ok := p.reader.ColumnDescByName(colTs)
	require.True(t, ok && desc.Const && p.variable)
	require.Equal(t, 3, p.rows())
	require.False(t, p.blockSliceable())
	it, err := e.Fetch(ctx, fetch.Request{Start: 100, End: 100})
	require.NoError(t, err)
	got, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, []int64{100}, got[0].Timestamps)
	require.Equal(t, []float64{3}, got[0].Values)
}
