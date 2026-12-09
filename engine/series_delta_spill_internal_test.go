package engine

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	backendfile "github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

func TestSharedSeriesPostingSpillsPublishOneRoot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		count  int
		target int64
	}{
		{name: "no-spill", count: 17, target: 64 << 20},
		{name: "single-level", count: seriesSpillFanIn, target: 1},
		{name: "multi-level", count: seriesSpillFanIn*2 + 1, target: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testSharedSeriesPostingSpill(t, tc.count, tc.target)
		})
	}
}

func testSharedSeriesPostingSpill(t *testing.T, count int, target int64) {
	t.Helper()
	files, err := backendfile.New(t.TempDir())
	require.NoError(t, err)
	e := separateCatalogEngine(files)
	t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
	e.cfg.FlushMemoryBytes = target
	entries := identityCacheInput(count)
	require.NoError(t, e.ensureSeriesIdentities(t.Context(), entries, descriptorWorkspace{}))
	require.Len(t, e.seriesTable.roots, 1)
	root := e.seriesTable.roots[0]
	objects, err := files.List(t.Context(), root.binding.Prefix+"/")
	require.NoError(t, err)
	for _, key := range objects {
		require.NotContains(t, key, ".postings")
	}
	known, _, err := e.seriesTable.knownIdentities(t.Context(), entries)
	require.NoError(t, err)
	require.NotContains(t, known, false)
	for _, matchers := range [][]fetch.Matcher{nil, {{Name: []byte("instance"), Match: func(v signal.Value) bool { return v.Kind() == signal.KindStr }}}} {
		visited := 0
		require.NoError(t, e.seriesTable.visit(t.Context(), matchers, func(id signal.SeriesID, _ []byte) error {
			require.Equal(t, entries.view.ID(int(entries.refs[visited])), id)
			visited++
			return nil
		}))
		require.Equal(t, len(entries.refs), visited)
	}
}

type postingsSpillCounter struct {
	*backendfile.File

	writes int
}

func (c *postingsSpillCounter) CreateObjectDeferred(ctx context.Context, key string) (backend.ObjectWriter, error) {
	if strings.Contains(key, "/.postings/") {
		c.writes++
	}
	return c.File.CreateObjectDeferred(ctx, key)
}

func TestSharedSeriesElasticPostings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		grants bool
		retry  bool
	}{
		{name: "grow", grants: true},
		{name: "spill"},
		{name: "retry", retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files, err := backendfile.New(t.TempDir())
			require.NoError(t, err)
			b := &postingsSpillCounter{File: files}
			e := separateCatalogEngine(b)
			t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
			e.cfg.FlushMemoryBytes = 1
			entries := identityCacheInput(seriesSpillFanIn + 1)
			requests := 0
			retried := false
			require.NoError(t, e.ensureSeriesIdentities(t.Context(), entries, descriptorWorkspace{
				reserve: func(int64) error {
					// One enlarged spill holds two identities. With the other spills
					// written, the next reservation is for their final merge cursors.
					if tc.retry && b.writes == seriesSpillFanIn && !retried {
						retried = true
						return errHeadPlanUnavailable
					}
					return nil
				},
				grow: func(int64) error {
					requests++
					// In the retry case, only the first exact request may grow.
					if tc.grants || tc.retry && requests == 2 {
						return nil
					}
					return errHeadPlanUnavailable
				},
			}))
			require.Positive(t, requests)
			require.Equal(t, tc.retry, retried)
			switch {
			case tc.grants:
				require.Zero(t, b.writes)
			case tc.retry:
				require.Greater(t, b.writes, 2*seriesSpillFanIn)
			default:
				require.GreaterOrEqual(t, b.writes, len(entries.refs))
				require.LessOrEqual(t, requests, 2, "a denied top-up should keep the rest of the batch bounded")
			}
			require.Len(t, e.seriesTable.roots, 1)
			objects, err := files.List(t.Context(), e.cfg.Prefix+"/")
			require.NoError(t, err)
			for _, key := range objects {
				require.NotContains(t, key, ".postings")
			}
			known, _, err := e.seriesTable.knownIdentities(t.Context(), entries)
			require.NoError(t, err)
			require.NotContains(t, known, false)
		})
	}
}
