package engine

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/seriestable"
)

func TestDescriptorMergeStopsBeforeWritingNonReducingRoot(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"buffered", "streaming"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			be, err := file.New(t.TempDir())
			require.NoError(t, err)
			input := identityCacheInput(1024)
			src := make([]*seriesRootHandle, 2)
			for i := range src {
				builder := seriestable.NewBorrowedBuilder(input.view)
				for _, ref := range input.refs[i*512 : (i+1)*512] {
					require.NoError(t, builder.AddBorrowed(int(ref)))
				}
				prefix := "source-" + strconv.Itoa(i)
				run, err := seriestable.Write(t.Context(), be, prefix, &builder)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, run.Close()) })
				src[i] = &seriesRootHandle{binding: bucketindex.SeriesRoot{Prefix: prefix, ManifestDigest: run.Digest()}, run: run}
			}

			var writes backend.Backend = be
			allowance := int64((2 << 20) + (64 << 10))
			if name == "buffered" {
				writes = backendtest.NewCounting(be)
				allowance = 512 << 10
			}
			e := separateCatalogEngine(writes)
			t.Cleanup(func() { require.NoError(t, e.CloseWAL()) })
			out, err := e.buildSeriesMerge(t.Context(), src, allowance)
			require.ErrorIs(t, err, errDescriptorNoGain)
			require.Empty(t, out)
			objects, err := be.List(t.Context(), e.cfg.Prefix+"/")
			require.NoError(t, err)
			require.Empty(t, objects)
		})
	}
}
