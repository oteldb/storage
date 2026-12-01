package recordengine

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFullTextHashCacheMatchesReference(t *testing.T) {
	t.Parallel()

	var repeated, unique, lateUnique byteCol
	repeated.appendCell(bytes.Repeat([]byte("repeated key "), 96<<10))
	for i := range 110_000 {
		unique.appendCell(strconv.AppendUint([]byte("distincttoken"), uint64(i), 10))
	}
	lateUnique.appendCell(bytes.Repeat([]byte("prefix "), flushTokenSampleSize))
	lateUnique.appendRange(&unique, 0, unique.rows())

	var bb bloomBuilder
	check := func(name string, column *byteCol) {
		t.Helper()
		got := bb.build(BloomFullText, column)
		want := buildColumnBloomReference(BloomFullText, column)
		require.True(t, bytes.Equal(want, got), "%s produced different sidecar bytes", name)
		require.LessOrEqual(t, len(bb.fullTextPairs.slots), maxFlushTokenSlots, name)
	}
	check("cache hit", &repeated)
	check("mostly unique prefix", &unique)
	check("cache fills after sampling", &lateUnique)
	check("reuse after fallback", &repeated)
}
