package recordengine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHorizontalPartTargetRetainsUsefulReductions(t *testing.T) {
	t.Parallel()
	const MiB = 1 << 20
	for _, tc := range []struct {
		name                  string
		inputs                []int64
		target, ceiling, want int64
	}{
		{name: "small tier", inputs: []int64{12, 12, 12, 12}, target: 32, ceiling: 1024, want: 32},
		{name: "large tier can split and reduce", inputs: []int64{140, 140, 140, 140}, target: 256, ceiling: 1024, want: 256},
		{name: "target would prevent reduction", inputs: []int64{128, 128}, target: 128, ceiling: 1024, want: 1024},
		{name: "hard ceiling applies first", inputs: []int64{32, 32, 32}, target: 512, ceiling: 256, want: 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			layout := LogMergeTier{OutputBytes: tc.target * MiB}
			e := &Engine{cfg: Config{Signal: "log", LogMerge: LogMergeConfig{Small: layout, Large: layout}}}
			parts := make([]*part, len(tc.inputs))
			for i, n := range tc.inputs {
				parts[i] = partOfSize(i, n*MiB)
			}
			require.Equal(t, tc.want*MiB, e.horizontalPartTarget(parts, tc.ceiling*MiB))
		})
	}
}

func TestLogMergeTierUsesStoredInputBytes(t *testing.T) {
	t.Parallel()
	const MiB = 1 << 20
	small := LogMergeTier{BodyChunkBytes: 4 * MiB}
	large := LogMergeTier{BodyChunkBytes: 2 * MiB}
	e := &Engine{cfg: Config{Signal: "log", LogMerge: LogMergeConfig{Small: small, Large: large}}}
	first := partOfSize(1, 32*MiB)
	first.rawBytes = 1024 * MiB
	second := partOfSize(2, 32*MiB)
	require.Equal(t, small, e.logMergeTier([]*part{first, second}))
	second.diskBytes++
	require.Equal(t, large, e.logMergeTier([]*part{first, second}))
}
