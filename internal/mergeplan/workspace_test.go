package mergeplan

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkspacePeak(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		plan Workspace
		want int64
	}{
		{name: "opening peak", plan: Workspace{Resident: 50, Open: 30, Output: 20}, want: 80},
		{name: "writer peak", plan: Workspace{Resident: 50, Open: 30, Output: 60}, want: 110},
		{name: "half for output", plan: Workspace{Resident: 50, Output: 20, HalfForOutput: true}, want: 100},
		{name: "saturates", plan: Workspace{Resident: math.MaxInt64 - 1, Output: 10}, want: math.MaxInt64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, tt.plan.Bytes())
		})
	}
}
