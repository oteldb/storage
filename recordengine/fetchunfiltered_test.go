package recordengine

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/readbudget"
)

func TestUnfilteredProjectionInsideSmallBudget(t *testing.T) {
	t.Parallel()
	const rows, width = 128 << 10, 256
	const start = rows/2 - width/2
	e, _, input := unfilteredFileFixture(t, rows)

	const limit = 4 << 20
	budget := readbudget.New(limit)
	ctx := readbudget.With(t.Context(), budget)
	request := fetch.Request{Start: start, End: start + width - 1}
	it, err := e.Fetch(ctx, request)
	require.NoError(t, err)
	got, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, got[0].Columns, 2)
	assert.Equal(t, input.Ts[start:start+width], got[0].Timestamps)
	assert.Equal(t, input.Ints[0][start:start+width], got[0].Columns[0].Int64)
	assert.Equal(t, input.Bytes[0][start:start+width], got[0].Columns[1].Bytes)
	assert.EqualValues(t, limit, budget.Remaining())
}

func TestUnfilteredQuarterPartInsideSmallBudget(t *testing.T) {
	t.Parallel()
	const rows = 128 << 10
	const start, end = rows / 2, 3 * rows / 4
	e, be, input := unfilteredFileFixture(t, rows)
	require.Len(t, e.parts, 1)
	part := e.parts[0]
	part.granuleTimes(t.Context())
	be.Reset()

	const limit = 28 << 20
	budget := readbudget.New(limit)
	ctx := readbudget.With(t.Context(), budget)
	it, err := e.Fetch(ctx, fetch.Request{Start: start, End: end - 1})
	require.NoError(t, err)
	batches, err := fetch.Drain(ctx, it)
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Len(t, batches[0].Columns, 2)
	assert.Equal(t, input.Ts[start:end], batches[0].Timestamps)
	assert.Equal(t, input.Ints[0][start:end], batches[0].Columns[0].Int64)
	assert.Equal(t, input.Bytes[0][start:end], batches[0].Columns[1].Bytes)
	var fullRead int64
	for _, name := range []string{colTs, "status", "body"} {
		desc, ok := part.reader.ColumnDescByName(name)
		require.True(t, ok)
		fullRead += desc.Bytes
	}
	assert.Less(t, be.Bytes(), fullRead, be.Report())
	assert.EqualValues(t, limit, budget.Remaining())
}
