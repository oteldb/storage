package recordengine_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/backendtest"
	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/recordengine"
	"github.com/oteldb/storage/signal"
)

func logLabelBloomFixture(t *testing.T) (*recordengine.Engine, backendtest.SizedByteCounter, string) {
	t.Helper()
	ctx := t.Context()
	fs, err := file.New(t.TempDir())
	require.NoError(t, err)
	be := backendtest.NewSizedByteCounter(fs)
	e := newEngine(t, be)
	t.Cleanup(func() { _ = e.CloseWAL() })
	ingest(t, e, mkScopedBatch("api",
		rrec{ts: 10, body: "first", attr: [2]string{"request.id", "one"}},
		rrec{ts: 20, body: "second", attr: [2]string{"request.id", "two"}},
	))
	require.NoError(t, e.Flush(ctx))
	first := e.PartPrefixes()[0]
	ingest(t, e, mkScopedBatch("app", rrec{ts: 30, body: "other"}))
	require.NoError(t, e.Flush(ctx))
	return e, be, first
}

func TestLogLabelBloomPrunesParts(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		label string
		want  []string
	}{
		{label: "unknown_attribute"},
		{label: "request.id", want: []string{"first", "second"}},
		{label: "request_id", want: []string{"first", "second"}},
		{label: "service.name", want: []string{"first", "second", "other"}},
		{label: "scope_kind", want: []string{"first", "second", "other"}},
	} {
		t.Run(tt.label, func(t *testing.T) {
			t.Parallel()
			e, be, _ := logLabelBloomFixture(t)
			be.Reset()
			req := fetch.Request{Signal: signal.Log, Start: 0, End: 40, RequiredLogLabels: []string{tt.label}}
			got := fetchAll(t, e, req)
			rows := make([]string, 0, len(tt.want))
			for _, b := range got {
				rows = append(rows, bodies(b)...)
			}
			require.ElementsMatch(t, tt.want, rows)
			if len(tt.want) == 0 {
				require.Zero(t, be.Reads())
			}
		})
	}
}

func TestLogLabelBloomWithoutKeyFooter(t *testing.T) {
	t.Parallel()
	// An older part with a nonconstant attributes column and no footer cannot prove absence.
	_, be, first := logLabelBloomFixture(t)
	ctx := t.Context()
	require.NoError(t, be.Delete(ctx, first+"/keys.bin"))
	legacy := newEngine(t, be)
	t.Cleanup(func() { _ = legacy.CloseWAL() })
	require.NoError(t, legacy.LoadParts(ctx))
	got := fetchAll(t, legacy, fetch.Request{
		Signal: signal.Log, Start: 0, End: 40, RequiredLogLabels: []string{"unknown_attribute"},
	})
	require.Len(t, got, 1)
	require.Equal(t, []string{"first", "second"}, bodies(got[0]))
}
