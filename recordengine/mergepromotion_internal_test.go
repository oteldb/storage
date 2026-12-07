package recordengine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend/file"
	"github.com/oteldb/storage/internal/memlimit"
	"github.com/oteldb/storage/internal/obs/obstest"
	"github.com/oteldb/storage/signal"
)

func newPromotionEngine(t *testing.T, cfg Config) (*Engine, func(int64, int64) string) {
	t.Helper()
	ctx := t.Context()
	be, err := file.New(t.TempDir())
	require.NoError(t, err)
	cfg.Schema, cfg.Backend, cfg.Prefix = streamedSchema, be, "t/promotion"
	e := New(cfg)
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })

	id := signal.Series{}
	appendPart := func(a, b int64) string {
		t.Helper()
		batch := Batch{
			Stream: id.Hash(), Identity: func() signal.Series { return id },
			Ts: []int64{a, b}, Ints: [][]int64{{1, 1}, {1, 1}},
			Bytes: make([][][]byte, streamedSchema.numBytes()),
		}
		for k := range batch.Bytes {
			batch.Bytes[k] = [][]byte{nil, nil}
		}
		batch.Bytes[0] = [][]byte{fmt.Appendf(nil, "record %d", a), fmt.Appendf(nil, "record %d", b)}
		_, err := e.AppendBatch(&batch, AppendLimits{})
		require.NoError(t, err)
		require.NoError(t, e.Flush(ctx))
		return e.parts[len(e.parts)-1].prefix
	}

	return e, appendPart
}

func TestBackgroundMergePromotesWithContinuousHourlyWork(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var refuseNext bool
	var refused bool
	now := time.Unix(1_800_000_000, 0)
	o, metrics := obstest.New(t)
	e, appendPart := newPromotionEngine(t, Config{
		Obs: o, Tenant: "test", Signal: "log",
		Now:              func() time.Time { return now },
		MergeMemoryBytes: 2 << 30,
		MergeAdmission: func(_ context.Context, _ int64, wait bool) (func(), bool, error) {
			if wait {
				return nil, false, errors.New("background test unexpectedly waited for admission")
			}
			if refuseNext {
				refuseNext, refused = false, true
				return nil, false, nil
			}
			return func() {}, true, nil
		},
	})
	const hour = int64(time.Hour)
	const day = 2 * 24 * hour

	coldA := appendPart(day+1, day+hour+1)
	coldB := appendPart(day+2*hour+1, day+3*hour+1)
	var dailyA, dailyB string
	hot := day + 24*hour + 12*hour
	var wantRows uint64
	var wantDigest [4]uint64
	const waitMetric = "storage.merge.record.promotion.wait"
	const pendingMetric = "storage.merge.record.promotion.pending_since"
	promotionLabels := []string{"tenant", "test", "signal", "log", "tier", "6h"}
	var pendingSince int64
	// Deny two tries at a due promotion. Hourly progress must leave its original timestamp intact.
	for turn := range 10 {
		now = now.Add(30 * time.Second)
		refuseNext = turn == 3 || turn == 4
		if turn == 6 {
			yesterday := day - 24*hour
			dailyA = appendPart(yesterday+1, yesterday+7*hour+1)
			dailyB = appendPart(yesterday+12*hour+1, yesterday+19*hour+1)
			today := day + 24*hour
			appendPart(today+1, today+hour+1)
			appendPart(today+2*hour+1, today+3*hour+1)
		}
		offset := int64(4*turn + 1)
		appendPart(hot+offset, hot+offset+1)
		appendPart(hot+offset+2, hot+offset+3)
		wantRows, wantDigest = recordDigest(t, e)
		changed, err := e.MergeStep(ctx, MergeOptions{Background: true, Parallelism: 1})
		require.NoError(t, err)
		require.True(t, changed)
		rows, digest := recordDigest(t, e)
		require.Equal(t, wantRows, rows)
		require.Equal(t, wantDigest, digest)
		prefixes := e.PartPrefixes()
		if turn == 3 {
			pendingSince = now.Unix()
		}
		if turn == 3 || turn == 4 {
			pending, ok := metrics.Gauge(pendingMetric, promotionLabels...)
			require.True(t, ok)
			require.Equal(t, pendingSince, pending)
			_, samples := metrics.FloatHistogram(waitMetric, promotionLabels...)
			require.Zero(t, samples, "work that remains queued hasn't started a build")
		}
		if turn == 5 {
			pending, ok := metrics.Gauge(pendingMetric, promotionLabels...)
			require.True(t, ok)
			require.Zero(t, pending)
			sum, samples := metrics.FloatHistogram(waitMetric, promotionLabels...)
			require.EqualValues(t, 1, samples)
			require.InDelta(t, 60, sum, 1e-9, "both refused turns are included in the wait")
		}
		if turn < 5 {
			require.Contains(t, prefixes, coldA)
			require.Contains(t, prefixes, coldB)
		} else {
			require.NotContains(t, prefixes, coldA, "six-hour work must get a turn once admitted")
			require.NotContains(t, prefixes, coldB)
		}
		if turn >= 6 && turn < 9 {
			require.Contains(t, prefixes, dailyA)
			require.Contains(t, prefixes, dailyB)
		}
	}
	require.True(t, refused)
	require.NotContains(t, e.PartPrefixes(), dailyA, "promotion turns must rotate to the day tier")
	require.NotContains(t, e.PartPrefixes(), dailyB)
	const metric = "storage.merge.record.scheduling"
	require.EqualValues(t, 2, metrics.Counter(metric, "tenant", "test", "signal", "log", "tier", "6h", "trigger", "due", "outcome", "pool_refused"))
	require.EqualValues(t, 1, metrics.Counter(metric, "tier", "6h", "trigger", "due", "outcome", "published"))
	require.EqualValues(t, 1, metrics.Counter(metric, "tier", "24h", "trigger", "due", "outcome", "published"))

	require.NoError(t, e.Close(ctx))

	reopened := New(e.cfg)
	t.Cleanup(func() { require.NoError(t, reopened.Close(context.Background())) })
	require.NoError(t, reopened.LoadParts(ctx))
	rows, digest := recordDigest(t, reopened)
	require.Equal(t, wantRows, rows)
	require.Equal(t, wantDigest, digest)
}

func TestBackgroundMergeUsesSpareSlotForPromotion(t *testing.T) {
	t.Parallel()
	const workspace = 1 << 30
	pool := memlimit.NewPool(workspace)
	o, metrics := obstest.New(t)
	e, appendPart := newPromotionEngine(t, Config{
		Obs: o, Signal: "log",
		MergeMemoryBytes: 2 * workspace,
		MergeConcurrency: func() int { return 2 },
		MergeAdmission:   poolAdmission(pool),
		FlushAdmission:   pool.Acquire,
		MinFreeBytes:     -1,
		MinFreeInodes:    -1,
	})
	const hour = int64(time.Hour)
	const day = 2 * 24 * hour
	coldA := appendPart(day+1, day+hour+1)
	coldB := appendPart(day+2*hour+1, day+3*hour+1)
	hot := day + 24*hour + 12*hour
	appendPart(hot+1, hot+2)
	appendPart(hot+3, hot+4)
	appendPart(hot+hour+1, hot+hour+2)
	appendPart(hot+hour+3, hot+hour+4)
	wantRows, want := recordDigest(t, e)

	changed, err := e.MergeStep(t.Context(), MergeOptions{Background: true, Parallelism: 2})
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, 4, e.PartCount(), "the turn should publish two disjoint reductions")
	require.NotContains(t, e.PartPrefixes(), coldA)
	require.NotContains(t, e.PartPrefixes(), coldB)
	rows, digest := recordDigest(t, e)
	require.Equal(t, wantRows, rows)
	require.Equal(t, want, digest)
	require.Zero(t, pool.State().UsedBytes)
	require.EqualValues(t, 1, metrics.Counter("storage.merge.record.scheduling", "tier", "6h", "trigger", "spare", "outcome", "published"))
}
