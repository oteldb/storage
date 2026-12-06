package recordengine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/faultbackend"
	"github.com/oteldb/storage/encoding/compress"
	"github.com/oteldb/storage/internal/memlimit"
)

// TestAdmissionReservesWhatTheSourcesNeed: a merge whose sources, encoder and writers' floor need more
// than its share asks admission for that, not the share, so it never holds more than it reserved.
func TestAdmissionReservesWhatTheSourcesNeed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	var asked []int64

	admit := func(_ context.Context, bytes int64, _ bool) (func(), bool, error) {
		asked = append(asked, bytes)

		return func() {}, true, nil
	}

	const share = 1 << 20

	e := wideDictEngine(t, backend.Memory(), Config{MergeMemoryBytes: share, MergeAdmission: admit}, 3, 4, 8<<10, 2)
	need, ok := e.mergeNeed(ctx, e.parts)
	require.True(t, ok)
	require.Greater(t, need, e.mergeMemoryBudgetBytes(), "the sources must need more than the share for the test to mean anything")

	require.NoError(t, e.MergeWith(ctx, MergeOptions{Force: true}))
	require.NotEmpty(t, asked)
	assert.Greater(t, asked[0], e.mergeMemoryBudgetBytes(), "the merge must reserve what it needs")
}

// TestOpenGrantedCoversAShortGrant: a grant the opened sources outgrow — one reserved without a
// manifest bound — is topped up without waiting, declined for a merge that may not wait, and
// otherwise handed back and waited for whole.
func TestOpenGrantedCoversAShortGrant(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	e := wideDictEngine(t, backend.Memory(), Config{MergeMemoryBytes: -1}, 3, 4, 8<<10, 2)
	coders := &mergeCoders{
		frames:  compress.NewCompressor(compress.AlgorithmZSTD, compress.LevelDefault),
		objects: compress.NewCompressor(compress.AlgorithmZSTD, compress.LevelDefault),
	}

	for _, tc := range []struct {
		name         string
		busy, wait   bool
		declined     bool
		wantWaitLast bool
	}{
		{name: "free", busy: false, wait: false},
		{name: "busy background", busy: true, wait: false, declined: true},
		{name: "busy waiting", busy: true, wait: true, wantWaitLast: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var waits []bool

			admit := func(_ context.Context, _ int64, wait bool) (func(), bool, error) {
				waits = append(waits, wait)
				if tc.busy && !wait {
					return nil, false, nil
				}

				return func() {}, true, nil
			}

			g := &mergeGrant{bytes: 1, release: func() {}, wait: tc.wait, admit: admit}
			if !tc.wait {
				g.writerGrowth = 8 << 20
			}

			sources, limit, _, err := e.openGranted(ctx, e.parts, g, coders, 0, 0)
			if tc.declined {
				require.ErrorIs(t, err, errMergeDeclined)

				return
			}

			require.NoError(t, err)
			require.Len(t, sources, len(e.parts))
			defer closeMergeSources(sources)

			_, reserve, need := mergeWriterBudget(e.cfg.Schema, g.bytes, sources, coders, 0, 0)
			assert.GreaterOrEqual(t, g.bytes, need+g.writerGrowth, "the grant must cover opened sources and writer growth")
			assert.GreaterOrEqual(t, limit, 2*reserve)
			assert.Equal(t, tc.wantWaitLast, waits[len(waits)-1])
		})
	}
}

func TestMergeGrantTopAndRegrant(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type call struct {
		bytes int64
		wait  bool
	}

	var (
		calls    []call
		released []int64
		refuse   bool
	)

	admit := func(_ context.Context, bytes int64, wait bool) (func(), bool, error) {
		calls = append(calls, call{bytes, wait})
		if refuse && !wait {
			return nil, false, nil
		}

		return func() { released = append(released, bytes) }, true, nil
	}

	g := &mergeGrant{bytes: 10, release: func() { released = append(released, 10) }, wait: true, admit: admit}

	ok, err := g.top(ctx, 5)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, int64(15), g.bytes)
	assert.Equal(t, []call{{5, false}}, calls, "a top-up never waits")

	refuse = true

	ok, err = g.top(ctx, 5)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Equal(t, int64(15), g.bytes)

	require.NoError(t, g.regrant(ctx, 30))
	assert.ElementsMatch(t, []int64{10, 5}, released, "the grant is handed back before queueing for the whole")
	assert.Equal(t, call{30, true}, calls[len(calls)-1])
	assert.Equal(t, int64(30), g.bytes)

	g.done()
	g.done()
	assert.ElementsMatch(t, []int64{10, 5, 30}, released, "done hands back once")

	unbounded := &mergeGrant{bytes: 10}
	ok, err = unbounded.top(ctx, 5)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, int64(15), unbounded.bytes, "without admission the grant only records what the merge holds")
}

func TestGrowMergeWriterUsesSharedHeadroom(t *testing.T) {
	t.Parallel()
	const mib = int64(1 << 20)
	for _, tc := range []struct {
		name              string
		spare, need, want int64
	}{
		{name: "fits", spare: 150 * mib, need: 201 * mib, want: 201 * mib},
		{name: "busy", spare: 60 * mib, need: 201 * mib, want: 78 * mib},
		{name: "borrows_idle_share", spare: 600 * mib, need: 601 * mib, want: 601 * mib},
		{name: "exact_shortfall", spare: 2 * mib, need: 80 * mib, want: 80 * mib},
		{name: "beyond_pool", spare: 817 * mib, need: 1000 * mib, want: 78 * mib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pool := memlimit.NewPool(1024 * mib)
			e := New(Config{
				Schema: headTestSchema, MergeMemoryBytes: pool.Total(), MergeAdmission: poolAdmission(pool),
				MergeConcurrency: func() int { return 2 },
			})
			held, ok := pool.TryAcquire(pool.Total() - 206*mib - tc.spare)
			require.True(t, ok)
			defer held()
			initial, ok := pool.TryAcquire(206 * mib)
			require.True(t, ok)
			g := &mergeGrant{bytes: 206 * mib, tight: true, release: initial, admit: e.cfg.MergeAdmission}
			limit, err := e.growMergeWriter(t.Context(), g, 78*mib, tc.need)
			require.NoError(t, err)
			require.Equal(t, tc.want, limit)
			require.Equal(t, 206*mib+(limit-78*mib), g.bytes)
			g.done()
			after, ok := pool.TryAcquire(206*mib + tc.spare)
			require.True(t, ok, "the initial reservation and any top-up must both be returned")
			after()
		})
	}
}

// Keep the output small enough that these tests exercise admission rather than writer sealing.
func mergeAdmissionFixture(t *testing.T, be backend.Backend, parts int) *Engine {
	t.Helper()
	e := streamedEngineWithBackend(t, streamedShape{seed: 4, parts: parts, streams: 2, rows: 64, granule: 32}, be)
	e.cfg.MergeMemoryBytes = 256 << 20
	t.Cleanup(func() { require.NoError(t, e.Close(context.Background())) })
	return e
}

func TestBackgroundMergeRetriesSmallerRun(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := mergeAdmissionFixture(t, backend.Memory(), 4)
	rows, digest := recordDigest(t, e)
	opts := MergeOptions{Background: true}
	capBytes := e.mergeCapBytes(ctx)
	profile := e.mergeProfile()
	full := e.selectMergePartsProfile(e.parts, opts, capBytes, profile, maxTierParts)
	small := e.selectMergePartsProfile(e.parts, opts, capBytes, profile, 2)
	require.Len(t, full, 4)
	require.Len(t, small, 2)
	fullBytes := e.planMergePath(ctx, full, capBytes, true).bytes
	smallBytes := e.planMergePath(ctx, small, capBytes, true).bytes
	require.Less(t, smallBytes, fullBytes)

	pool := memlimit.NewPool(e.cfg.MergeMemoryBytes)
	held, ok := pool.TryAcquire(pool.Total() - smallBytes)
	require.True(t, ok)
	defer held()
	var attempts []int64
	e.cfg.MergeAdmission = func(_ context.Context, bytes int64, wait bool) (func(), bool, error) {
		require.False(t, wait)
		attempts = append(attempts, bytes)
		release, ok := pool.TryAcquire(bytes)
		return release, ok, nil
	}

	changed, err := e.MergeStep(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, []int64{fullBytes, smallBytes}, attempts)
	require.Truef(t, changed, "admitted merge made no progress (deferred: %t, rejected: %d)", e.MergeDeferred(), e.MergeShape().NonReducingMerges)
	assert.Equal(t, 3, e.PartCount(), "two of four inputs should have merged")
	assert.False(t, e.MergeDeferred())
	release, ok := pool.TryAcquire(smallBytes)
	require.True(t, ok, "the job must release its reservation")
	release()
	assert.Empty(t, unindexedParts(t, e))
	gotRows, gotDigest := recordDigest(t, e)
	assert.Equal(t, rows, gotRows)
	assert.Equal(t, digest, gotDigest)
}

func TestBackgroundMergeReservesWriterBeforeBuilding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	be := faultbackend.Wrap(backend.Memory())
	e := mergeAdmissionFixture(t, be, 2)
	before := e.PartPrefixes()

	minimum, known := e.mergeNeed(ctx, e.parts)
	require.True(t, known)
	require.Greater(t, e.planMergePath(ctx, e.parts, 0, true).bytes, minimum)
	pool := memlimit.NewPool(e.cfg.MergeMemoryBytes)
	held, ok := pool.TryAcquire(pool.Total() - minimum)
	require.True(t, ok)
	defer held()
	e.cfg.MergeAdmission = poolAdmission(pool)
	be.Add(faultbackend.Rule{Kind: faultbackend.Write, Err: errInjected})

	changed, err := e.MergeStep(ctx, MergeOptions{Background: true})
	require.NoError(t, err)
	assert.False(t, changed)
	assert.True(t, e.MergeDeferred())
	assert.Equal(t, before, e.PartPrefixes())
	assert.Zero(t, e.MergeShape().NonReducingMerges, "admission must not count as a discarded rewrite")

	be.Reset()
	held()
	changed, err = e.MergeStep(ctx, MergeOptions{Background: true})
	require.NoError(t, err)
	require.Truef(t, changed, "admitted merge made no progress (deferred: %t, rejected: %d)", e.MergeDeferred(), e.MergeShape().NonReducingMerges)
	assert.Equal(t, 1, e.PartCount())
	assert.False(t, e.MergeDeferred())
}
