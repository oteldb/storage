package partsync

import (
	"context"
	"slices"
	"sync"

	"github.com/go-faster/errors"
	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
)

// repairCopyConcurrency bounds how many distinct parts one repair batch copies at once. A copy
// moves a whole part over the network, so the batch is deliberately narrow: repair is anti-entropy
// and runs again next cycle.
const repairCopyConcurrency = 2

// WantResult is one want's outcome in a repair batch, positionally matched to the want.
//
// OK false with a nil Err is definitive absence over the peers asked; a non-nil Err is a transient
// failure and says nothing about whether the part exists.
type WantResult struct {
	// Entry is the index entry of the part that came across, valid only when OK.
	Entry bucketindex.Entry
	// SeriesRoots are synced descriptor dependencies from the source catalog.
	SeriesRoots []bucketindex.SeriesRoot
	// ReferenceCatalog supplies the reference bindings used by the copied part.
	ReferenceCatalog *bucketindex.Index
	// OK reports that a satisfying part is now local.
	OK bool
	// Err is a transient failure — a peer that could not be asked, or a copy that did not finish.
	Err error
}

// FetchWants makes local a part discharging each want — the part itself, or the largest part
// containing every block it covered at a higher level — by pulling its objects from whichever peer
// holds it, and returns one result per want in the same order.
//
// The whole cycle's wants are answered together because that is what bounds the work: each peer's
// bucket index is read exactly once for the batch, and a part discharging several wants is copied
// once. Nothing survives the call — a peer index cached across cycles would let repair act on a
// stale view of what peers hold.
//
// Peers are consulted in a shuffled order, so equal candidates spread the repair load instead of
// every recovering node converging on whichever peer sorts first.
//
// A want no peer's index names is then asked of the peers' disks — one listing per peer, again once
// for the batch — and answered by the exact prefix from any peer holding a complete copy of it. An
// index is a copy of whichever owner's index last superseded it and is not evidence of what that
// peer holds.
//
// OK is false with a nil error only when every peer *given to it* answered, both its index and its
// listing, and none of them named or held a satisfying part. A peer that could not be reached is a
// transient failure and is reported as an error, because the difference decides whether the owner
// may ever conclude the data is gone.
//
// That is absence over the peers asked, not over the shard's owners, and the two coincide only
// when the caller says so: only the caller knows the expected owner set (see
// [bucketindex.WantIncomplete]). Acknowledging a loss on this answer alone would fabricate a hole
// over an owner that is merely restarting.
//
// A peer's own hole never counts as a satisfying part — [bucketindex.Index.Satisfying] admits only
// data-bearing entries — so an acknowledged loss cannot propagate from one owner to the next.
//
// The index is deliberately not installed: the caller commits the entries through its own index
// commit, which is what discharges the wants.
func (s *Syncer) FetchWants(
	ctx context.Context, enginePrefix string, peers []string, wants []bucketindex.Want,
) []WantResult {
	out := make([]WantResult, len(wants))

	if enginePrefix == "" || !ValidKey(enginePrefix) {
		err := errors.Errorf("invalid engine prefix %q", enginePrefix)
		for i := range out {
			out[i].Err = err
		}

		return out
	}

	if len(wants) == 0 {
		return out
	}

	views, local, firstErr := s.repairIndexes(ctx, enginePrefix, peers)
	if errors.Is(firstErr, errSeparateSeries) {
		return failedWants(out, firstErr)
	}

	// One set of relations per peer, answering every want of the batch with the closures it has
	// already computed.
	rels := make([]*bucketindex.Relations, len(views))
	roots := make(map[string][]bucketindex.SeriesRoot, len(views))
	catalogs := make(map[string]*bucketindex.Index)
	for i := range views {
		rels[i] = views[i].ix.Relations(local.Lineage()...)
		roots[views[i].addr] = views[i].ix.SeriesDependencies()
		if len(views[i].ix.MetricSeriesRanges) != 0 {
			catalogs[views[i].addr] = views[i].ix
		}
	}

	tasks := make(map[string]*copyTask)

	enqueue := func(i int, addr string, ent bucketindex.Entry) {
		t, seen := tasks[ent.Prefix]
		if !seen {
			t = &copyTask{addr: addr, entry: ent}
			tasks[ent.Prefix] = t
		}

		t.wants = append(t.wants, i)
	}

	var silent []int

	for i := range wants {
		if addr, ent, ok := selectSatisfying(views, rels, wants[i]); ok {
			enqueue(i, addr, ent)
		} else {
			silent = append(silent, i)
		}
	}

	// A peer's index is a copy of whichever owner's index last superseded it and says nothing about
	// that peer's disk, so a want no index names is asked of the disks: one listing per peer for the
	// batch, and the want's own prefix is taken from any peer holding a complete copy.
	if len(silent) > 0 {
		holdings, listErr := s.peerHoldings(ctx, enginePrefix, peers)
		if firstErr == nil {
			firstErr = listErr
		}

		for _, i := range silent {
			if addr, ok := selectHeld(holdings, wants[i].Prefix); ok {
				enqueue(i, addr, wants[i].Entry())
			} else {
				out[i].Err = firstErr
			}
		}
	}

	s.runCopies(ctx, enginePrefix, tasks, roots, peers)

	for _, t := range tasks {
		for _, i := range t.wants {
			if t.err != nil {
				out[i].Err = t.err

				continue
			}

			out[i].Entry, out[i].OK = t.entry, true
			out[i].SeriesRoots = roots[t.addr]
			out[i].ReferenceCatalog = catalogs[t.addr]
		}
	}

	return out
}

// FetchWant is [Syncer.FetchWants] for a single want.
func (s *Syncer) FetchWant(
	ctx context.Context, enginePrefix string, peers []string, w bucketindex.Want,
) (bucketindex.Entry, bool, error) {
	r := s.FetchWants(ctx, enginePrefix, peers, []bucketindex.Want{w})[0]

	return r.Entry, r.OK, r.Err
}

// copyTask is one part to copy, and the indices of the wants it discharges.
type copyTask struct {
	addr  string
	entry bucketindex.Entry
	wants []int

	err error
}

// runCopies copies each distinct part once, bounded by [repairCopyConcurrency].
func (s *Syncer) runCopies(
	ctx context.Context, enginePrefix string, tasks map[string]*copyTask,
	roots map[string][]bucketindex.SeriesRoot, peers []string,
) {
	dependencies := make(map[bucketindex.SeriesRoot]error)
	for _, task := range tasks {
		for _, root := range roots[task.addr] {
			err, checked := dependencies[root]
			if !checked {
				err = s.ensureRepairRoot(ctx, enginePrefix, peers, root)
				dependencies[root] = err
			}
			if err != nil {
				task.err = err
				break
			}
		}
	}

	var wg sync.WaitGroup

	sem := make(chan struct{}, repairCopyConcurrency)

	for _, t := range tasks {
		if t.err != nil {
			continue
		}
		sem <- struct{}{}

		wg.Go(func() {
			defer func() { <-sem }()

			st, err := s.copyPart(ctx, t.addr, enginePrefix, t.entry.Prefix)
			s.account(st, err)

			if err != nil {
				t.err = errors.Wrapf(err, "copy part %q from %q", t.entry.Prefix, t.addr)

				return
			}

			zctx.From(ctx).Info("partsync: repaired part from peer",
				zap.String("prefix", enginePrefix), zap.String("peer", t.addr),
				zap.String("part", t.entry.Prefix),
				zap.Int("objects", st.Copied), zap.Int64("bytes", st.CopiedBytes))
		})
	}

	wg.Wait()
}

// peerView is one peer's bucket index as of this batch, or the reason it could not be read.
type peerView struct {
	addr string
	ix   *bucketindex.Index
}

// peerIndexes reads every peer's bucket index concurrently, once for the batch, and returns the
// readable ones in shuffled peer order together with the first failure among the rest.
//
// Results are collected into a slice aligned to the peer order rather than taken as they arrive:
// selection must not depend on which peer answers first, or "prefer the most satisfying part"
// stops holding. Nothing cancels a sibling fetch either — a canceled fetch would be reported as a
// failure this node did not actually suffer, and every failure here is load-bearing evidence that
// absence is *not* definitive.
func (s *Syncer) peerIndexes(
	ctx context.Context, enginePrefix string, peers []string,
) (views []peerView, firstErr error) {
	indexKey := enginePrefix + "/" + bucketindex.Object
	order := s.shuffled(peers)

	type result struct {
		ix  *bucketindex.Index
		err error
	}

	results := make([]result, len(order))

	var wg sync.WaitGroup

	for i, p := range order {
		wg.Go(func() {
			data, err := s.client.Fetch(ctx, p, indexKey)
			if err != nil {
				// A peer with no index at all names nothing (its disk is still asked, see
				// peerHoldings); anything else is a peer we could not ask, which is not evidence of
				// absence.
				if !errors.Is(err, ErrNotExist) {
					results[i].err = err
				}

				return
			}

			ix, err := bucketindex.Decode(data)
			if err != nil {
				if seriesErr := rejectSeriesCatalogBytes(data); seriesErr != nil {
					results[i].err = seriesErr
				} else {
					results[i].err = errors.Wrapf(err, "decode index from %q", p)
				}
				return
			}
			if err := validateClusterSeriesCatalog(ix); err != nil {
				results[i].err = err
				return
			}

			results[i].ix = ix
		})
	}

	wg.Wait()

	views = make([]peerView, 0, len(order))

	for i, r := range results {
		if errors.Is(r.err, errSeparateSeries) {
			return nil, r.err
		}
		if r.err != nil && firstErr == nil {
			firstErr = r.err
		}

		if r.ix != nil {
			views = append(views, peerView{addr: order[i], ix: r.ix})
		}
	}

	return views, firstErr
}

// peerHolding is the parts one peer's disk holds a complete copy of, whatever its index says.
type peerHolding struct {
	addr  string
	parts map[string]struct{}
}

// peerHoldings lists every peer's engine prefix concurrently, once for the batch, and returns the
// readable listings in shuffled peer order with the first failure among the rest. A listing that
// could not be read is transient, exactly as an unreadable index is.
func (s *Syncer) peerHoldings(
	ctx context.Context, enginePrefix string, peers []string,
) (holdings []peerHolding, firstErr error) {
	order := s.shuffled(peers)

	type result struct {
		parts map[string]struct{}
		err   error
	}

	results := make([]result, len(order))

	var wg sync.WaitGroup

	for i, p := range order {
		wg.Go(func() {
			listed, err := s.client.List(ctx, p, enginePrefix)
			if err != nil {
				results[i].err = err

				return
			}

			results[i].parts = manifestParts(listed, enginePrefix)
		})
	}

	wg.Wait()

	holdings = make([]peerHolding, 0, len(order))

	for i, r := range results {
		if r.err != nil && firstErr == nil {
			firstErr = r.err
		}

		if r.parts != nil {
			holdings = append(holdings, peerHolding{addr: order[i], parts: r.parts})
		}
	}

	return holdings, firstErr
}

// selectHeld picks the first peer, in shuffled order, whose disk holds a complete copy of prefix.
func selectHeld(holdings []peerHolding, prefix string) (addr string, ok bool) {
	// A want naming blocks rather than a part — one member of a split group a repair still needs —
	// has no prefix to look for, and the empty one must never match a listing.
	if prefix == "" {
		return "", false
	}

	for _, h := range holdings {
		if _, found := h.parts[prefix]; found {
			return h.addr, true
		}
	}

	return "", false
}

// shuffled returns peers in a random order, so two nodes repairing the same want from the same set
// of equally good peers do not both pull from the first one in list order.
func (s *Syncer) shuffled(peers []string) []string {
	out := slices.Clone(peers)

	s.rndMu.Lock()
	defer s.rndMu.Unlock()

	s.rnd.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })

	return out
}

// selectSatisfying picks the best entry discharging w across the peers' indexes. Peers are
// consulted in the given (shuffled) order and [betterCandidate] is strict, so equal candidates
// resolve to whichever peer the shuffle put first rather than to a fixed one.
func selectSatisfying(
	views []peerView, rels []*bucketindex.Relations, w bucketindex.Want,
) (addr string, best bucketindex.Entry, ok bool) {
	for i, v := range views {
		cand, found := rels[i].Satisfying(w)
		if !found {
			continue
		}

		if !ok || betterCandidate(cand, best) {
			addr, best, ok = v.addr, cand, true
		}
	}

	return addr, best, ok
}

// betterCandidate orders satisfying entries the way [bucketindex.Index.Satisfying] orders them
// within one index: the widest interval, then the deepest merge level, so a repair fetches the
// fewest objects for the most data.
func betterCandidate(a, b bucketindex.Entry) bool {
	switch {
	case a.Blocks.Len() != b.Blocks.Len():
		return a.Blocks.Len() > b.Blocks.Len()
	case a.Level != b.Level:
		return a.Level > b.Level
	default:
		return a.Prefix < b.Prefix
	}
}

// copyPart mirrors one part's objects from a peer, with the same ordering discipline as a whole
// prefix sync: the manifest lands after the objects it names, so a crash mid-copy leaves an
// unopenable — and therefore uncommitted — part rather than a manifest promising objects that are
// not there.
func (s *Syncer) copyPart(ctx context.Context, addr, enginePrefix, partPrefix string) (Stats, error) {
	var st Stats

	if !ValidKey(partPrefix) {
		return st, errors.Errorf("invalid part prefix %q", partPrefix)
	}

	remote, err := s.client.List(ctx, addr, partPrefix)
	if err != nil {
		return st, errors.Wrap(err, "list peer part")
	}

	if len(remote) == 0 {
		return st, errors.Errorf("peer %q lists no objects for part %q", addr, partPrefix)
	}

	local, err := s.local.List(ctx, partPrefix)
	if err != nil {
		return st, errors.Wrap(err, "list local part")
	}

	have := make(map[string]struct{}, len(local))
	for _, k := range local {
		have[k] = struct{}{}
	}

	indexKey := enginePrefix + "/" + bucketindex.Object
	immutable, manifests, mutable := classifyFetch(remote, enginePrefix, indexKey, have)

	for _, group := range [][]string{immutable, manifests, mutable} {
		for _, k := range group {
			n, err := s.fetchWriteObject(ctx, addr, partOf(k, enginePrefix), k)
			if err != nil {
				// Unlike a whole-prefix sync, a missing object is fatal here: the caller is about to
				// commit an index entry naming this part, and a part it could not fully copy must
				// not become one.
				return st, errors.Wrapf(err, "fetch %q", k)
			}

			st.Copied++
			st.CopiedBytes += n
		}
	}

	if err := backend.SyncPrefix(ctx, s.local, partPrefix); err != nil {
		return st, errors.Wrapf(err, "sync part %q", partPrefix)
	}

	st.Synced = st.Copied > 0

	return st, nil
}
