package engine

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

type seriesRootHandle struct {
	binding   bucketindex.SeriesRoot
	run       *seriestable.Run
	refs      atomic.Int32
	token     atomic.Uint64
	published atomic.Bool // Exact root named by a confirmed catalog.
	durable   bool        // Catalog ownership protects assignments to published roots.
}

func (h *seriesRootHandle) acquire() { h.refs.Add(1) }
func (h *seriesRootHandle) release() {
	if h.refs.Add(-1) == 0 {
		_ = h.run.Close()
	}
}

// Parts retain one snapshot lease until their last reader and owner have drained.
type seriesSnapshot struct {
	tokens  map[uint64]struct{}
	refs    atomic.Int32
	roots   []*seriesRootHandle
	retired int
	lineage uint64
	version uint64
}

var seriesRootToken, seriesSnapshotVersion atomic.Uint64

func newSeriesSnapshot(roots []*seriesRootHandle) *seriesSnapshot {
	version := seriesSnapshotVersion.Add(1)
	s := &seriesSnapshot{
		roots: slices.Clone(roots), tokens: make(map[uint64]struct{}, len(roots)),
		lineage: version, version: version,
	}
	slices.SortFunc(s.roots, func(a, b *seriesRootHandle) int { return strings.Compare(a.binding.Prefix, b.binding.Prefix) })
	s.refs.Store(1)
	for _, h := range s.roots {
		if h.token.Load() == 0 {
			h.token.CompareAndSwap(0, seriesRootToken.Add(1))
		}
		s.tokens[h.token.Load()] = struct{}{}
		h.acquire()
	}
	return s
}

func (s *seriesSnapshot) membershipLineage() uint64 {
	if s == nil {
		return 0
	}
	return s.lineage
}

func (s *seriesSnapshot) acquire() {
	if s != nil {
		s.refs.Add(1)
	}
}

func (s *seriesSnapshot) release() {
	if s != nil && s.refs.Add(-1) == 0 {
		for _, h := range s.roots {
			h.release()
		}
	}
}

func (s *seriesSnapshot) bindings() []bucketindex.SeriesRoot {
	if s == nil {
		return nil
	}
	out := make([]bucketindex.SeriesRoot, len(s.roots))
	for i, h := range s.roots {
		out[i] = h.binding
	}
	return out
}

func (s *seriesSnapshot) workspace(matchers int) int64 {
	var largest int64
	if s != nil {
		for _, h := range s.roots {
			n := buildbudget.Mul(int64(matchers+4), h.run.MaxPageBytes())
			n = buildbudget.Add(n, buildbudget.Mul(int64(max(matchers, 1)), (int64(h.run.Count())+63)/64*8))
			largest = max(largest, n)
		}
	}
	return largest
}

func (s *seriesSnapshot) lookup(ctx context.Context, id signal.SeriesID, visit func([]byte) error) (bool, error) {
	if s == nil {
		return false, nil
	}
	for _, h := range s.roots {
		r, err := h.run.NewReader(ctx)
		if err != nil {
			return false, err
		}
		raw, ok, err := r.LookupRaw(id)
		if err == nil && ok {
			err = visit(raw)
		}
		closeErr := r.Close()
		if err != nil {
			return false, err
		}
		if closeErr != nil {
			return false, closeErr
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

func (s *seriesSnapshot) visit(ctx context.Context, matchers []fetch.Matcher, visit func(signal.SeriesID, []byte) error) error {
	return s.visitWithOrdinal(ctx, matchers, func(id signal.SeriesID, raw []byte, _ compactLookupHint) error {
		return visit(id, raw)
	})
}

func (s *seriesSnapshot) visitWithOrdinal(
	ctx context.Context, matchers []fetch.Matcher, visit func(signal.SeriesID, []byte, compactLookupHint) error,
) error {
	if s == nil {
		return nil
	}
	for _, h := range s.roots {
		it, err := h.run.Resolve(ctx, matchers)
		if err != nil {
			return err
		}
		for it.Next() {
			hint := compactLookupHint{digest: h.binding.ManifestDigest, ordinal: it.Ordinal()}
			if err = visit(it.ID(), it.Raw(), hint); err != nil {
				_ = it.Close()
				return err
			}
		}
		err = it.Err()
		closeErr := it.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func (e *Engine) prepareSeriesRoots(
	ctx context.Context, bindings []bucketindex.SeriesRoot, incomingRetired ...[]bucketindex.SeriesRoot,
) (*seriesSnapshot, error) {
	if len(bindings) > 0 {
		if err := e.validateSeparateSeries(); err != nil {
			return nil, err
		}
		if !e.cfg.SeparateSeries {
			return nil, errors.New("engine: separate series catalog requires opt-in")
		}
	}
	retired := e.seriesRetired
	if len(incomingRetired) > 0 {
		var err error
		retired, err = bucketindex.MergeSeriesRoots(retired, incomingRetired[0])
		if err != nil {
			return nil, err
		}
	}
	merged, _, err := bucketindex.MergeSeriesCatalog(e.seriesTable.bindings(), retired, bindings, nil)
	if err != nil {
		return nil, err
	}
	if slices.Equal(merged, e.seriesTable.bindings()) {
		e.seriesTable.acquire()
		return e.seriesTable, nil
	}
	roots := make([]*seriesRootHandle, 0, len(merged))
	var opened []*seriestable.Run
	for _, binding := range merged {
		if e.seriesTable != nil {
			i := slices.IndexFunc(e.seriesTable.roots, func(h *seriesRootHandle) bool { return h.binding == binding })
			if i >= 0 {
				roots = append(roots, e.seriesTable.roots[i])
				continue
			}
		}
		run, err := e.openSeriesRoot(ctx, binding)
		if err != nil {
			for _, r := range opened {
				_ = r.Close()
			}
			return nil, errors.Wrap(err, "open shared series root")
		}
		if run.Assigned() != e.uses64BitMetricIDs() {
			_ = run.Close()
			for _, r := range opened {
				_ = r.Close()
			}
			return nil, errors.Wrap(bucketindex.ErrCorrupt, "metric descriptor root and catalog ID format disagree")
		}
		opened = append(opened, run)
		roots = append(roots, &seriesRootHandle{binding: binding, run: run, durable: true})
	}
	next := newSeriesSnapshot(roots)
	next.retired = len(retired)
	return next, nil
}

func (e *Engine) openSeriesRoot(ctx context.Context, binding bucketindex.SeriesRoot) (*seriestable.Run, error) {
	run, err := seriestable.OpenWithIDCache(ctx, e.cfg.Backend, binding.Prefix, e.seriesIDs, binding.ManifestDigest)
	if !e.cfg.PrivateSeriesBackend || e.cfg.RepairSeriesRoot == nil || !unavailableSeriesRoot(err) {
		return run, err
	}
	if repairErr := e.cfg.RepairSeriesRoot(ctx, binding); repairErr != nil {
		return nil, errors.Join(err, repairErr)
	}
	return seriestable.OpenWithIDCache(ctx, e.cfg.Backend, binding.Prefix, e.seriesIDs, binding.ManifestDigest)
}

func (e *Engine) installSeriesRootsLocked(ctx context.Context, bindings []bucketindex.SeriesRoot) error {
	next, err := e.prepareSeriesRoots(ctx, bindings)
	if err != nil {
		return err
	}
	return e.installSeriesSnapshotLocked(next, nil)
}

func (e *Engine) installSeriesSnapshotLocked(next *seriesSnapshot, retired []bucketindex.SeriesRoot) error {
	if len(retired) > 0 {
		merged, err := bucketindex.MergeSeriesRoots(e.seriesRetired, retired)
		if err != nil {
			next.release()
			return err
		}
		e.seriesRetired = merged
	}
	old := e.seriesTable
	e.seriesTable = next
	old.release()
	return nil
}

func (e *Engine) validateSeparateSeries() error {
	if e.uses64BitMetricIDs() && (!e.cfg.SeparateSeries || e.cfg.PackedWAL || e.cfg.MetricSeriesReferences) {
		return errors.New("engine: assigned metric IDs require separate series without legacy reference formats")
	}

	if e.cfg.MetricSeriesReferences && !e.cfg.SeparateSeries {
		return errors.New("engine: metric series references require separate series")
	}
	if !e.cfg.SeparateSeries {
		return nil
	}
	if e.cfg.Backend == nil || !e.cfg.DiskSeries || !e.cfg.MetricSeriesChunks {
		return errors.New("engine: separate series requires disk-series chunks")
	}
	if e.cfg.Term != nil || e.cfg.WriterID != "" {
		if e.cfg.SharedSeriesBackend == e.cfg.PrivateSeriesBackend || e.cfg.Term == nil || e.cfg.WriterID == "" ||
			e.cfg.SharedSeriesBackend && backend.IsNodeLocal(e.cfg.Backend) || e.cfg.Backend.IsEphemeral() || e.cfg.PackedWAL {
			return errors.New("engine: clustered separate series requires a supported durable backend and self-contained WAL records")
		}
	}
	return nil
}
