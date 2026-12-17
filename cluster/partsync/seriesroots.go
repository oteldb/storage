package partsync

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/seriestable"
)

var errSeparateSeries = errors.New("partsync: separate series catalogs are unsupported")

func rejectSeriesCatalogBytes(raw []byte) error {
	if len(raw) >= 3 && raw[0] == 'B' && raw[1] == 'I' && raw[2] >= 9 {
		return errSeparateSeries
	}
	return nil
}

func validateClusterSeriesCatalog(ix *bucketindex.Index) error {
	if ix.MetricFeatures&bucketindex.MetricFeatureAssignedIDs != 0 {
		return errSeparateSeries
	}
	if len(ix.MetricSeriesRanges) != 0 && ix.MetricSeriesRanges[0].Term == 0 {
		return errSeparateSeries
	}
	if ix.HasSeparateSeries() && ix.MetricFeatures&bucketindex.MetricFeatureSharedSeries == 0 {
		return errSeparateSeries
	}
	return nil
}

func failedWants(out []WantResult, err error) []WantResult {
	for i := range out {
		out[i].Err = err
	}
	return out
}

func (s *Syncer) localMirrorIndex(ctx context.Context, key string) ([]byte, backend.Version, *bucketindex.Index, error) {
	raw, version, err := s.local.ReadVersioned(ctx, key)
	if err != nil {
		return nil, backend.VersionAbsent, nil, errors.Wrap(err, "read local index")
	}
	ix, err := decodeMirrorIndex(raw)
	if err != nil {
		return nil, backend.VersionAbsent, nil, err
	}
	if ix == nil {
		ix = &bucketindex.Index{} // Legacy corruption can be overwritten by the mirror.
	}
	return raw, version, ix, nil
}

func decodeMirrorIndex(raw []byte) (*bucketindex.Index, error) {
	ix, err := bucketindex.Decode(raw)
	if err != nil {
		// A damaged or unknown descriptor catalog must never be treated as an empty copy.
		return nil, rejectSeriesCatalogBytes(raw)
	}
	return ix, validateClusterSeriesCatalog(ix)
}

func mergeMirrorSeries(installed *bucketindex.Index, raw []byte, local *bucketindex.Index) (*bucketindex.Index, []byte, error) {
	if !installed.HasSeparateSeries() {
		return installed, raw, nil
	}
	active, retired, err := bucketindex.MergeSeriesCatalog(
		installed.SeriesRoots, installed.RetiredSeriesRoots, local.SeriesRoots, local.RetiredSeriesRoots,
	)
	if err != nil {
		return nil, nil, err
	}
	mark := max(installed.MetricRefHighWater, local.MetricRefHighWater)
	ranges, err := bucketindex.MergeMetricSeriesRanges(installed.MetricSeriesRanges, local.MetricSeriesRanges)
	if err != nil {
		return nil, nil, err
	}
	if slices.Equal(active, installed.SeriesRoots) && slices.Equal(retired, installed.RetiredSeriesRoots) &&
		mark == installed.MetricRefHighWater && slices.Equal(ranges, installed.MetricSeriesRanges) {
		return installed, raw, nil
	}
	merged := *installed
	merged.SeriesRoots, merged.RetiredSeriesRoots = active, retired
	merged.MetricRefHighWater = mark
	merged.MetricSeriesRanges = ranges
	return &merged, merged.AppendBinary(nil), nil
}

func syncAdoptedSeries(ctx context.Context, b backend.Backend, enginePrefix string, installed, local *bucketindex.Index) error {
	if installed.HasSeparateSeries() && len(installed.Entries) != 0 && len(installed.SeriesRoots) == 0 {
		return errors.Wrap(bucketindex.ErrCorrupt, "sample catalog has no descriptor roots")
	}
	installedRoots, localRoots := installed.SeriesDependencies(), local.SeriesDependencies()
	if _, err := bucketindex.MergeSeriesRoots(installedRoots, localRoots); err != nil {
		return err
	}
	existing := make(map[string]struct{}, len(localRoots))
	for _, root := range localRoots {
		existing[root.Prefix] = struct{}{}
	}
	for _, root := range installedRoots {
		if err := validateRootScope(enginePrefix, root); err != nil {
			return err
		}
		if _, ok := existing[root.Prefix]; ok {
			// A locally committed root may have lost objects since it was installed.
			for _, name := range []string{"manifest", "series-index", "c/0"} {
				if _, err := backend.SizeOf(ctx, b, root.Prefix+"/"+name); err != nil {
					return errors.Wrapf(err, "check descriptor root %q", root.Prefix)
				}
			}
			continue
		}
		run, err := seriestable.Open(ctx, b, root.Prefix, root.ManifestDigest)
		if err != nil {
			return errors.Wrapf(err, "open descriptor root %q", root.Prefix)
		}
		if err := run.Close(); err != nil {
			return errors.Wrapf(err, "close descriptor root %q", root.Prefix)
		}
		if err := backend.SyncPrefix(ctx, b, root.Prefix); err != nil {
			return errors.Wrapf(err, "sync descriptor root %q", root.Prefix)
		}
	}
	return nil
}

func (s *Syncer) repairIndexes(
	ctx context.Context, enginePrefix string, peers []string,
) ([]peerView, *bucketindex.Index, error) {
	views, firstErr := s.peerIndexes(ctx, enginePrefix, peers)
	if errors.Is(firstErr, errSeparateSeries) {
		return nil, nil, firstErr
	}
	// Failed local lineage cannot support definitive absence, but readable peers can still repair.
	local, err := s.localRepairIndex(ctx, enginePrefix+"/"+bucketindex.Object)
	if errors.Is(err, errSeparateSeries) {
		return nil, nil, err
	}
	if err != nil {
		local = &bucketindex.Index{}
		if firstErr == nil {
			firstErr = errors.Wrap(err, "load local index")
		}
	}
	if err := validateClusterSeriesCatalog(local); err != nil {
		return nil, nil, err
	}
	return views, local, firstErr
}

func (s *Syncer) localRepairIndex(ctx context.Context, key string) (*bucketindex.Index, error) {
	raw, err := backend.ReadView(ctx, s.local, key)
	if errors.Is(err, backend.ErrNotExist) {
		return &bucketindex.Index{}, nil
	}
	if err != nil {
		return nil, err
	}
	ix, err := bucketindex.Decode(raw)
	if err != nil {
		if seriesErr := rejectSeriesCatalogBytes(raw); seriesErr != nil {
			return nil, seriesErr
		}
		return nil, err
	}
	return ix, validateClusterSeriesCatalog(ix)
}

func validateRootScope(enginePrefix string, root bucketindex.SeriesRoot) error {
	child, ok := strings.CutPrefix(root.Prefix, enginePrefix+"/")
	if !ok || !ValidKey(root.Prefix) || !strings.HasPrefix(child, "s-") || strings.ContainsRune(child, '/') {
		return errors.Wrapf(bucketindex.ErrCorrupt, "descriptor %q is outside the engine", root.Prefix)
	}
	return nil
}

// FetchSeriesRoot restores an exact catalog-bound descriptor run from the shard's peers.
func (s *Syncer) FetchSeriesRoot(ctx context.Context, enginePrefix string, peers []string, root bucketindex.SeriesRoot) error {
	if err := validateRootScope(enginePrefix, root); err != nil {
		return err
	}
	s.mu.Lock()
	state := s.stateFor(enginePrefix)
	s.mu.Unlock()
	state.pass.Lock()
	defer state.pass.Unlock()

	var last error
	for _, peer := range peers {
		stats := Stats{}
		err := s.copySeriesRoot(ctx, peer, root, &stats)
		s.account(stats, err)
		if err == nil {
			return nil
		}
		last = err
	}
	if last != nil {
		return errors.Wrapf(last, "repair descriptor %q", root.Prefix)
	}
	return errors.Wrapf(ErrNotExist, "no peers for descriptor %q", root.Prefix)
}

func (s *Syncer) copySeriesRoot(ctx context.Context, peer string, root bucketindex.SeriesRoot, stats *Stats) error {
	key := root.Prefix + "/manifest"
	manifest, err := s.client.Fetch(ctx, peer, key)
	if err != nil {
		return err
	}
	if sha256.Sum256(manifest) != root.ManifestDigest {
		return errors.Wrap(bucketindex.ErrCorrupt, "peer descriptor manifest digest")
	}
	for _, name := range []string{"c/0", "series-index"} {
		key := root.Prefix + "/" + name
		n, err := s.fetchWriteObject(ctx, peer, root.Prefix, key)
		if err != nil {
			return err
		}
		stats.Copied++
		stats.CopiedBytes += n
	}
	if err := s.writeObject(ctx, root.Prefix, key, manifest); err != nil {
		return err
	}
	stats.Copied++
	stats.CopiedBytes += int64(len(manifest))
	run, err := seriestable.Open(ctx, s.local, root.Prefix, root.ManifestDigest)
	if err != nil {
		return err
	}
	if err := run.Close(); err != nil {
		return err
	}
	return backend.SyncPrefix(ctx, s.local, root.Prefix)
}

func (s *Syncer) ensureRepairRoot(ctx context.Context, enginePrefix string, peers []string, root bucketindex.SeriesRoot) error {
	if err := validateRootScope(enginePrefix, root); err != nil {
		return err
	}
	run, err := seriestable.Open(ctx, s.local, root.Prefix, root.ManifestDigest)
	if err != nil {
		return s.FetchSeriesRoot(ctx, enginePrefix, peers, root)
	}
	if err := run.Close(); err != nil {
		return err
	}
	return backend.SyncPrefix(ctx, s.local, root.Prefix)
}
