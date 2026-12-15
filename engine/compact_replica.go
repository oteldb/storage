package engine

import (
	"bytes"
	"context"
	"slices"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend/bucketindex"
	"github.com/oteldb/storage/internal/replbatch"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/wal"
)

// CompactReplicaWrite builds an optional compact transport payload from accepted metric frames.
// The self-contained payload remains available for peers missing the committed dictionary.
func (e *Engine) CompactReplicaWrite(data []byte) []byte {
	if !e.cfg.MetricSeriesReferences || len(data) == 0 || len(data) > maxPreparedFrameBytes {
		return nil
	}
	e.mu.RLock()
	root, binding := e.compactReplicaDictionaryLocked()
	e.mu.RUnlock()
	if root == nil {
		return nil
	}
	defer root.release()

	var packet []byte
	_ = root.run.WithCachedIDs(func(ids []signal.SeriesID) error {
		if len(ids) != 0 {
			packet = encodeCompactReplica(data, binding, ids)
		}
		return nil
	})
	return packet
}

func (e *Engine) compactReplicaDictionaryLocked() (*seriesRootHandle, replbatch.MetricReferences) {
	if e.seriesTable != nil {
		for _, root := range slices.Backward(e.seriesTable.roots) {
			i, ok := slices.BinarySearchFunc(e.metricSeriesRanges, root.binding.Prefix, compareMetricSeriesRange)
			if ok {
				r := e.metricSeriesRanges[i]
				root.acquire()
				return root, replbatch.MetricReferences{
					Root: r.Root, Digest: root.binding.ManifestDigest, First: uint64(r.First), Count: r.Count,
				}
			}
		}
	}
	return nil, replbatch.MetricReferences{}
}

type compactReplicaRow struct {
	ts    int64
	value float64
	ref   uint64
}

func encodeCompactReplica(data []byte, binding replbatch.MetricReferences, ids []signal.SeriesID) []byte {
	var rows []compactReplicaRow
	ok := wal.VisitSingletonSamples(data, func(id signal.SeriesID, ts int64, value float64) bool {
		if len(rows) == maxPreparedBatchSamples {
			return false
		}
		pos, found := slices.BinarySearchFunc(ids, id, signal.SeriesID.Compare)
		if !found {
			return false
		}
		rows = append(rows, compactReplicaRow{ts: ts, value: value, ref: binding.First + uint64(pos)})
		return true
	})
	if !ok || len(rows) < 2 {
		return nil
	}
	var frames bytes.Buffer
	writer := wal.NewWriter(&frames)
	var refs [wal.MaxPackedReferences]uint64
	for len(rows) > 0 {
		n := min(len(rows), len(refs))
		if len(rows)-n == 1 {
			n--
		}
		for i := range n {
			refs[i] = rows[i].ref
		}
		written, err := writer.WriteCompactReferences(refs[:n], func(i int) (int64, float64) {
			return rows[i].ts, rows[i].value
		})
		if err != nil || !written {
			return nil
		}
		rows = rows[n:]
	}
	binding.Frames = frames.Bytes()
	packet := binding.AppendBinary(nil)
	if len(packet) >= len(data) {
		return nil
	}
	return packet
}

// ApplyCompactReplicaWrite resolves durable descriptors before applying a compact replica batch.
func (e *Engine) ApplyCompactReplicaWrite(ctx context.Context, data []byte) error {
	if !e.cfg.DiskSeries || len(data) > maxPreparedFrameBytes {
		return replbatch.ErrReferencesUnavailable
	}
	binding, err := replbatch.DecodeMetricReferences(data)
	if err != nil {
		return err
	}
	p := takeReplicaPreparation()
	if p == nil {
		return replbatch.ErrReferencesUnavailable
	}
	defer releaseReplicaPreparation(p)

	root := e.acquireCompactReplicaRoot(binding)
	if root == nil {
		return replbatch.ErrReferencesUnavailable
	}
	defer root.release()
	if err := p.prepareCompact(ctx, root.run, binding); err != nil {
		return err
	}
	if err := e.flushResidentHead(); err != nil {
		return err
	}

	e.mu.LockWriter()
	defer e.mu.UnlockWriter()
	if err := e.flushResidentHeadLocked(); err != nil {
		return err
	}
	defer e.clearDiskPendingLocked()
	return e.applyPreparedReplicaLocked(p)
}

func (e *Engine) acquireCompactReplicaRoot(binding replbatch.MetricReferences) *seriesRootHandle {
	e.mu.RLock()
	defer e.mu.RUnlock()
	i, ok := slices.BinarySearchFunc(e.metricSeriesRanges, binding.Root, compareMetricSeriesRange)
	if !ok || uint64(e.metricSeriesRanges[i].First) != binding.First || e.metricSeriesRanges[i].Count != binding.Count ||
		e.seriesTable == nil {
		return nil
	}
	for _, root := range e.seriesTable.roots {
		if root.binding.Prefix == binding.Root && root.binding.ManifestDigest == binding.Digest {
			root.acquire()
			return root
		}
	}
	return nil
}

//nolint:contextcheck // The dictionary readers retain this request's context.
func (p *replicaPreparation) prepareCompact(ctx context.Context, run *seriestable.Run, binding replbatch.MetricReferences) (err error) {
	reader, err := run.OpenReferences(ctx, seriestable.ReferenceRange{
		Digest: binding.Digest, First: bucketindex.MetricSeriesRef(binding.First), Count: binding.Count,
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	descriptors, err := run.NewReader(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, descriptors.Close()) }()

	return wal.ReplayCompactReferences(binding.Frames, func(refs []uint64, ts []int64, values []float64) error {
		if len(p.runs)+len(refs) > maxPreparedBatchSamples {
			return replbatch.ErrReferencesUnavailable
		}
		for i, ref := range refs {
			id, err := reader.ID(bucketindex.MetricSeriesRef(ref))
			if err != nil {
				return err
			}
			if err := p.addCompactRun(descriptors, id, ts[i:i+1], values[i:i+1]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (p *replicaPreparation) addCompactRun(reader *seriestable.Reader, id signal.SeriesID, ts []int64, values []float64) error {
	pos := p.byID[id]
	if pos == 0 {
		raw, found, err := reader.LookupRaw(id)
		if err != nil {
			return err
		}
		if !found {
			return errors.Wrap(wal.ErrCorrupt, "compact replica reference has no descriptor")
		}
		descriptor, n, err := signal.DecodeSeries(bytes.Clone(raw))
		if err != nil || n != len(raw) || signal.HashBytes(raw) != id {
			return errors.Wrap(wal.ErrCorrupt, "invalid compact replica descriptor")
		}
		p.descriptors = append(p.descriptors, descriptor)
		p.ids = append(p.ids, id)
		pos = len(p.descriptors)
		p.byID[id] = pos
	}
	p.runs = append(p.runs, replicaRun{id: id, descriptor: pos, ts: ts, values: values})
	return nil
}
