package engine

import (
	"context"

	"github.com/oteldb/storage/internal/buildbudget"
	"github.com/oteldb/storage/internal/partid"
	"github.com/oteldb/storage/internal/seriesindex"
	"github.com/oteldb/storage/internal/seriestable"
	"github.com/oteldb/storage/signal"
)

func (e *Engine) writeAssignedSeriesDelta(ctx context.Context, entries identitySnapshot, known []bool,
	snapshot *seriesSnapshot, base int64, reserve func(int64) error,
) error {
	var size, largest int64
	var missing int
	for i, ref := range entries.refs {
		if known[i] {
			continue
		}
		missing++
		n := entries.view.EncodingBytes(int(ref))
		largest = max(largest, n)
		size = buildbudget.Add(size, descriptorRowCost(n))
	}
	if missing == 0 {
		return nil
	}
	if reserve != nil {
		required := buildbudget.Add(base, buildbudget.Add(size, descriptorOutputScratch(largest)))
		if err := reserve(required); err != nil {
			return err
		}
	}
	identities := make([]seriesindex.MetricIdentity, 0, missing)
	for i, ref := range entries.refs {
		if known[i] {
			continue
		}
		identities = append(identities, seriesindex.MetricIdentity{
			ID:         signal.MetricSeriesID(entries.view.ID(int(ref)).Lo),
			Descriptor: entries.view.AppendCanonical(nil, int(ref)),
		})
	}
	prefix := e.cfg.Prefix + "/s-" + partid.New().String()
	err := e.installSeriesDelta(entries, snapshot, known, prefix, func() (*seriestable.Run, error) {
		return seriestable.WriteAssigned(ctx, e.cfg.Backend, prefix, identities, e.seriesIDs)
	})
	if err != nil {
		e.deletePrivateSeriesRun(ctx, prefix)
	}
	return err
}
