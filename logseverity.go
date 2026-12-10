package storage

import (
	"context"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
	"github.com/oteldb/storage/signal/log"
)

// HasLogSeverity reports whether the tenant has a log record with a severity in [start, end].
func (s *Storage) HasLogSeverity(ctx context.Context, tenant signal.TenantID, start, end int64) (bool, error) {
	if s.closed.Load() {
		return false, ErrClosed
	}
	tid := s.normalizeTenant(tenant)
	if s.cluster == nil {
		return s.localLogSeverity(ctx, string(tid), start, end)
	}
	n := s.cluster.shardCount()
	for idx := range n {
		shard := shardKeyOf(tid, idx, n)
		present, err := s.shardLogSeverity(ctx, shard, start, end)
		if present || err != nil {
			return present, err
		}
	}
	return false, nil
}

func (s *Storage) shardLogSeverity(ctx context.Context, shard signal.TenantID, start, end int64) (bool, error) {
	local, remotes := s.shardPlacement(ctx, rpcOpValues, signal.Log, shard)
	var selfDisclaim error
	if local {
		present, err := s.localLogSeverity(ctx, string(shard), start, end)
		if !disclaimedLocally(err) {
			return present, err
		}
		selfDisclaim = err
	}
	return hedgeOwners(ctx, s, rpcOpValues, remotes, selfDisclaim, func(ctx context.Context, addr string) (bool, error) {
		return cluster.FetchLogSeverity(ctx, s.cluster.httpc, addr, string(shard), start, end, s.clusterOpts...)
	})
}

func (s *Storage) localLogSeverity(ctx context.Context, tenant string, start, end int64) (bool, error) {
	tid := s.normalizeTenant(signal.TenantID(tenant))
	r := s.clampRead(ctx, signal.Log, tid, fetch.Request{Start: start, End: end})
	if r.Start > r.End {
		return false, nil
	}
	eng, ok := s.lookupLogEngine(tid)
	if s.cluster != nil {
		if err := s.canAnswer(ctx, rpcOpValues, signal.Log, tid, ok, r.Start, r.End); err != nil {
			return false, err
		}
	}
	if !ok {
		return false, nil
	}
	return eng.HasLogSeverity(withReadBudget(ctx, s.maxQueryBytes), r.Start, r.End, log.ColSeverity, log.ColSeverityText)
}
