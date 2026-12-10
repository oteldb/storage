package router

import (
	"context"

	"go.opentelemetry.io/otel/attribute"

	"github.com/oteldb/storage/cluster"
	"github.com/oteldb/storage/query/fetch"
	"github.com/oteldb/storage/signal"
)

// Series lists one shard's stream identities matching matchers within the window, hedged across the
// shard's owners. It pushes down the serializable (equality) matchers and re-applies the full set to
// the owner's superset, so the result is exactly what matchers select.
//
// The signal selects the peer's engine: logs, traces, profiles and metric series share one
// enumeration RPC, dispatched by the request's signal byte.
func (r *Router) Series(
	ctx context.Context, sig signal.Signal, shardKey signal.TenantID,
	matchers []fetch.Matcher, start, end int64,
) ([]signal.Series, error) {
	eq := fetch.EqualitySpecs(matchers)
	opts := append([]cluster.Option{cluster.WithStringMatchers(fetch.StringSpecs(matchers))}, r.clusterOpts...)

	return hedgeOwners(ctx, r, "cluster.series.hedge", shardKey,
		func(ctx context.Context, addr string) ([]signal.Series, error) {
			series, err := cluster.FetchSeries(ctx, r.httpc, addr, sig, string(shardKey), start, end, eq, opts...)
			if err != nil {
				return nil, err
			}

			return fetch.FilterSeries(series, matchers), nil
		}, attribute.String("storage.signal", sig.String()))
}

// Labels returns one shard's sorted label names or values from a complete owner.
func (r *Router) Labels(ctx context.Context, req cluster.LabelsRequest, shardKey signal.TenantID) ([]string, error) {
	req.Tenant = string(shardKey)
	return hedgeOwners(ctx, r, "cluster.labels.hedge", shardKey,
		func(ctx context.Context, addr string) ([]string, error) {
			return cluster.FetchLabels(ctx, r.httpc, addr, req, r.clusterOpts...)
		}, attribute.String("storage.signal", req.Signal.String()))
}

// Keys lists one shard's distinct record-attribute keys within the window, with the scope(s) each
// was observed in, hedged across the shard's owners. Keys are window-scoped, not matcher-scoped, so
// nothing is pushed down beyond the window.
func (r *Router) Keys(
	ctx context.Context, sig signal.Signal, shardKey signal.TenantID, start, end int64,
) ([]cluster.KeyInfo, error) {
	return hedgeOwners(ctx, r, "cluster.keys.hedge", shardKey,
		func(ctx context.Context, addr string) ([]cluster.KeyInfo, error) {
			return cluster.FetchKeys(ctx, r.httpc, addr, sig, string(shardKey), start, end, r.clusterOpts...)
		}, attribute.String("storage.signal", sig.String()))
}

// Side returns one shard's side-store tables (the profile symbol store, for stack resolution) within
// the window, hedged across the shard's owners. Symbols ride the write path, so every owner's copy
// is complete.
func (r *Router) Side(
	ctx context.Context, sig signal.Signal, shardKey signal.TenantID, start, end int64,
) (map[string][]byte, error) {
	return hedgeOwners(ctx, r, "cluster.side.hedge", shardKey,
		func(ctx context.Context, addr string) (map[string][]byte, error) {
			return cluster.FetchSide(ctx, r.httpc, addr, sig, string(shardKey), start, end, r.clusterOpts...)
		}, attribute.String("storage.signal", sig.String()))
}

// Values enumerates one shard's distinct values of a byte column — or of one per-record attribute
// key — within the window, hedged across the shard's owners. r.Tenant is ignored: shardKey names
// the shard to ask.
func (r *Router) Values(
	ctx context.Context, req cluster.ValuesRequest, shardKey signal.TenantID,
) ([][]byte, error) {
	req.Tenant = string(shardKey)

	return hedgeOwners(ctx, r, "cluster.values.hedge", shardKey,
		func(ctx context.Context, addr string) ([][]byte, error) {
			return cluster.FetchValues(ctx, r.httpc, addr, req, r.clusterOpts...)
		}, attribute.String("storage.signal", req.Signal.String()))
}

// HasLogSeverity checks for a severity in an unfiltered window on one log shard.
func (r *Router) HasLogSeverity(ctx context.Context, shardKey signal.TenantID, start, end int64) (bool, error) {
	return hedgeOwners(ctx, r, "cluster.log_severity.hedge", shardKey,
		func(ctx context.Context, addr string) (bool, error) {
			return cluster.FetchLogSeverity(ctx, r.httpc, addr, string(shardKey), start, end, r.clusterOpts...)
		}, attribute.String("storage.signal", signal.Log.String()))
}
