package obs

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type tenantKey struct{}

// WithTenant attaches an engine's public tenant ID to its observations.
func WithTenant(ctx context.Context, tenant string) context.Context {
	if tenant == "" {
		return ctx
	}
	return context.WithValue(ctx, tenantKey{}, tenant)
}

func tenantSignalAttr(ctx context.Context, sig string) metric.MeasurementOption {
	if tenant, _ := ctx.Value(tenantKey{}).(string); tenant != "" {
		return metric.WithAttributes(attribute.String("signal", sig), attribute.String("tenant", tenant))
	}
	return sigAttr(sig)
}
