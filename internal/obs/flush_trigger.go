package obs

import "context"

type flushTriggerKey struct{}

// WithFlushTrigger marks a maintenance request that forces a head rotation.
func WithFlushTrigger(ctx context.Context, trigger string) context.Context {
	return context.WithValue(ctx, flushTriggerKey{}, trigger)
}

// FlushTrigger returns the maintenance trigger, or an empty string for other callers.
func FlushTrigger(ctx context.Context) string {
	trigger, _ := ctx.Value(flushTriggerKey{}).(string)
	return trigger
}
