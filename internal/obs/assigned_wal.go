package obs

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// AssignedWALWrite breaks down one successfully appended assigned-metric WAL batch.
type AssignedWALWrite struct {
	Identity, Binding, RegistrationFraming int64
	SeriesRef, Timestamp, Value, Weight    int64
	SampleFraming                          int64
	Registrations, Samples, SeriesRuns     int64
}

var assignedWALComponents = [...]metric.AddOption{
	metric.WithAttributes(attribute.String("component", "series_identity")),
	metric.WithAttributes(attribute.String("component", "binding")),
	metric.WithAttributes(attribute.String("component", "registration_framing")),
	metric.WithAttributes(attribute.String("component", "series_ref")),
	metric.WithAttributes(attribute.String("component", "timestamp")),
	metric.WithAttributes(attribute.String("component", "value")),
	metric.WithAttributes(attribute.String("component", "weight")),
	metric.WithAttributes(attribute.String("component", "sample_framing")),
}

// AssignedAppend records the local frames for the context-free append API.
//
//nolint:contextcheck,nolintlint // The append API has no caller context.
func (w *WAL) AssignedAppend(batch AssignedWALWrite) {
	w.AssignedWrite(context.Background(), batch)
}

// AssignedWrite records the local frames after a successful write.
func (w *WAL) AssignedWrite(ctx context.Context, batch AssignedWALWrite) {
	if batch.SeriesRuns == 0 {
		return
	}
	components := [...]int64{
		batch.Identity, batch.Binding, batch.RegistrationFraming,
		batch.SeriesRef, batch.Timestamp, batch.Value, batch.Weight, batch.SampleFraming,
	}
	for i, n := range components {
		if n > 0 {
			w.assignedBytes.Add(ctx, n, assignedWALComponents[i])
		}
	}
	w.assignedRegistrations.Add(ctx, batch.Registrations)
	w.assignedSamples.Add(ctx, batch.Samples)
	w.assignedSeriesRuns.Add(ctx, batch.SeriesRuns)
}
