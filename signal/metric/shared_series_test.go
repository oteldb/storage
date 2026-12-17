package metric

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestBatchSharedSeries(t *testing.T) {
	t.Parallel()
	attr := func(v string) signal.Attributes {
		return signal.NewAttributes(signal.KeyValue{
			Key: []byte("instance"), Value: signal.StringValue([]byte(v)),
		})
	}
	shared := attr("a")
	for _, tt := range []struct {
		name  string
		attrs []signal.Attributes
		want  bool
	}{
		{name: "singleton", attrs: []signal.Attributes{shared}},
		{name: "empty", attrs: []signal.Attributes{nil, nil}, want: true},
		{name: "shared", attrs: []signal.Attributes{shared, shared, shared}, want: true},
		{name: "different payload", attrs: []signal.Attributes{shared, shared, attr("b")}},
		{name: "separate backing", attrs: []signal.Attributes{shared, attr("a")}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var input Metrics
			m := input.AddResource().AddScope().AddMetric()
			m.Kind = KindGauge
			for i, attrs := range tt.attrs {
				p := m.AddPoint()
				p.Attributes = attrs
				p.Ts = int64(i + 1)
			}
			emitted := ProjectSamples(input, func(b *Batch) {
				require.Equal(t, tt.want, b.SharedSeries())
			})
			require.Equal(t, len(tt.attrs), emitted)
		})
	}
}
