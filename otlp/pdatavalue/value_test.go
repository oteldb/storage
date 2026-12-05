package pdatavalue_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/storage/otlp/pdatavalue"
	"github.com/oteldb/storage/signal"
)

func TestValueString(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		value signal.Value
		want  string
	}{
		{name: "string", value: signal.StringValue([]byte("ready")), want: "ready"},
		{name: "bytes", value: signal.BytesValue([]byte("ok")), want: "b2s="},
		{name: "boolean", value: signal.BoolValue(true), want: "true"},
		{name: "integer", value: signal.IntValue(42), want: "42"},
		{name: "empty", value: signal.EmptyValue()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, pdatavalue.String(tc.value))
			dst := pcommon.NewValueStr("old")
			pdatavalue.Put(dst, tc.value)
			require.Equal(t, tc.want, dst.AsString())
		})
	}
}
