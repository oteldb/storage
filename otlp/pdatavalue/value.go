// Package pdatavalue converts individual storage values to OpenTelemetry pdata values.
package pdatavalue

import (
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/oteldb/storage/signal"
)

// String renders a value as an OTLP attribute exposed through pcommon.Value.AsString.
func String(v signal.Value) string {
	if v.Kind() == signal.KindStr {
		return string(v.Str())
	}
	pv := pcommon.NewValueEmpty()
	Put(pv, v)
	return pv.AsString()
}

// Put replaces dst with the corresponding OTLP value.
func Put(dst pcommon.Value, v signal.Value) {
	switch v.Kind() {
	case signal.KindStr:
		dst.SetStr(string(v.Str()))
	case signal.KindBool:
		dst.SetBool(v.Bool())
	case signal.KindInt:
		dst.SetInt(v.Int())
	case signal.KindDouble:
		dst.SetDouble(v.Double())
	case signal.KindBytes:
		dst.SetEmptyBytes().FromRaw(v.Bytes())
	case signal.KindSlice:
		s := dst.SetEmptySlice()
		for _, e := range v.Slice() {
			Put(s.AppendEmpty(), e)
		}
	case signal.KindMap:
		m := dst.SetEmptyMap()
		for _, kv := range v.Map() {
			Put(m.PutEmpty(string(kv.Key)), kv.Value)
		}
	default:
		pcommon.NewValueEmpty().CopyTo(dst)
	}
}
