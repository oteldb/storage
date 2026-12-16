package series

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/signal"
)

func TestViewEqualCanonical(t *testing.T) {
	t.Parallel()
	name := bytes.Repeat([]byte("x"), 140)
	s := signal.Series{
		Resource: signal.Resource{SchemaURL: []byte("resource-schema")},
		Scope:    signal.Scope{Name: []byte("scope"), Version: []byte("1")},
		Attributes: signal.NewAttributes(
			signal.KeyValue{Key: []byte("enabled"), Value: signal.BoolValue(true)},
			signal.KeyValue{Key: []byte("instance"), Value: signal.StringValue(bytes.Repeat([]byte("a"), 1024))},
			signal.KeyValue{Key: name, Value: signal.SliceValue(signal.IntValue(5), signal.BoolValue(true))},
		),
	}
	canonical := s.AppendHashInput(nil)
	pool := NewAttributeTemplates(8<<20, []byte("instance"))
	warmTemplate(pool, s)

	flat := New()
	flat.Add(s)
	templated := NewWithAttributeTemplates(nil, pool)
	templated.Add(s)
	require.NotZero(t, templated.View().rowAt(0).keys&templateFlag)
	encoded := New()
	encoded.AddEncoded(s.Hash(), canonical)
	empty := New()
	empty.Add(signal.Series{})

	for _, tt := range []struct {
		name string
		view View
	}{{"flat", flat.View()}, {"templated", templated.View()}, {"encoded", encoded.View()}, {"empty", empty.View()}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			raw := tt.view.AppendCanonical(nil, 0)
			require.True(t, tt.view.EqualCanonical(0, raw))
			require.False(t, tt.view.EqualCanonical(0, append(bytes.Clone(raw), 0)))
			for i := range raw {
				require.False(t, tt.view.EqualCanonical(0, raw[:i]))
			}
			changed := bytes.Clone(raw)
			for i := range changed {
				changed[i] ^= 0x80
				require.False(t, tt.view.EqualCanonical(0, changed))
				changed[i] ^= 0x80
			}
		})
	}
}
