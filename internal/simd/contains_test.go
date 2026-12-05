package simd

import (
	"bytes"
	"strings"
	"testing"
)

func FuzzContains(f *testing.F) {
	const term = `"tdakkota"`
	for _, offset := range []int{0, 31, 32, 127, 255, 256} {
		body := strings.Repeat("x", offset) + term + strings.Repeat("x", 256-offset)
		f.Add([]byte(body), []byte(term))
	}
	f.Add(bytes.Repeat([]byte(`"tdxkkota"`), 80), []byte(term))
	f.Add(append(bytes.Repeat([]byte(`"tdxkkota"`), 80), term...), []byte(term))
	f.Add(bytes.Repeat([]byte(`"field":"value",`), 80), []byte(term))
	f.Add([]byte{0, 0xff, 1}, []byte{0xff})
	f.Add([]byte{}, []byte{})
	f.Fuzz(func(t *testing.T, body, needle []byte) {
		if got, want := Contains(body, needle), bytes.Contains(body, needle); got != want {
			t.Fatalf("Contains(%q, %q) = %t, want %t", body, needle, got, want)
		}
	})
}

func BenchmarkContains(b *testing.B) {
	const fields = `"type":"PullRequestEvent","title":"fix test","body":"update tests","login":"contributor",`
	for _, test := range []struct {
		name, body, needle string
	}{
		{"QuotedMiss", strings.Repeat(fields, 16), `"tdakkota"`},
		{"PlainMiss", strings.Repeat(fields, 16), "tdakkota"},
		{"RareByteMiss", strings.Repeat(fields, 16), "zzzzzzzz"},
		{"TailHit", strings.Repeat(fields, 16) + `"tdakkota"`, `"tdakkota"`},
		{"EarlyHit", `"tdakkota"` + strings.Repeat(fields, 16), `"tdakkota"`},
		{"DenseFalseCandidates", strings.Repeat(`"tdxkkota"`, 128), `"tdakkota"`},
		{"ShortMiss", fields, `"tdakkota"`},
	} {
		b.Run(test.name, func(b *testing.B) {
			for _, impl := range []struct {
				name string
				fn   func([]byte, []byte) bool
			}{{"Standard", bytes.Contains}, {"SIMD", Contains}} {
				b.Run(impl.name, func(b *testing.B) {
					body, needle := []byte(test.body), []byte(test.needle)
					b.SetBytes(int64(len(body)))
					b.ReportAllocs()
					for b.Loop() {
						impl.fn(body, needle)
					}
				})
			}
		})
	}
}
