//go:build amd64

package simd

import (
	"bytes"

	"golang.org/x/sys/cpu"
)

// indexProbesAVX2 searches complete vectors. The caller guarantees starts >= 32,
// 0 < middle < last, and starts + last <= len(body).
//
//go:noescape
func indexProbesAVX2(body []byte, starts, middle, last int, a, b, c byte) int

// Contains reports whether needle occurs in body. AVX2 compares three byte positions
// at 32 candidate starts at a time before a full comparison of each candidate.
func Contains(body, needle []byte) bool {
	starts := len(body) - len(needle) + 1
	if starts < 128 || len(needle) < 3 || len(needle) > 32 || !cpu.X86.HasAVX2 {
		return bytes.Contains(body, needle)
	}

	middle, last := len(needle)/2, len(needle)-1
	a, b, c := needle[0], needle[middle], needle[last]
	// Fall back after a few false candidates, so common probe bytes cannot make
	// the search spend most of its time on kernel calls and full comparisons.
	for range 4 {
		if starts < 32 {
			break
		}
		i := indexProbesAVX2(body, starts, middle, last, a, b, c)
		if i < 0 {
			return bytes.Contains(body[starts&^31:], needle)
		}
		if bytes.Equal(body[i:i+len(needle)], needle) {
			return true
		}
		body = body[i+1:]
		starts -= i + 1
	}
	return bytes.Contains(body, needle)
}
