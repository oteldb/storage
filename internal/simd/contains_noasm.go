//go:build !amd64

package simd

import "bytes"

// Contains reports whether needle occurs in body.
func Contains(body, needle []byte) bool {
	return bytes.Contains(body, needle)
}
