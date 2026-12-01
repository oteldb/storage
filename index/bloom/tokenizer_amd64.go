//go:build amd64 && !purego

package bloom

import (
	"math/bits"

	"golang.org/x/sys/cpu"
)

// classifyTokensAVX2 writes one pair of masks per complete 32-byte block in src.
// The caller guarantees the destination can hold all the blocks.
//
//go:noescape
func classifyTokensAVX2(src []byte, dst *tokenBlock)

func (sc *Scanner) forEachAVX2(s []byte, visit func([]byte)) bool {
	if !cpu.X86.HasAVX2 {
		return false
	}

	var blocks [16]tokenBlock
	start, firstUpper := -1, -1
	for base := 0; base < len(s); {
		n := min((len(s)-base)/tokenBlockBytes, len(blocks))
		if n > 0 {
			classifyTokensAVX2(s[base:base+n*tokenBlockBytes], &blocks[0])
		} else {
			// Pad the final mask with separators. The byte load still ends at len(s).
			blocks[0] = tailTokenBlock(s[base:])
			n = 1
		}

		for _, block := range blocks[:n] {
			mask := block.alnum
			if start >= 0 {
				end := bits.TrailingZeros32(^mask)
				if upper := block.upper & lowTokenBits(end); firstUpper < 0 && upper != 0 {
					firstUpper = base + bits.TrailingZeros32(upper)
				}
				if end == tokenBlockBytes {
					base += tokenBlockBytes
					continue
				}
				sc.visitToken(s, start, base+end, firstUpper, visit)
				start, firstUpper = -1, -1
				mask &^= lowTokenBits(end)
			}

			for mask != 0 {
				lo := bits.TrailingZeros32(mask)
				hi := lo + bits.TrailingZeros32(^(mask >> lo))
				upper := block.upper & lowTokenBits(hi) & (^uint32(0) << lo)
				firstUpper = firstTokenUpper(base, upper)
				// The token may continue into the next block.
				if hi == tokenBlockBytes {
					start = base + lo
					break
				}
				sc.visitToken(s, base+lo, base+hi, firstUpper, visit)
				firstUpper = -1
				mask &^= lowTokenBits(hi)
			}

			base += tokenBlockBytes
		}
	}
	if start >= 0 {
		sc.visitToken(s, start, len(s), firstUpper, visit)
	}
	return true
}

func firstTokenUpper(base int, mask uint32) int {
	if mask == 0 {
		return -1
	}
	return base + bits.TrailingZeros32(mask)
}

func lowTokenBits(n int) uint32 { return (uint32(1) << n) - 1 }

func (sc *Scanner) visitToken(s []byte, start, end, firstUpper int, visit func([]byte)) {
	token := s[start:end]
	if firstUpper >= 0 {
		token = sc.foldFrom(token, firstUpper-start)
	}
	visit(token)
}

func tailTokenBlock(s []byte) (block tokenBlock) {
	for i, c := range s {
		if lower := alnumLower[c]; lower != 0 {
			block.alnum |= uint32(1) << i
			if lower != c {
				block.upper |= uint32(1) << i
			}
		}
	}
	return block
}
