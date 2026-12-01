// Command gentokenmask generates the ASCII token classifier used by the Bloom scanner.
package main

import (
	//nolint:revive // avo's build DSL is designed to be dot-imported.
	. "github.com/mmcloughlin/avo/build"
	//nolint:revive // avo's operand DSL is designed to be dot-imported.
	. "github.com/mmcloughlin/avo/operand"
	"github.com/mmcloughlin/avo/reg"
)

func main() {
	Package("github.com/oteldb/storage/index/bloom")
	ConstraintExpr("amd64,!purego")

	TEXT("classifyTokensAVX2", NOSPLIT, "func(src []byte, dst *tokenBlock)")
	Doc("classifyTokensAVX2 writes an alphanumeric mask and an uppercase mask for each complete 32-byte input block.")

	in := Load(Param("src").Base(), GP64())
	blocks := Load(Param("src").Len(), GP64())
	out := Load(Param("dst"), GP64())
	// Round down to complete vectors so every load stays inside src. Go handles the tail.
	SHRQ(U8(5), blocks)
	TESTQ(blocks, blocks)
	JE(LabelRef("done"))

	digitLow := broadcastByte("digitLow", '0'-1)
	digitHigh := broadcastByte("digitHigh", '9'+1)
	letterLow := broadcastByte("letterLow", 'a'-1)
	letterHigh := broadcastByte("letterHigh", 'z'+1)
	lowerBit := broadcastByte("lowerBit", 'a'-'A')
	upperHigh := broadcastByte("upperHigh", 'Z'+1)

	Label("block")
	value, lowercase := YMM(), YMM()
	digit, letter, bound := YMM(), YMM(), YMM()
	VMOVDQU(Mem{Base: in}, value)
	// Setting ASCII bit 5 maps both letter cases into 'a' through 'z'. Keep the original bytes
	// for the digit and uppercase checks.
	VPOR(lowerBit, value, lowercase)

	// The comparisons use exclusive bounds and produce 0xff for a matching lane.
	// Bytes above 0x7f are negative in a signed comparison and fail both lower bounds.
	VPCMPGTB(digitLow, value, digit)
	VPCMPGTB(value, digitHigh, bound)
	VPAND(bound, digit, digit)
	VPCMPGTB(letterLow, lowercase, letter)
	VPCMPGTB(lowercase, letterHigh, bound)
	VPAND(bound, letter, letter)

	alnum, upper := GP32(), GP32()
	// Movemask takes the high bit of each lane, so bit i identifies input byte i in this block.
	VPOR(letter, digit, digit)
	VPMOVMSKB(digit, alnum)
	// Among the bytes already classified as letters, only uppercase sorts below '['.
	VPCMPGTB(value, upperHigh, bound)
	VPAND(letter, bound, bound)
	VPMOVMSKB(bound, upper)
	// Match tokenBlock's layout so Go can read both masks and fold only tokens with uppercase.
	MOVL(alnum, Mem{Base: out})
	MOVL(upper, Mem{Base: out}.Offset(4))

	ADDQ(U8(32), in)
	ADDQ(U8(8), out)
	DECQ(blocks)
	JNE(LabelRef("block"))

	Label("done")
	// Clear the upper YMM halves before returning to Go to avoid AVX-to-SSE transition penalties.
	VZEROUPPER()
	RET()

	Generate()
}

func broadcastByte(name string, value byte) reg.VecVirtual {
	address := GLOBL(name, RODATA|NOPTR)
	DATA(0, U8(value))
	result := YMM()
	VPBROADCASTB(address, result)
	return result
}
