//go:build !amd64 || purego

package bloom

func (sc *Scanner) forEachAVX2([]byte, func([]byte)) bool { return false }
