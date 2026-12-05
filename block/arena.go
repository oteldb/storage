package block

// arenaChunkBytes is the size of a [byteArena] chunk; a longer value gets a chunk of its own.
const arenaChunkBytes = 64 << 10

// byteArena copies values into chunks that never reallocate, so a copy stays valid — and keeps
// only its own chunk alive — while the arena grows. A single growing buffer would strand every
// earlier copy's backing array, holding the arena twice over.
type byteArena struct {
	chunks     [][]byte
	cur        int
	largeBytes int64
}

func (a *byteArena) copy(v []byte) []byte {
	n := len(v)
	if n == 0 {
		return nil
	}
	if n > arenaChunkBytes {
		// The caller owns this copy. Keep its charge until reset without
		// advancing past any ordinary chunks that still have room.
		c := make([]byte, n)
		copy(c, v)
		a.largeBytes += int64(n)
		return c
	}

	for ; a.cur < len(a.chunks); a.cur++ {
		c := a.chunks[a.cur]
		if cap(c)-len(c) >= n {
			off := len(c)
			a.chunks[a.cur] = append(c, v...)

			return a.chunks[a.cur][off : off+n : off+n]
		}
	}

	c := append(make([]byte, 0, arenaChunkBytes), v...)
	a.chunks = append(a.chunks, c)
	a.cur = len(a.chunks) - 1

	return c[:n:n]
}

// reset empties the ordinary chunks for reuse and clears the oversized charge.
func (a *byteArena) reset() {
	for i, c := range a.chunks {
		a.chunks[i] = c[:0]
	}
	a.cur, a.largeBytes = 0, 0
}

func (a *byteArena) release() { *a = byteArena{} }

func (a *byteArena) size() int64 {
	return int64(len(a.chunks))*arenaChunkBytes + int64(cap(a.chunks))*24 + a.largeBytes
}
