package block

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/backend"
)

type sparseFrameBackend struct {
	backend.Backend

	prefix, suffix []byte
	suffixOffset   int64
}

func (b sparseFrameBackend) ReadAt(_ context.Context, _ string, off, n int64) ([]byte, error) {
	n = max(0, min(n, b.suffixOffset+int64(len(b.suffix))-off))
	buf := make([]byte, n)
	if off < int64(len(b.prefix)) {
		copy(buf, b.prefix[off:])
	}
	if lo := max(off, b.suffixOffset); lo < off+n {
		copy(buf[lo-off:], b.suffix[lo-b.suffixOffset:])
	}
	return buf, nil
}

func TestReadFramesBeyond32BitOffsets(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		pad    int64
		footer bool
		window int64
	}{
		{name: "leading", pad: 2 << 30},
		{name: "footer", pad: 4 << 30, footer: true},
		{name: "read-ahead", pad: 4 << 30, footer: true, window: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const paddingFrameBytes = 1 << 20
			paddingFrames := int(tc.pad / paddingFrameBytes)
			last := []string{"first", "second"}
			nFrames := uint64(paddingFrames + len(last))
			dir := binary.AppendUvarint(nil, nFrames)
			dir = binary.AppendUvarint(dir, 1)
			dir = binary.AppendUvarint(dir, nFrames)
			for range paddingFrames {
				dir = binary.AppendUvarint(dir, 1)
				dir = binary.AppendUvarint(dir, paddingFrameBytes)
				dir = binary.LittleEndian.AppendUint32(dir, 0)
			}
			var tail []byte
			for _, frame := range last {
				dir = binary.AppendUvarint(dir, 1)
				dir = binary.AppendUvarint(dir, uint64(len(frame)))
				dir = binary.LittleEndian.AppendUint32(dir, crc32.Checksum([]byte(frame), castagnoli))
				tail = append(tail, frame...)
			}
			for range nFrames {
				dir = binary.AppendUvarint(dir, 8)
			}
			dir = binary.LittleEndian.AppendUint32(dir, crc32.Checksum(dir, castagnoli))

			b := sparseFrameBackend{suffixOffset: tc.pad}
			if tc.footer {
				tail = append(tail, dir...)
				b.suffix = binary.LittleEndian.AppendUint32(tail, uint32(len(dir)))
			} else {
				b.prefix, b.suffix = dir, tail
				b.suffixOffset += int64(len(dir))
			}
			size := b.suffixOffset + int64(len(b.suffix))
			desc := ColumnDesc{Name: "body", Framed: true, Footer: tc.footer, Checked: true}
			parsed, _, err := readBlockDir(t.Context(), b, "body", desc, zstdComp(), size, tc.window, columnLimits(desc, 0, int(nFrames)))
			require.NoError(t, err)
			for i, want := range last {
				got, err := parsed.frame(paddingFrames + i)
				require.NoError(t, err)
				require.Equal(t, want, string(got))
			}
		})
	}
}

func FuzzDetachedFrameOffsets(f *testing.F) {
	dirFields := func(lengths ...uint64) []byte {
		dir := binary.AppendUvarint(nil, uint64(len(lengths)))
		dir = binary.AppendUvarint(dir, 1)
		dir = binary.AppendUvarint(dir, uint64(len(lengths)))
		for _, n := range lengths {
			dir = binary.AppendUvarint(dir, 1)
			dir = binary.AppendUvarint(dir, n)
			dir = binary.LittleEndian.AppendUint32(dir, 0)
		}
		for range lengths {
			dir = binary.AppendUvarint(dir, 8)
		}
		return dir
	}

	f.Add(dirFields(1<<31, 3), int64(1<<31+3), true)
	f.Add(dirFields(1<<32, 3), int64(1<<32+3), true)
	f.Add(dirFields(1<<32, 3), int64(1<<32+2), true)
	f.Add(dirFields(math.MaxInt64-1, 1), int64(math.MaxInt64), true)
	f.Add(dirFields(math.MaxInt64, 1), int64(math.MaxInt64), true)
	f.Add(dirFields(math.MaxUint64, 1), int64(math.MaxInt64), true)
	f.Add(dirFields(3, 8), int64(11), false)
	f.Add(dirFields(3, 8)[:5], int64(11), true)
	f.Add([]byte{1, 1, 1, 1, 0x80}, int64(11), true)
	f.Add(binary.AppendUvarint(nil, math.MaxUint64), int64(11), true)

	f.Fuzz(func(t *testing.T, fields []byte, size int64, checksum bool) {
		if len(fields) > 8192 {
			t.Skip()
		}
		dir := fields
		if checksum {
			// Repair the checksum after mutation so fuzzing reaches the frame parser.
			dir = binary.LittleEndian.AppendUint32(append([]byte(nil), fields...), crc32.Checksum(fields, castagnoli))
		}
		d, err := parseDetachedDir(dir, size, dirCheck{checked: true, rawMax: unlimited})
		if err != nil {
			require.ErrorIs(t, err, ErrCorrupt)
			return
		}
		require.Zero(t, d.frameOff[0])
		require.Equal(t, size, d.frameOff[len(d.frameOff)-1])
		for i := 1; i < len(d.frameOff); i++ {
			require.GreaterOrEqual(t, d.frameOff[i], d.frameOff[i-1])
			require.LessOrEqual(t, d.frameOff[i], size)
		}
	})
}
