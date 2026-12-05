package recordengine

import (
	"bufio"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"

	"github.com/go-faster/errors"

	"github.com/oteldb/storage/backend"
	"github.com/oteldb/storage/block"
)

const (
	mergeTapeBuffer   = 64 << 10
	mergeTapeRunBytes = 12
	maxMergeTapeBytes = 32 << 20
)

type mergeTapeRun struct {
	src, start, rows uint32
}

// mergeTape is private to one unpublished part. It coalesces adjacent source rows and
// uses a fixed-size I/O window even when the output order interleaves on every row.
type mergeTape struct {
	key      string
	out      *bufio.Writer
	last     mergeTapeRun
	bytes    int64
	checksum uint32
}

func (t *mergeTape) append(src, start, rows int) error {
	run := mergeTapeRun{src: uint32(src), start: uint32(start), rows: uint32(rows)}
	if t.last.rows > 0 && run.src == t.last.src && run.start == t.last.start+t.last.rows {
		t.last.rows += run.rows
		return nil
	}
	if err := t.flushRun(); err != nil {
		return err
	}
	t.last = run
	return nil
}

func (t *mergeTape) flushRun() error {
	if t.last.rows == 0 {
		return nil
	}
	if t.bytes+mergeTapeRunBytes > maxMergeTapeBytes {
		return errVerticalLimit
	}
	var buf [mergeTapeRunBytes]byte
	binary.LittleEndian.PutUint32(buf[0:4], t.last.src)
	binary.LittleEndian.PutUint32(buf[4:8], t.last.start)
	binary.LittleEndian.PutUint32(buf[8:12], t.last.rows)
	if _, err := t.out.Write(buf[:]); err != nil {
		return err
	}
	t.checksum = crc32.Update(t.checksum, crc32.IEEETable, buf[:])
	t.bytes += mergeTapeRunBytes
	t.last = mergeTapeRun{}
	return nil
}

func (t *mergeTape) replay(ctx context.Context, b backend.Backend, src []*part, rows int, visit func(int, int, int) error) error {
	r, ok, err := backend.OpenReader(ctx, b, t.key)
	if err != nil {
		return err
	}
	if !ok {
		return errVerticalLimit
	}
	defer func() { _ = r.Close() }()
	if r.Size() != t.bytes {
		return errors.Wrap(block.ErrCorrupt, "merge row plan size")
	}

	in := bufio.NewReaderSize(r, mergeTapeBuffer)
	next := make([]int, len(src))
	var checksum uint32
	var buf [mergeTapeRunBytes]byte
	for off := int64(0); off < t.bytes; off += mergeTapeRunBytes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(in, buf[:]); err != nil {
			return err
		}
		checksum = crc32.Update(checksum, crc32.IEEETable, buf[:])
		i := int(binary.LittleEndian.Uint32(buf[0:4]))
		lo := int(binary.LittleEndian.Uint32(buf[4:8]))
		n := int(binary.LittleEndian.Uint32(buf[8:12]))
		if i < 0 || i >= len(src) || lo < next[i] || n <= 0 || n > rows || n > src[i].reader.RowCount()-lo {
			return errors.Wrap(block.ErrCorrupt, "merge row plan run")
		}
		if err := visit(i, lo, lo+n); err != nil {
			return err
		}
		next[i], rows = lo+n, rows-n
	}
	if checksum != t.checksum || rows != 0 {
		return errors.Wrap(block.ErrCorrupt, "merge row plan coverage")
	}
	return nil
}
