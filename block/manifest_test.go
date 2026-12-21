package block

import (
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"math"
	"testing"

	"github.com/go-faster/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oteldb/storage/encoding/bitstream"
	"github.com/oteldb/storage/encoding/chunk"
	"github.com/oteldb/storage/encoding/compress"
)

func sampleManifest() Manifest {
	return Manifest{
		Version:     manifestVersion,
		RowCount:    3,
		MinTime:     1000,
		MaxTime:     3000,
		GranuleSize: 8192,
		Columns: []ColumnDesc{
			{
				Name: "ts", Kind: KindInt64, Codec: chunk.CodecDoD, Compress: compress.AlgorithmNone,
				MinInt64: 1000, MaxInt64: 3000,
			},
			{
				Name: "value", Kind: KindFloat64, Codec: chunk.CodecGorilla, Compress: compress.AlgorithmZSTD,
				MinFloat64: -1.5, MaxFloat64: 42.25,
			},
			{
				Name: "unit", Kind: KindBytes, Codec: chunk.CodecDict, Compress: compress.AlgorithmNone,
				Const: true, ConstBytes: []byte("ms"),
			},
			{
				Name: "shard", Kind: KindInt64, Codec: chunk.CodecT64, Compress: compress.AlgorithmNone,
				Const: true, ConstInt64: 7, MinInt64: 7, MaxInt64: 7,
			},
			{
				Name: "ratio", Kind: KindFloat64, Codec: chunk.CodecDecimal, Compress: compress.AlgorithmNone,
				Const: true, ConstFloat64: 0.5, MinFloat64: 0.5, MaxFloat64: 0.5,
			},
			{
				Name: "name", Kind: KindBytes, Codec: chunk.CodecDict, Compress: compress.AlgorithmZSTD,
			},
			{
				Name: "series", Kind: KindInt128, Codec: chunk.CodecID128, Compress: compress.AlgorithmNone,
			},
		},
	}
}

// checkedColumns marks every column as carrying its data checksums, which is what a manifest at
// [manifestVersion] decodes to — the flag follows from the version rather than from the bytes.
func checkedColumns(m Manifest) Manifest {
	for i := range m.Columns {
		m.Columns[i].Checked = true
	}

	return m
}

func TestManifestRoundTrip(t *testing.T) {
	t.Parallel()

	m := sampleManifest()
	got, err := DecodeManifest(m.Encode(nil))
	require.NoError(t, err)
	assert.Equal(t, checkedColumns(sampleManifest()), got)
}

func TestManifestEncodeAppends(t *testing.T) {
	t.Parallel()

	m := sampleManifest()
	prefix := []byte("PREFIX")
	out := m.Encode(append([]byte{}, prefix...))
	assert.Equal(t, prefix, out[:len(prefix)], "Encode must append, not overwrite dst")

	// The manifest portion (after the prefix) decodes on its own.
	got, err := DecodeManifest(out[len(prefix):])
	require.NoError(t, err)
	assert.Equal(t, checkedColumns(sampleManifest()), got)
}

func TestManifestEmpty(t *testing.T) {
	t.Parallel()

	m := Manifest{Version: manifestVersion}
	got, err := DecodeManifest(m.Encode(nil))
	require.NoError(t, err)
	assert.Empty(t, got.Columns)
	assert.Equal(t, m.Version, got.Version)
}

func TestManifestRejectsCRCMismatch(t *testing.T) {
	t.Parallel()

	enc := sampleManifest().Encode(nil)
	enc[len(enc)-1] ^= 0xFF // corrupt the trailing CRC

	_, err := DecodeManifest(enc)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestManifestRejectsBitFlip(t *testing.T) {
	t.Parallel()

	enc := sampleManifest().Encode(nil)
	enc[2] ^= 0x01 // corrupt a body byte; CRC must catch it

	_, err := DecodeManifest(enc)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestManifestRejectsShort(t *testing.T) {
	t.Parallel()

	_, err := DecodeManifest([]byte{0x00, 0x01})
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestManifestRejectsBadMagic(t *testing.T) {
	t.Parallel()

	enc := sampleManifest().Encode(nil)
	enc[0] ^= 0xFF
	// Recompute a valid CRC so we get past the CRC check to the magic check.
	crc := crc32.Checksum(enc[:len(enc)-4], castagnoli)
	binary.BigEndian.PutUint32(enc[len(enc)-4:], crc)

	_, err := DecodeManifest(enc)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestManifestRejectsBadVersion(t *testing.T) {
	t.Parallel()

	m := sampleManifest()
	m.Version = 999

	_, err := DecodeManifest(m.Encode(nil))
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestManifestTruncationSweep rebuilds a valid CRC over every prefix of a valid
// manifest body, so DecodeManifest passes the CRC check and exercises each inner
// field's truncation (EOF) branch — all must return ErrCorrupt, none may panic.
func TestManifestTruncationSweep(t *testing.T) {
	t.Parallel()

	full := sampleManifest().Encode(nil)
	body := full[:len(full)-4] // drop the real CRC

	for n := range body { // every strict prefix
		truncated := make([]byte, n+4)
		copy(truncated, body[:n])
		binary.BigEndian.PutUint32(truncated[n:], crc32.Checksum(body[:n], castagnoli))

		got, err := DecodeManifest(truncated)
		if err == nil {
			// DiskBytes and RawBytes are trailing optional fields, so the prefixes that drop
			// exactly them are valid manifests in the older layouts — that is what makes the fields
			// readable both ways. Every other prefix must be rejected.
			want := checkedColumns(sampleManifest())
			want.DiskBytes, want.RawBytes = 0, 0
			require.Equalf(t, want, got, "prefix len %d decoded, so it must be an older-layout manifest", n)

			continue
		}

		require.ErrorIsf(t, err, ErrCorrupt, "prefix len %d", n)
	}

	// The full body (with its real CRC) decodes successfully.
	_, err := DecodeManifest(full)
	require.NoError(t, err)
}

// TestManifestRejectsHugeColCount covers the OOM guard: a column count far larger than
// the body must be rejected before allocating.
func TestManifestRejectsHugeColCount(t *testing.T) {
	t.Parallel()

	w := bitstream.NewWriter(nil)
	binary.BigEndian.PutUint32(w.AppendBytes(4), manifestMagic)
	w.WriteUvarint(uint64(manifestVersion))
	w.WriteUvarint(0)       // rowCount
	w.WriteVarint(0)        // minTime
	w.WriteVarint(0)        // maxTime
	w.WriteUvarint(8192)    // granuleSize
	w.WriteUvarint(1 << 40) // colCount — absurd
	w.PadToByte()

	body := w.Bytes()
	out := binary.BigEndian.AppendUint32(body, crc32.Checksum(body, castagnoli))

	_, err := DecodeManifest(out)
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestManifestUnsupportedVersion(t *testing.T) {
	t.Parallel()

	require.ErrorIs(t, ErrUnsupportedVersion, ErrCorrupt)

	withVersion := func(version uint64) []byte {
		w := bitstream.NewWriter(nil)
		binary.BigEndian.PutUint32(w.AppendBytes(4), manifestMagic)
		w.WriteUvarint(version)
		w.PadToByte()

		body := w.Bytes()

		return binary.BigEndian.AppendUint32(body, crc32.Checksum(body, castagnoli))
	}

	for _, tc := range []struct {
		name        string
		version     uint64
		unsupported bool
	}{
		{"newer", uint64(manifestVersion) + 1, true},
		{"truncates to a supported one", 1<<32 + uint64(manifestVersion), true},
		{"below the oldest", uint64(manifestVersionMin) - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := DecodeManifest(withVersion(tc.version))
			require.ErrorIs(t, err, ErrCorrupt)
			assert.Equal(t, tc.unsupported, errors.Is(err, ErrUnsupportedVersion))
		})
	}
}

// TestManifestGolden pins the exact on-disk bytes of a fixed manifest so an accidental
// format change is caught. A purely additive change (a trailing field, a new flag bit) keeps the
// version and updates this golden; only a change that an existing reader cannot parse bumps
// manifestVersion.
func TestManifestGolden(t *testing.T) {
	t.Parallel()

	m := Manifest{
		Version: 1, RowCount: 2, MinTime: 100, MaxTime: 200, GranuleSize: 8192,
		Columns: []ColumnDesc{{
			Name: "ts", Kind: KindInt64, Codec: chunk.CodecDoD,
			Compress: compress.AlgorithmNone, MinInt64: 100, MaxInt64: 200,
		}},
	}

	const golden = "4f54504d0102c801900380400102747300010000c80190030000d19bb2b9"
	assert.Equal(t, golden, hex.EncodeToString(m.Encode(nil)))

	// And it must round-trip from the golden bytes.
	raw, err := hex.DecodeString(golden)
	require.NoError(t, err)
	got, err := DecodeManifest(raw)
	require.NoError(t, err)
	assert.Equal(t, m, got)

	// A manifest written before DiskBytes existed — the same bytes without the trailing field —
	// must still decode, reporting an unknown size rather than failing.
	const beforeDiskBytes = "4f54504d0102c801900380400102747300010000c80190032cc1aa66"

	raw, err = hex.DecodeString(beforeDiskBytes)
	require.NoError(t, err)
	got, err = DecodeManifest(raw)
	require.NoError(t, err)
	assert.Equal(t, m, got, "an older manifest reads identically, with DiskBytes zero")

	// The generation between the two: DiskBytes present, RawBytes not yet.
	const beforeRawBytes = "4f54504d0102c801900380400102747300010000c8019003001536e671"

	raw, err = hex.DecodeString(beforeRawBytes)
	require.NoError(t, err)
	got, err = DecodeManifest(raw)
	require.NoError(t, err)
	assert.Equal(t, m, got, "a manifest predating RawBytes reads identically, with RawBytes zero")

	// Both trailing sizes round-trip when set.
	sized := m
	sized.DiskBytes, sized.RawBytes = 4096, 65536

	got, err = DecodeManifest(sized.Encode(nil))
	require.NoError(t, err)
	assert.Equal(t, sized, got)
}

func TestKindString(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "int64", KindInt64.String())
	assert.Equal(t, "float64", KindFloat64.String())
	assert.Equal(t, "bytes", KindBytes.String())
	assert.Equal(t, "int128", KindInt128.String())
	assert.Equal(t, "unknown", Kind(99).String())
}

// TestDecodeManifestRejectsCorruptRowCount checks that an implausible row count errors at decode.
// Accepted unchecked it wraps negative, and the part then opens successfully only to panic on the
// first column read.
func TestDecodeManifestRejectsCorruptRowCount(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		rows int
	}{
		{"negative", -1},
		{"huge", 1<<40 + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			m := sampleManifest()
			m.RowCount = tc.rows

			_, err := DecodeManifest(m.Encode(nil))
			require.ErrorIs(t, err, ErrCorrupt)
		})
	}
}

// TestDecodeManifestAcceptsLargePart pins a real part's row count, past 1<<31, as decodable.
func TestDecodeManifestAcceptsLargePart(t *testing.T) {
	t.Parallel()

	m := sampleManifest()
	m.RowCount = 3_288_562_734

	got, err := DecodeManifest(m.Encode(nil))
	require.NoError(t, err)
	require.Equal(t, m.RowCount, got.RowCount)
}

// FuzzManifestDecode asserts DecodeManifest never panics on arbitrary input, and that
// any manifest it accepts re-encodes to bytes it accepts again (decode∘encode stable).
func FuzzManifestDecode(f *testing.F) {
	f.Add(sampleManifest().Encode(nil))
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := DecodeManifest(data)
		if err != nil {
			return
		}
		// Accepted ⇒ re-encode must round-trip. Compared as bytes: a NaN min/max round-trips
		// bit-exactly yet never equals itself.
		enc := m.Encode(nil)
		got, err := DecodeManifest(enc)
		require.NoError(t, err)
		assert.Equal(t, enc, got.Encode(nil))
	})
}

// outOfRangeManifestBodies are CRC-less manifest bodies, each carrying one field past what a
// writer can produce, so its conversion to int or int64 would wrap or panic.
func outOfRangeManifestBodies() []struct {
	name string
	body []byte
} {
	encoded := func(mutate func(*Manifest)) []byte {
		m := sampleManifest()
		mutate(&m)
		enc := m.Encode(nil)

		return enc[:len(enc)-4]
	}
	raw := func(version uint64, column func(w *bitstream.Writer)) []byte {
		w := bitstream.NewWriter(nil)
		putU32(w, manifestMagic)
		w.WriteUvarint(version)
		w.WriteUvarint(1)    // rowCount
		w.WriteVarint(0)     // minTime
		w.WriteVarint(0)     // maxTime
		w.WriteUvarint(8192) // granuleSize

		if column == nil {
			w.WriteUvarint(0)
		} else {
			w.WriteUvarint(1)
			column(w)
		}

		w.WriteUvarint(0) // diskBytes
		w.WriteUvarint(0) // rawBytes
		w.PadToByte()

		return w.Bytes()
	}

	return []struct {
		name string
		body []byte
	}{
		{"version 2^32+2", raw(1<<32+uint64(manifestVersion), nil)},
		{"nameLen 2^63", raw(uint64(manifestVersion), func(w *bitstream.Writer) {
			w.WriteUvarint(1 << 63)
			w.AppendString("x")
		})},
		{"constBytes len 2^63", raw(uint64(manifestVersion), func(w *bitstream.Writer) {
			w.WriteUvarint(1)
			w.AppendString("x")
			_ = w.WriteByte(byte(KindBytes))
			_ = w.WriteByte(byte(chunk.CodecDict))
			_ = w.WriteByte(byte(compress.AlgorithmNone))
			_ = w.WriteByte(flagConst)
			w.WriteUvarint(1 << 63)
			w.AppendString("x")
		})},
		{"granuleSize MaxUint64", encoded(func(m *Manifest) { m.GranuleSize = -1 })},
		{"granuleSize maxPartRows+1", encoded(func(m *Manifest) { m.GranuleSize = int(maxPartRows) + 1 })},
		{"objectBytes 2^63", encoded(func(m *Manifest) { m.Columns[0].Bytes = math.MinInt64 })},
		{"diskBytes 2^63", encoded(func(m *Manifest) { m.DiskBytes = math.MinInt64 })},
		{"rawBytes 2^63", encoded(func(m *Manifest) { m.RawBytes = math.MinInt64 })},
		{"rawBytes MaxUint64", encoded(func(m *Manifest) { m.RawBytes = -1 })},
	}
}

func TestDecodeManifestRejectsOutOfRangeFields(t *testing.T) {
	t.Parallel()

	for _, tc := range outOfRangeManifestBodies() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src := binary.BigEndian.AppendUint32(append([]byte(nil), tc.body...), crc32.Checksum(tc.body, castagnoli))

			_, err := DecodeManifest(src)
			require.ErrorIs(t, err, ErrCorrupt)
		})
	}
}

// FuzzManifestDecodeBody fuzzes the body with a repaired CRC, so mutations reach the field parsing
// that [FuzzManifestDecode] can only hit by accidentally producing a matching checksum.
func FuzzManifestDecodeBody(f *testing.F) {
	enc := sampleManifest().Encode(nil)
	f.Add(enc[:len(enc)-4])
	f.Add([]byte{})

	for _, tc := range outOfRangeManifestBodies() {
		f.Add(tc.body)
	}

	v3 := v3Manifest().Encode(nil)
	f.Add(v3[:len(v3)-4])

	w := NewStreamWriter(WithIndependentGroups(), WithSharedRowGroups(), WithGranuleSize(32))
	require.NoError(f, w.AddColumn(Column{Name: "ts", Kind: KindInt64, Block: true}))
	require.NoError(f, w.AppendInt64(0, []int64{3, 2, 1}))
	shared, err := w.build()
	require.NoError(f, err)
	f.Add(shared.manifest[:len(shared.manifest)-4])

	for _, r := range []*Rollup{{}, sampleRollup()} {
		m := markedManifest()
		m.Rollup = r
		marked := m.Encode(nil)
		f.Add(marked[:len(marked)-4])
	}

	for _, tc := range v3Mutations() {
		m := v3Manifest()
		tc.mutate(&m)
		encoded := m.Encode(nil)
		f.Add(encoded[:len(encoded)-4])
	}

	f.Fuzz(func(t *testing.T, body []byte) {
		src := binary.BigEndian.AppendUint32(append([]byte(nil), body...), crc32.Checksum(body, castagnoli))

		m, err := DecodeManifest(src)
		if err != nil {
			return
		}

		enc := m.Encode(nil)
		got, err := DecodeManifest(enc)
		require.NoError(t, err)
		assert.Equal(t, enc, got.Encode(nil))
	})
}
