package partsync

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"

	"github.com/oteldb/storage/backend/file"
)

func TestStreamedObjectPublishesOnlyVerifiedBytes(t *testing.T) {
	t.Parallel()

	const part, key = "tenant/parts/p", "tenant/parts/p/c/0"
	const body = "data"
	digest := strconv.FormatUint(xxh3.HashString(body), 16)
	for _, tt := range []struct {
		name     string
		size     string
		checksum string
		stream   bool
		wantErr  string
	}{
		{name: "legacy peer", checksum: digest},
		{name: "checksum trailer", size: "4", checksum: digest, stream: true},
		{name: "bad checksum", size: "4", checksum: "deadbeef", stream: true, wantErr: "checksum"},
		{name: "missing checksum", size: "4", stream: true, wantErr: "checksum"},
		{name: "short object", size: "5", checksum: digest, stream: true, wantErr: "size mismatch"},
		{name: "long object", size: "3", checksum: digest, stream: true, wantErr: "size mismatch"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			local, err := file.New(t.TempDir())
			require.NoError(t, err)
			require.NoError(t, local.Write(t.Context(), key, []byte("old")))

			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.stream {
					w.Header().Set(objectSizeHeader, tt.size)
					w.Header().Add("Trailer", checksumHeader)
				} else {
					w.Header().Set(checksumHeader, tt.checksum)
				}
				_, _ = w.Write([]byte(body))
				if tt.stream && tt.checksum != "" {
					w.Header().Set(checksumHeader, tt.checksum)
				}
			}))
			defer peer.Close()

			s := New(local, &Client{HTTP: peer.Client()})
			n, err := s.fetchWriteObject(t.Context(), strings.TrimPrefix(peer.URL, "http://"), part, key)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				got, err := local.Read(t.Context(), key)
				require.NoError(t, err)
				require.Equal(t, "old", string(got))
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, len(body), n)
			got, err := local.Read(t.Context(), key)
			require.NoError(t, err)
			require.Equal(t, body, string(got))
		})
	}
}

func TestObjectHandlerStreamsFileWithChecksumTrailer(t *testing.T) {
	t.Parallel()

	const key = "tenant/parts/p/c/0"
	source, err := file.New(t.TempDir())
	require.NoError(t, err)
	local, err := file.New(t.TempDir())
	require.NoError(t, err)
	body := bytes.Repeat([]byte("row data"), 32<<10)
	require.NoError(t, source.Write(t.Context(), key, body))
	peer := httptest.NewServer(ObjectHandler(source))
	defer peer.Close()
	s := New(local, &Client{HTTP: peer.Client()})

	n, err := s.fetchWriteObject(t.Context(), strings.TrimPrefix(peer.URL, "http://"), "tenant/parts/p", key)
	require.NoError(t, err)
	require.EqualValues(t, len(body), n)
	got, err := local.Read(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, body, got)
}

func BenchmarkPartObjectTransfer(b *testing.B) {
	const part, key = "tenant/parts/p", "tenant/parts/p/c/0"
	const size = 8 << 20
	for _, stream := range []bool{false, true} {
		name := "buffered"
		if stream {
			name = "streamed"
		}
		b.Run(name, func(b *testing.B) {
			source, err := file.New(b.TempDir())
			require.NoError(b, err)
			local, err := file.New(b.TempDir())
			require.NoError(b, err)
			require.NoError(b, source.Write(b.Context(), key, make([]byte, size)))
			peer := httptest.NewServer(ObjectHandler(source))
			defer peer.Close()
			s := New(local, &Client{HTTP: peer.Client()})
			addr := strings.TrimPrefix(peer.URL, "http://")

			b.SetBytes(size)
			b.ReportAllocs()
			for b.Loop() {
				if stream {
					_, err := s.fetchWriteObject(b.Context(), addr, part, key)
					require.NoError(b, err)
				} else {
					data, err := s.client.Fetch(b.Context(), addr, key)
					require.NoError(b, err)
					require.NoError(b, s.writeObject(b.Context(), part, key, data))
				}
			}
		})
	}
}
