package http

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// gzippedZeros returns count times 64 MiB of zeros, a gzip member for each.
func gzippedZeros(t *testing.T, count int) []byte {
	t.Helper()
	member, err := util.GzipData(make([]byte, 64<<20))
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Repeat(member, count)
}

func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func serveChunk(t *testing.T, body []byte, encoding string) string {
	t.Helper()
	InitGlobalHttpClient()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("cm") != "false" {
			t.Errorf("%s may answer with the chunks of a manifest", r.URL)
		}
		if encoding != "" {
			w.Header().Set("Content-Encoding", encoding)
		}
		w.Write(body)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func TestEncryptedChunkIsNotHeldExpanded(t *testing.T) {
	key := util.GenCipherKey()
	zeros := gzippedZeros(t, 4)
	encrypted, err := util.Encrypt(zeros, key)
	if err != nil {
		t.Fatal(err)
	}
	read := func(url string, isCompressed bool, offset int64, size int) (got int, err error) {
		allocated := allocatedBytes(func() {
			_, err = ReadUrlAsStream(context.Background(), url, "", key, isCompressed, offset == 0, offset, size, func(data []byte) { got += len(data) })
		})
		if allocated > 32<<20 {
			t.Errorf("%d MiB allocated", allocated>>20)
		}
		return got, err
	}

	if _, err := read(serveChunk(t, zeros, "gzip"), false, 0, 10); err == nil {
		t.Error("gzip encoding: read what is not encrypted")
	}
	url := serveChunk(t, encrypted, "")
	if got, err := read(url, true, 0, 10); err != nil || got != 10 {
		t.Errorf("compressed: %d bytes, %v, want 10", got, err)
	}
	if got, err := read(url, true, 200<<20, 1<<20); err != nil || got != 1<<20 {
		t.Errorf("compressed, range: %d bytes, %v, want 1 MiB", got, err)
	}
	if got, err := read(url, true, 255<<20, 2<<20); err == nil {
		t.Errorf("compressed, range past the end: %d bytes and no error", got)
	}
}

func TestChunkOfUnknownSizeIsLimited(t *testing.T) {
	key := util.GenCipherKey()
	for name, members := range map[string]int{"at the limit": maxUnsizedChunkSize >> 26, "over the limit": maxUnsizedChunkSize>>26 + 1} {
		t.Run(name, func(t *testing.T) {
			zeros := gzippedZeros(t, members)
			encrypted, err := util.Encrypt(zeros, key)
			if err != nil {
				t.Fatal(err)
			}
			InitGlobalHttpClient()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/encrypted" {
					w.Write(encrypted)
					return
				}
				w.Header().Set("Content-Encoding", "gzip")
				w.Write(zeros)
			}))
			defer server.Close()
			for path, cipherKey := range map[string][]byte{"/plain": nil, "/encrypted": key} {
				got := 0
				_, err := ReadUrlAsStream(context.Background(), server.URL+path, "", cipherKey, true, true, 0, 0, func(data []byte) { got += len(data) })
				if got > maxUnsizedChunkSize || (err != nil) != (members<<26 > maxUnsizedChunkSize) {
					t.Errorf("%s: %d bytes, %v", path, got, err)
				}
			}
		})
	}
}

func TestReceivedCiphertextIsLimited(t *testing.T) {
	key := util.GenCipherKey()
	encrypted, err := util.Encrypt(make([]byte, 1000), key)
	if err != nil {
		t.Fatal(err)
	}
	url := serveChunk(t, encrypted, "") + "?cm=false"
	if got, _, err := getAuthenticated(context.Background(), url, "", 1000+cipherOverhead, nil); err != nil || !bytes.Equal(got, encrypted) {
		t.Errorf("at the limit: %d bytes, %v", len(got), err)
	}
	if got, retryable, err := getAuthenticated(context.Background(), url, "", 1000+cipherOverhead-1, nil); !errors.Is(err, util.ErrOverSizeLimit) || retryable {
		t.Errorf("over the limit: %d bytes, %v, retry %v", len(got), err, retryable)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		part := make([]byte, 1<<20)
		for sent := 0; sent <= maxUnsizedChunkSize; sent += len(part) {
			w.Write(part)
		}
	}))
	defer server.Close()
	for _, isCompressed := range []bool{false, true} {
		_, err := ReadUrlAsStream(context.Background(), server.URL, "", key, isCompressed, true, 0, 0, func(data []byte) { t.Errorf("passed on %d bytes", len(data)) })
		if !errors.Is(err, util.ErrOverSizeLimit) {
			t.Errorf("unknown size, compressed %v: %v", isCompressed, err)
		}
	}
}

func TestEncryptedCompressedChunkContent(t *testing.T) {
	plain := make([]byte, 1<<20)
	rand.New(rand.NewSource(1)).Read(plain)
	copy(plain[300<<10:], make([]byte, 400<<10))
	key := util.GenCipherKey()
	zipped, err := util.GzipData(plain)
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := util.Encrypt(zipped, key)
	if err != nil {
		t.Fatal(err)
	}
	// Uploads used to gzip what was encrypted already.
	encryptedZipped, err := util.GzipData(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	for _, url := range []string{serveChunk(t, encrypted, ""), serveChunk(t, encryptedZipped, "gzip")} {
		for _, r := range []struct{ offset, size int }{{0, 0}, {0, len(plain)}, {0, 100}, {200 << 10, 700 << 10}, {len(plain) - 1, 1}} {
			want := plain[r.offset:]
			if r.size > 0 {
				want = want[:r.size]
			}
			var got []byte
			if _, err := ReadUrlAsStream(context.Background(), url, "", key, true, r.offset == 0, int64(r.offset), r.size, func(data []byte) { got = append(got, data...) }); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("%+v: got %d other bytes", r, len(got))
			}
			buf := make([]byte, len(want))
			if n, err := ReadUrl(context.Background(), url, key, true, r.offset == 0, int64(r.offset), r.size, buf); err != nil || n != int64(len(want)) || !bytes.Equal(buf, want) {
				t.Errorf("ReadUrl %+v: %d bytes, %v", r, n, err)
			}
		}
	}
}
