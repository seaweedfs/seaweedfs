package s3api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func makeTarArchive(t *testing.T, members ...*tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, header := range members {
		content := ""
		if header.Typeflag == 0 || header.Typeflag == tar.TypeReg {
			header.Typeflag, content = tar.TypeReg, "content of "+header.Name
			header.Size = int64(len(content))
		}
		require.NoError(t, tw.WriteHeader(header))
		_, err := tw.Write([]byte(content))
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	return buf.Bytes()
}

// sumTarHeader stores the checksum of a changed tar header.
func sumTarHeader(header []byte) {
	copy(header[148:], "        ")
	sum := 0
	for _, b := range header[:512] {
		sum += int(b)
	}
	copy(header[148:], fmt.Sprintf("%06o\x00", sum))
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func gzipped(t *testing.T, data []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// extractSnowball uploads an archive with the snowball header and returns the
// response and the keys stored in bucket b.
func extractSnowball(t *testing.T, s3a *S3ApiServer, filer *ambiguousPutFiler, body []byte, headers ...string) (*httptest.ResponseRecorder, []string) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPut, "/b/snowball.tar", bytes.NewReader(body))
	r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "snowball.tar", r.Body)

	filer.mu.Lock()
	defer filer.mu.Unlock()
	var keys []string
	for path, entry := range filer.entries {
		if key, ok := strings.CutPrefix(path, "/buckets/b/"); ok && !entry.IsDirectory {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return rec, keys
}

// minio-go sends a tar, plain or S2 compressed, and minio-py a tar, plain or
// gzipped.
func TestSnowballTar(t *testing.T) {
	plain := makeTarArchive(t,
		&tar.Header{Name: "./", Typeflag: tar.TypeDir},
		&tar.Header{Name: "./a.txt"},
		&tar.Header{Name: "dir/" + strings.Repeat("n", 150)},
		&tar.Header{Name: "meta.bin", Format: tar.FormatPAX, PAXRecords: map[string]string{
			"minio.metadata.X-Amz-Meta-Color": "blue",
			"minio.metadata.Content-Type":     "text/csv",
			"minio.metadata.X-Amz-Acl":        "public-read",
		}},
	)
	var s2Framed bytes.Buffer
	w := s2.NewWriter(&s2Framed)
	_, err := w.Write(plain)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	for name, body := range map[string][]byte{"tar": plain, "tar.gz": gzipped(t, plain), "tar.s2": s2Framed.Bytes()} {
		t.Run(name, func(t *testing.T) {
			s3a, filer := newExtractTestServer(t)
			rec, keys := extractSnowball(t, s3a, filer, body)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, []string{"a.txt", "dir/" + strings.Repeat("n", 150), "meta.bin"}, keys)
			// S3 SDKs take a 200 with a body that is not XML for an error
			require.Empty(t, rec.Body.String())
			require.Equal(t, []string{fmt.Sprintf("\"%x\"", md5.Sum(body))}, rec.Header()["ETag"])

			entry := filer.entries["/buckets/b/meta.bin"]
			require.Equal(t, "text/csv", entry.Attributes.Mime)
			require.Equal(t, "blue", string(entry.Extended["X-Amz-Meta-Color"]))
			require.NotContains(t, entry.Extended, s3_constants.AmzMetaSnowballAutoExtract)
			require.NotEqual(t, "text/csv", filer.entries["/buckets/b/a.txt"].Attributes.Mime)
		})
	}
}

// GNU tar --sparse stores a file of 65536 zeros and "tail" without the holes.
func TestSnowballTarSparseMember(t *testing.T) {
	compressed, err := base64.StdEncoding.DecodeString("H4sIAAAAAAACA0tjoD0wAAIzExMQbWhuaoBMQ4EJg6GpsaGxiYm5oYEZg4GhmZGZKYNCMB3cxlBaXJJYpKDAkJpspFtanFqESx0h" +
		"eYpCx8AITKKECELcBEncgBILTDAlSxIzcxhGwSgYBaNgFIw4AAAstKGWAAgAAA==")
	require.NoError(t, err)
	r, err := gzip.NewReader(bytes.NewReader(compressed))
	require.NoError(t, err)
	body, err := io.ReadAll(r)
	require.NoError(t, err)

	s3a, filer := newExtractTestServer(t)
	rec, keys := extractSnowball(t, s3a, filer, body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"f"}, keys)
	require.EqualValues(t, 65540, filer.entries["/buckets/b/f"].Attributes.FileSize)
}

// The tars of Unix V7 have no magic.
func TestSnowballTarV7(t *testing.T) {
	body := makeTarArchive(t, &tar.Header{Name: "a", Format: tar.FormatUSTAR})
	clear(body[257:512])
	sumTarHeader(body)
	s3a, filer := newExtractTestServer(t)
	rec, keys := extractSnowball(t, s3a, filer, body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"a"}, keys)
}

func TestSnowballTarEmpty(t *testing.T) {
	empty := makeTarArchive(t)
	for name, body := range map[string][]byte{"tar": empty, "tar.gz": gzipped(t, empty)} {
		s3a, filer := newExtractTestServer(t)
		rec, keys := extractSnowball(t, s3a, filer, body)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", name, rec.Body.String())
		require.Empty(t, keys)
	}
}

func TestSnowballTarSkipsLinksAndDevices(t *testing.T) {
	s3a, filer := newExtractTestServer(t)
	rec, keys := extractSnowball(t, s3a, filer, makeTarArchive(t,
		&tar.Header{Name: "symlink", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"},
		&tar.Header{Name: "hardlink", Typeflag: tar.TypeLink, Linkname: "a"},
		&tar.Header{Name: "char", Typeflag: tar.TypeChar},
		&tar.Header{Name: "block", Typeflag: tar.TypeBlock},
		&tar.Header{Name: "fifo", Typeflag: tar.TypeFifo},
		&tar.Header{Name: "a"},
	))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"a"}, keys)
}

// A member that cannot be stored fails the request, as minio does, unless the
// client asked to ignore errors.
func TestSnowballTarMemberErrors(t *testing.T) {
	for _, name := range []string{"../escape", "/etc/passwd", "a/../../escape", "a//b"} {
		t.Run(name, func(t *testing.T) {
			body := makeTarArchive(t, &tar.Header{Name: "first"}, &tar.Header{Name: name}, &tar.Header{Name: "last"})

			s3a, filer := newExtractTestServer(t)
			rec, keys := extractSnowball(t, s3a, filer, body)
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			require.Equal(t, []string{"first"}, keys)

			s3a, filer = newExtractTestServer(t)
			rec, keys = extractSnowball(t, s3a, filer, body, s3_constants.AmzMetaSnowballIgnoreErrors, "true")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, []string{"first", "last"}, keys)
		})
	}

	for prefix, member := range map[string]string{"": "secret/a", "secret": "a", `secret\nested`: "a"} {
		t.Run("denied by bucket policy, prefix "+prefix, func(t *testing.T) {
			s3a, filer := newExtractTestServer(t)
			engine := NewBucketPolicyEngine()
			require.NoError(t, engine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+
				`{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/secret/*"}]}`))
			s3a.policyEngine = engine
			rec, keys := extractSnowball(t, s3a, filer, makeTarArchive(t, &tar.Header{Name: member}, &tar.Header{Name: "last"}),
				s3_constants.AmzMetaSnowballPrefix, prefix)
			require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), "<Code>AccessDenied</Code>")
			require.Empty(t, keys)
		})
	}

	t.Run("client gone", func(t *testing.T) {
		s3a, _ := newExtractTestServer(t)
		ctx, cancel := context.WithCancel(context.Background())
		body := makeTarArchive(t, &tar.Header{Name: "a"})
		r := httptest.NewRequest(http.MethodPut, "/b/snowball.tar", bytes.NewReader(body)).WithContext(ctx)
		r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
		r.Header.Set(s3_constants.AmzMetaSnowballIgnoreErrors, "true")
		// as soon as the upload is read
		upload := io.MultiReader(bytes.NewReader(body), readerFunc(func([]byte) (int, error) { cancel(); return 0, io.EOF }))
		rec := httptest.NewRecorder()
		s3a.extractZipObject(rec, r, "b", "snowball.tar", upload)
		require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
	})
}

func TestSnowballPrefixAndIgnoreDirs(t *testing.T) {
	body := makeTarArchive(t, &tar.Header{Name: "empty/", Typeflag: tar.TypeDir}, &tar.Header{Name: "a"})

	s3a, filer := newExtractTestServer(t)
	rec, keys := extractSnowball(t, s3a, filer, body, s3_constants.AmzMetaSnowballPrefix, "photos/2026/")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []string{"photos/2026/a"}, keys)
	require.Contains(t, filer.entries, "/buckets/b/photos/2026/empty")
	require.NotContains(t, filer.entries["/buckets/b/photos/2026/a"].Extended, s3_constants.AmzMetaSnowballPrefix)

	s3a, filer = newExtractTestServer(t)
	rec, _ = extractSnowball(t, s3a, filer, body, s3_constants.AmzMetaSnowballIgnoreDirs, "true")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NotContains(t, filer.entries, "/buckets/b/empty")

	s3a, filer = newExtractTestServer(t)
	rec, keys = extractSnowball(t, s3a, filer, body, s3_constants.AmzMetaSnowballPrefix, "../other")
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	require.Empty(t, keys)

	// Without the snowball header they are metadata like any other.
	s3a, filer = newExtractTestServer(t)
	r := httptest.NewRequest(http.MethodPut, "/b/a.zip?extract=zip", bytes.NewReader(makeZipArchive(t, map[string]string{"a": "x"})))
	r.Header.Set(s3_constants.AmzMetaSnowballPrefix, "photos")
	rec = httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "a.zip", r.Body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Contains(t, filer.entries, "/buckets/b/a")
	require.Equal(t, "photos", string(filer.entries["/buckets/b/a"].Extended[s3_constants.AmzMetaSnowballPrefix]))
}

// A damaged or oversized archive is refused before any member is written.
func TestSnowballTarRefusedWhole(t *testing.T) {
	plain := makeTarArchive(t, &tar.Header{Name: "a"}, &tar.Header{Name: "b"})
	compressed := gzipped(t, plain)

	// patched returns the tar with the header of its second member changed
	patched := func(second *tar.Header, content string, change func(header []byte)) []byte {
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: "a", Typeflag: tar.TypeReg}))
		require.NoError(t, tw.WriteHeader(second))
		_, err := tw.Write([]byte(content))
		require.NoError(t, err)
		require.NoError(t, tw.Close())
		change(buf.Bytes()[512:1024])
		sumTarHeader(buf.Bytes()[512:1024])
		return buf.Bytes()
	}
	// The map of an old GNU sparse member names 2 bytes, and it stores 1.
	torn := patched(&tar.Header{Name: "sparse", Typeflag: tar.TypeReg, Size: 1, Format: tar.FormatGNU}, "x", func(header []byte) {
		header[156] = tar.TypeGNUSparse
		copy(header[386:], "00000000000\x0000000000002\x00")
		copy(header[483:], "00000000004\x00")
	})
	// A folder of a negative size would raise the size cap for what follows.
	negative := patched(&tar.Header{Name: "dir/", Typeflag: tar.TypeDir, Format: tar.FormatGNU}, "", func(header []byte) {
		copy(header[124:136], bytes.Repeat([]byte{0xff}, 12))
	})

	var bomb bytes.Buffer
	require.NoError(t, tar.NewWriter(&bomb).WriteHeader(&tar.Header{Name: "huge", Typeflag: tar.TypeReg, Size: 1<<40 + 1}))

	for name, body := range map[string][]byte{
		"tar cut inside a member":  plain[:1024+512+3],
		"gzip cut":                 compressed[:len(compressed)-10],
		"over the size cap":        bomb.Bytes(),
		"negative size":            negative,
		"gzip of no tar":           gzipped(t, []byte(strings.Repeat("not a tar", 100))),
		"sparse map past its data": torn,
	} {
		t.Run(name, func(t *testing.T) {
			s3a, filer := newExtractTestServer(t)
			rec, keys := extractSnowball(t, s3a, filer, body)
			require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			require.Empty(t, keys)
		})
	}
}
