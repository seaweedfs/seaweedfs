package s3api

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

var rowsTestAlgorithms = []struct {
	name   string
	alg    ChecksumAlgorithm
	header string
}{
	{"CRC32", ChecksumAlgorithmCRC32, s3_constants.AmzChecksumCRC32},
	{"CRC32C", ChecksumAlgorithmCRC32C, s3_constants.AmzChecksumCRC32C},
	{"CRC64NVME", ChecksumAlgorithmCRC64NVMe, s3_constants.AmzChecksumCRC64NVME},
	{"SHA1", ChecksumAlgorithmSHA1, s3_constants.AmzChecksumSHA1},
	{"SHA256", ChecksumAlgorithmSHA256, s3_constants.AmzChecksumSHA256},
}

func rowsChecksum(alg ChecksumAlgorithm, body []byte) string {
	h := getCheckSumWriter(alg)
	h.Write(body)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// newRowsPutRequest is a put the way botocore sends it: the payload with its
// checksum in a header.
func newRowsPutRequest(body []byte, algorithm, header string, alg ChecksumAlgorithm) *http.Request {
	r, _ := http.NewRequest(http.MethodPost, "http://localhost/tables/rows", bytes.NewReader(body))
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
	r.Header.Set(s3_constants.AmzSdkChecksumAlgorithm, algorithm)
	r.Header.Set(header, rowsChecksum(alg, body))
	return r
}

// newRowsChunkedRequest sends body aws-chunked, in chunks of chunkSize, with
// its checksum in a trailer.
func newRowsChunkedRequest(body []byte, chunkSize int, trailerHeader, trailerValue string) *http.Request {
	var wire bytes.Buffer
	for rest := body; len(rest) > 0; {
		n := min(chunkSize, len(rest))
		fmt.Fprintf(&wire, "%x\r\n%s\r\n", n, rest[:n])
		rest = rest[n:]
	}
	fmt.Fprintf(&wire, "0\r\n%s:%s\r\n\r\n", trailerHeader, trailerValue)
	r, _ := http.NewRequest(http.MethodPost, "http://localhost/tables/rows", bytes.NewReader(wire.Bytes()))
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
	r.Header.Set("Content-Encoding", "aws-chunked")
	r.Header.Set("X-Amz-Content-Sha256", streamingUnsignedPayload)
	r.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(len(body)))
	r.Header.Set(s3_constants.AmzTrailer, trailerHeader)
	return r
}

func readRowsTestPayload(t *testing.T, r *http.Request) ([]byte, error) {
	t.Helper()
	spec, err := parseRowsPayloadHeaders(r)
	if err != nil {
		return nil, err
	}
	s3a := &S3ApiServer{iam: setupIam()}
	return s3a.readRowsPayload(r, spec)
}

func requireRowsError(t *testing.T, err error, status int, code, messagePart string) {
	t.Helper()
	var re *rowsError
	if !errors.As(err, &re) {
		t.Fatalf("err = %v, want a rowsError %s", err, code)
	}
	if re.status != status || re.code != code || !strings.Contains(re.message, messagePart) {
		t.Fatalf("err = %d %s %q, want %d %s containing %q", re.status, re.code, re.message, status, code, messagePart)
	}
}

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestRowsPayloadHeaderChecksums(t *testing.T) {
	body := []byte("{\"id\":1}\n{\"id\":2}\n")
	for _, tc := range rowsTestAlgorithms {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readRowsTestPayload(t, newRowsPutRequest(body, tc.name, tc.header, tc.alg))
			if err != nil {
				t.Fatalf("valid checksum: %v", err)
			}
			if !bytes.Equal(got, body) {
				t.Fatalf("payload = %q, want %q", got, body)
			}

			r := newRowsPutRequest(body, tc.name, tc.header, tc.alg)
			r.Body = io.NopCloser(bytes.NewReader([]byte("{\"id\":9}\n{\"id\":2}\n")))
			_, err = readRowsTestPayload(t, r)
			requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "checksum does not match")
		})
	}
}

func TestRowsPayloadTrailerChecksums(t *testing.T) {
	body := []byte(strings.Repeat("{\"id\":1}\n", 300))
	for _, tc := range rowsTestAlgorithms {
		t.Run(tc.name, func(t *testing.T) {
			trailer := strings.ToLower(tc.header)
			got, err := readRowsTestPayload(t, newRowsChunkedRequest(body, 1000, trailer, rowsChecksum(tc.alg, body)))
			if err != nil {
				t.Fatalf("valid trailer: %v", err)
			}
			if !bytes.Equal(got, body) {
				t.Fatalf("payload differs: got %d bytes, want %d", len(got), len(body))
			}

			wrong := rowsChecksum(tc.alg, []byte("other"))
			_, err = readRowsTestPayload(t, newRowsChunkedRequest(body, 1000, trailer, wrong))
			requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "checksum does not match")
		})
	}
}

func TestRowsPayloadGzip(t *testing.T) {
	body := []byte(strings.Repeat("{\"id\":1}\n", 1000))
	compressed := gzipBytes(t, body)

	t.Run("checksum over the compressed body", func(t *testing.T) {
		r := newRowsPutRequest(compressed, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "gzip")
		got, err := readRowsTestPayload(t, r)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("expanded payload differs: got %d bytes, want %d", len(got), len(body))
		}
	})

	t.Run("aws-chunked gzip", func(t *testing.T) {
		r := newRowsChunkedRequest(compressed, 64, "x-amz-checksum-crc32c", rowsChecksum(ChecksumAlgorithmCRC32C, compressed))
		r.Header.Set("Content-Encoding", "gzip,aws-chunked")
		got, err := readRowsTestPayload(t, r)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("expanded payload differs: got %d bytes, want %d", len(got), len(body))
		}
	})

	t.Run("not gzip", func(t *testing.T) {
		r := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "gzip")
		_, err := readRowsTestPayload(t, r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not valid gzip")
	})

	t.Run("trailing garbage", func(t *testing.T) {
		withGarbage := append(append([]byte{}, compressed...), "garbage"...)
		r := newRowsPutRequest(withGarbage, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "gzip")
		_, err := readRowsTestPayload(t, r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not valid gzip")
	})

	t.Run("truncated", func(t *testing.T) {
		truncated := compressed[:len(compressed)-4]
		r := newRowsPutRequest(truncated, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "gzip")
		_, err := readRowsTestPayload(t, r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not valid gzip")
	})
}

func TestRowsPayloadLimits(t *testing.T) {
	over := bytes.Repeat([]byte("a"), maxRowsPayloadBytes+1)
	exact := over[:maxRowsPayloadBytes]

	t.Run("received body at the limit", func(t *testing.T) {
		got, err := readRowsTestPayload(t, newRowsPutRequest(exact, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != maxRowsPayloadBytes {
			t.Fatalf("payload is %d bytes", len(got))
		}
	})

	t.Run("declared Content-Length over the limit", func(t *testing.T) {
		r := newRowsPutRequest(over, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		_, err := parseRowsPayloadHeaders(r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exceeds 50 MiB")
	})

	t.Run("received body over the limit with unknown length", func(t *testing.T) {
		r := newRowsPutRequest(over, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.ContentLength = -1
		_, err := readRowsTestPayload(t, r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exceeds 50 MiB")
	})

	t.Run("declared decoded length over the limit", func(t *testing.T) {
		r := newRowsChunkedRequest([]byte("x"), 1, "x-amz-checksum-crc32", rowsChecksum(ChecksumAlgorithmCRC32, []byte("x")))
		r.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(maxRowsPayloadBytes+1))
		_, err := parseRowsPayloadHeaders(r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exceeds 50 MiB")
	})

	t.Run("aws-chunked body over the limit", func(t *testing.T) {
		r := newRowsChunkedRequest(over, 1<<20, "x-amz-checksum-crc32", rowsChecksum(ChecksumAlgorithmCRC32, over))
		r.Header.Del("X-Amz-Decoded-Content-Length")
		_, err := readRowsTestPayload(t, r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exceeds 50 MiB")
	})

	t.Run("expanded body over the limit", func(t *testing.T) {
		compressed := gzipBytes(t, over)
		r := newRowsPutRequest(compressed, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "gzip")
		_, err := readRowsTestPayload(t, r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "expanded payload exceeds 50 MiB")
	})

	t.Run("expanded body at the limit", func(t *testing.T) {
		compressed := gzipBytes(t, exact)
		r := newRowsPutRequest(compressed, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "gzip")
		got, err := readRowsTestPayload(t, r)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != maxRowsPayloadBytes {
			t.Fatalf("expanded payload is %d bytes", len(got))
		}
	})
}

// A gzip stream that claims a huge size must not get a buffer that size: the
// expansion buffer only grows with the bytes actually produced.
func TestReadAtMostBoundsAllocation(t *testing.T) {
	data := bytes.Repeat([]byte("z"), 4096)
	got, err := readAtMost(bytes.NewReader(data), 1<<20, 1<<40)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("data differs")
	}
	if cap(got) > 1<<20+1 {
		t.Fatalf("buffer capacity %d exceeds the limit", cap(got))
	}
	got, err = readAtMost(bytes.NewReader(data), maxRowsPayloadBytes, maxRowsPayloadBytes)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("declared the most: %d bytes, %v", len(got), err)
	}
	if cap(got) > rowsFirstBufferBytes {
		t.Fatalf("a declared size got a %d byte buffer before its bytes arrived", cap(got))
	}
	big := bytes.Repeat([]byte("y"), 3*rowsFirstBufferBytes+7)
	if got, err := readAtMost(bytes.NewReader(big), maxRowsPayloadBytes, int64(len(big))); err != nil || !bytes.Equal(got, big) {
		t.Fatalf("a body past the first buffer: %d bytes, %v", len(got), err)
	}
	if _, err := readAtMost(bytes.NewReader(data), 4095, 0); !errors.Is(err, errRowsPayloadTooLarge) {
		t.Fatalf("err = %v, want errRowsPayloadTooLarge", err)
	}
	if got, err := readAtMost(bytes.NewReader(data), 4096, 0); err != nil || len(got) != 4096 {
		t.Fatalf("exactly the limit: %d bytes, %v", len(got), err)
	}
}

func TestRowsPayloadHeaderRefusals(t *testing.T) {
	body := []byte("{\"id\":1}\n")
	cases := []struct {
		name   string
		mutate func(r *http.Request)
		want   string
	}{
		{"missing payload format", func(r *http.Request) { r.Header.Del(rowsPayloadFormatHeader) }, "x-amz-payload-format is required"},
		{"unknown payload format", func(r *http.Request) { r.Header.Set(rowsPayloadFormatHeader, "CSV") }, "must be JSON or AVRO"},
		{"lowercase payload format", func(r *http.Request) { r.Header.Set(rowsPayloadFormatHeader, "json") }, "must be JSON or AVRO"},
		{"missing checksum", func(r *http.Request) {
			r.Header.Del(s3_constants.AmzChecksumCRC32)
			r.Header.Del(s3_constants.AmzSdkChecksumAlgorithm)
		}, "payload checksum is required"},
		{"algorithm without a value", func(r *http.Request) { r.Header.Del(s3_constants.AmzChecksumCRC32) }, "payload checksum is required"},
		{"two checksums", func(r *http.Request) {
			r.Header.Set(s3_constants.AmzChecksumSHA256, rowsChecksum(ChecksumAlgorithmSHA256, body))
		}, "exactly one payload checksum"},
		{"algorithm mismatch", func(r *http.Request) { r.Header.Set(s3_constants.AmzSdkChecksumAlgorithm, "SHA256") }, "does not match"},
		{"unknown algorithm", func(r *http.Request) { r.Header.Set(s3_constants.AmzSdkChecksumAlgorithm, "CRC16") }, "must be one of"},
		{"checksum not base64", func(r *http.Request) { r.Header.Set(s3_constants.AmzChecksumCRC32, "!!!") }, "not a base64"},
		{"checksum of the wrong size", func(r *http.Request) {
			r.Header.Set(s3_constants.AmzChecksumCRC32, rowsChecksum(ChecksumAlgorithmSHA256, body))
		}, "not a base64"},
		{"brotli", func(r *http.Request) { r.Header.Set("Content-Encoding", "br") }, "identity or gzip"},
		{"deflate", func(r *http.Request) { r.Header.Set("Content-Encoding", "deflate") }, "identity or gzip"},
		{"stacked gzip", func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip, gzip") }, "single gzip"},
		{"aws-chunked without streaming", func(r *http.Request) { r.Header.Set("Content-Encoding", "aws-chunked") }, "aws-chunked"},
		{"trailer without aws-chunked", func(r *http.Request) { r.Header.Set(s3_constants.AmzTrailer, "x-amz-checksum-crc32") }, "x-amz-trailer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
			tc.mutate(r)
			_, err := parseRowsPayloadHeaders(r)
			requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, tc.want)
		})
	}

	t.Run("identity encoding", func(t *testing.T) {
		r := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set("Content-Encoding", "identity")
		if _, err := parseRowsPayloadHeaders(r); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("AVRO", func(t *testing.T) {
		r := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
		r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatAvro)
		spec, err := parseRowsPayloadHeaders(r)
		if err != nil || spec.format != rowsPayloadFormatAvro {
			t.Fatalf("spec %+v, err %v", spec, err)
		}
	})

	t.Run("checksum in a header and a trailer", func(t *testing.T) {
		r := newRowsChunkedRequest(body, 4, "x-amz-checksum-crc32", rowsChecksum(ChecksumAlgorithmCRC32, body))
		r.Header.Set(s3_constants.AmzChecksumCRC32, rowsChecksum(ChecksumAlgorithmCRC32, body))
		_, err := parseRowsPayloadHeaders(r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exactly one payload checksum")
	})

	t.Run("trailer that names no checksum", func(t *testing.T) {
		r := newRowsChunkedRequest(body, 4, "x-amz-checksum-crc32", rowsChecksum(ChecksumAlgorithmCRC32, body))
		r.Header.Set(s3_constants.AmzTrailer, "x-amz-meta-foo")
		_, err := parseRowsPayloadHeaders(r)
		requireRowsError(t, err, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "x-amz-trailer")
	})

	t.Run("signed aws-chunked with a header checksum", func(t *testing.T) {
		sig := strings.Repeat("0", 64)
		wire := fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\n\r\n", len(body), sig, body, sig)
		r, _ := http.NewRequest(http.MethodPost, "http://localhost/tables/rows", strings.NewReader(wire))
		r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
		r.Header.Set("Content-Encoding", "aws-chunked")
		r.Header.Set("X-Amz-Content-Sha256", streamingContentSHA256)
		r.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(len(body)))
		r.Header.Set(s3_constants.AmzChecksumSHA1, rowsChecksum(ChecksumAlgorithmSHA1, body))
		spec, err := parseRowsPayloadHeaders(r)
		if err != nil {
			t.Fatal(err)
		}
		// Without credentials the chunk signatures are parsed, not verified.
		got, err := (&S3ApiServer{iam: &IdentityAccessManagement{}}).readRowsPayload(r, spec)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, body) {
			t.Fatalf("payload = %q", got)
		}
	})
}

// A put of unknown length is charged the most it may send, not one chunk.
func TestRowsRequestCharge(t *testing.T) {
	body := []byte("{\"id\":1}\n")
	declared := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
	if got := rowsRequestCharge(declared); got != int64(len(body)) {
		t.Fatalf("declared Content-Length: charge %d, want %d", got, len(body))
	}

	unknown := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
	unknown.ContentLength = -1
	if got := rowsRequestCharge(unknown); got != maxRowsPayloadBytes {
		t.Fatalf("unknown length: charge %d, want %d", got, maxRowsPayloadBytes)
	}

	chunked := newRowsChunkedRequest(body, 4, "x-amz-checksum-crc32", rowsChecksum(ChecksumAlgorithmCRC32, body))
	chunked.ContentLength = -1
	if got := rowsRequestCharge(chunked); got != int64(len(body)) {
		t.Fatalf("aws-chunked decoded length: charge %d, want %d", got, len(body))
	}
	chunked.Header.Del("X-Amz-Decoded-Content-Length")
	if got := rowsRequestCharge(chunked); got != maxRowsPayloadBytes {
		t.Fatalf("aws-chunked without a decoded length: charge %d, want %d", got, maxRowsPayloadBytes)
	}

	// The decoded length is only believed for an aws-chunked body.
	plain := newRowsPutRequest(body, "CRC32", s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32)
	plain.ContentLength = -1
	plain.Header.Set("X-Amz-Decoded-Content-Length", "1")
	if got := rowsRequestCharge(plain); got != maxRowsPayloadBytes {
		t.Fatalf("decoded length on a plain body: charge %d, want %d", got, maxRowsPayloadBytes)
	}
}
