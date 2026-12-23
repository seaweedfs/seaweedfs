package volume_server_http_test

import (
	"bytes"
	"context"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestWriteInvalidVidAndFidReturnBadRequest(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	client := framework.NewHTTPClient()

	invalidVidReq := newUploadRequest(t, clusterHarness.VolumeAdminURL()+"/invalid,12345678", []byte("x"))
	invalidVidResp := framework.DoRequest(t, client, invalidVidReq)
	_ = framework.ReadAllAndClose(t, invalidVidResp)
	if invalidVidResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("write with invalid vid expected 400, got %d", invalidVidResp.StatusCode)
	}

	invalidFidReq := newUploadRequest(t, clusterHarness.VolumeAdminURL()+"/1,bad", []byte("x"))
	invalidFidResp := framework.DoRequest(t, client, invalidFidReq)
	_ = framework.ReadAllAndClose(t, invalidFidResp)
	if invalidFidResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("write with invalid fid expected 400, got %d", invalidFidResp.StatusCode)
	}
}

func TestWriteMalformedMultipartAndMD5Mismatch(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(98)
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	client := framework.NewHTTPClient()
	fid := framework.NewFileID(volumeID, 772001, 0x1A2B3C4D)

	malformedMultipartReq, err := http.NewRequest(http.MethodPost, clusterHarness.VolumeAdminURL()+"/"+fid, strings.NewReader("not-a-valid-multipart-body"))
	if err != nil {
		t.Fatalf("create malformed multipart request: %v", err)
	}
	malformedMultipartReq.Header.Set("Content-Type", "multipart/form-data")
	malformedMultipartResp := framework.DoRequest(t, client, malformedMultipartReq)
	malformedMultipartBody := framework.ReadAllAndClose(t, malformedMultipartResp)
	if malformedMultipartResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed multipart write expected 400, got %d", malformedMultipartResp.StatusCode)
	}
	if !strings.Contains(strings.ToLower(string(malformedMultipartBody)), "boundary") {
		t.Fatalf("malformed multipart response should mention boundary parse failure, got %q", string(malformedMultipartBody))
	}

	md5MismatchReq := newUploadRequest(t, clusterHarness.VolumeAdminURL()+"/"+fid, []byte("content-md5-mismatch-body"))
	md5MismatchReq.Header.Set("Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA==")
	md5MismatchResp := framework.DoRequest(t, client, md5MismatchReq)
	md5MismatchBody := framework.ReadAllAndClose(t, md5MismatchResp)
	if md5MismatchResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("content-md5 mismatch write expected 400, got %d", md5MismatchResp.StatusCode)
	}
	if !strings.Contains(string(md5MismatchBody), "Content-MD5") {
		t.Fatalf("content-md5 mismatch response should mention Content-MD5, got %q", string(md5MismatchBody))
	}

	// A matching CRC32C covers the same bytes, so the Content-MD5 is kept as sent.
	crc32cReq := newUploadRequest(t, clusterHarness.VolumeAdminURL()+"/"+fid, []byte("content-md5-mismatch-body"))
	crc32cReq.Header.Set("Content-MD5", "AAAAAAAAAAAAAAAAAAAAAA==")
	crc32cReq.Header.Set(needle.ContentCrc32cHeader, needle.ContentCrc32c([]byte("content-md5-mismatch-body")))
	crc32cResp := framework.DoRequest(t, client, crc32cReq)
	crc32cBody := framework.ReadAllAndClose(t, crc32cResp)
	if crc32cResp.StatusCode != http.StatusCreated {
		t.Fatalf("content-md5 mismatch write with a matching crc32c expected 201, got %d: %s", crc32cResp.StatusCode, crc32cBody)
	}
	if !strings.Contains(string(crc32cBody), `"contentMd5":"AAAAAAAAAAAAAAAAAAAAAA=="`) {
		t.Fatalf("upload result should carry the client's Content-MD5, got %s", crc32cBody)
	}
}

// TestWriteMD5MismatchKeptUncheckedUnderStrictFIPS checks that in strict FIPS
// mode (GODEBUG=fips140=only for Go, fips.mode strict for Rust), where no MD5
// may be computed, an upload whose Content-MD5 does not match its body is
// stored with the client's value instead of refused. The master and volume
// server inherit the environment set here; this test process keeps the mode it
// started with.
func TestWriteMD5MismatchKeptUncheckedUnderStrictFIPS(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	t.Setenv("GODEBUG", "fips140=only")
	t.Setenv("WEED_FIPS_MODE", "strict")

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(97)
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	client := framework.NewHTTPClient()
	url := clusterHarness.VolumeAdminURL() + "/" + framework.NewFileID(volumeID, 772101, 0x1A2B3C4D)
	payload := []byte("content-md5-unchecked-body")
	const wrongMD5 = "AAAAAAAAAAAAAAAAAAAAAA=="

	uploadReq := newUploadRequest(t, url, payload)
	uploadReq.Header.Set("Content-MD5", wrongMD5)
	uploadResp := framework.DoRequest(t, client, uploadReq)
	uploadBody := framework.ReadAllAndClose(t, uploadResp)
	if uploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("content-md5 mismatch write under strict FIPS mode expected 201, got %d: %s", uploadResp.StatusCode, uploadBody)
	}
	if !strings.Contains(string(uploadBody), `"contentMd5":"`+wrongMD5+`"`) {
		t.Fatalf("upload result should carry the client's Content-MD5 %s, got %s", wrongMD5, uploadBody)
	}

	readReq, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("create read request: %v", err)
	}
	readResp := framework.DoRequest(t, client, readReq)
	readBody := framework.ReadAllAndClose(t, readResp)
	if readResp.StatusCode != http.StatusOK || !bytes.Equal(readBody, payload) {
		t.Fatalf("read back expected 200 with the payload, got %d: %q", readResp.StatusCode, readBody)
	}
}

func TestWriteReadOnlyReportsConflictAndSafeRefusal(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	cluster := framework.StartVolumeCluster(t, matrix.P1())
	conn, volume := framework.DialVolumeServer(t, cluster.VolumeGRPCAddress())
	defer conn.Close()
	const volumeID = uint32(99)
	framework.AllocateVolume(t, volume, volumeID, "")
	client := framework.NewHTTPClient()
	fid := framework.NewFileID(volumeID, 773001, 0x1A2B3C4D)
	payload := []byte("existing bytes must survive a refused overwrite")
	response := framework.DoRequest(t, client, newUploadRequest(t, cluster.VolumeAdminURL()+"/"+fid, payload))
	body := framework.ReadAllAndClose(t, response)
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("initial upload: %d %s", response.StatusCode, body)
	}
	if _, err := volume.VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: volumeID}); err != nil {
		t.Fatal(err)
	}
	dat := filepath.Join(cluster.BaseDir(), "volume", "99.dat")
	before, err := os.Stat(dat)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"", "?fsync=true", "?fsync=%74rue", "?type=replicate", "?type=%72eplicate", "?%74ype=replicate", "multipart:first", "multipart:last"} {
		t.Run(query, func(t *testing.T) {
			request := newUploadRequest(t, cluster.VolumeAdminURL()+"/"+fid+query, []byte("refused replacement"))
			if strings.HasPrefix(query, "multipart:") {
				var multipartBody bytes.Buffer
				writer := multipart.NewWriter(&multipartBody)
				if query == "multipart:first" {
					if err := writer.WriteField("type", "replicate"); err != nil {
						t.Fatal(err)
					}
				}
				file, err := writer.CreateFormFile("file", "data.bin")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.Write([]byte("refused replacement")); err != nil {
					t.Fatal(err)
				}
				if query == "multipart:last" {
					if err := writer.WriteField("type", "replicate"); err != nil {
						t.Fatal(err)
					}
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				request, err = http.NewRequest(http.MethodPost, cluster.VolumeAdminURL()+"/"+fid, &multipartBody)
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("Content-Type", writer.FormDataContentType())
			}
			response := framework.DoRequest(t, client, request)
			body := framework.ReadAllAndClose(t, response)
			if response.StatusCode != http.StatusConflict {
				t.Fatalf("read-only upload: %d %s", response.StatusCode, body)
			}
			want := ""
			if query == "" {
				want = "refused-before-append"
			}
			if got := response.Header.Get("X-Seaweed-Write-Outcome"); got != want {
				t.Fatalf("write outcome: %q, want %q", got, want)
			}
		})
	}
	after, err := os.Stat(dat)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("refused write grew .dat from %d to %d", before.Size(), after.Size())
	}
	response = framework.DoRequest(t, client, mustNewRequest(t, http.MethodGet, cluster.VolumeAdminURL()+"/"+fid))
	body = framework.ReadAllAndClose(t, response)
	if response.StatusCode != http.StatusOK || !bytes.Equal(body, payload) {
		t.Fatalf("existing data changed: %d %q", response.StatusCode, body)
	}
	if _, err := volume.VolumeMarkWritable(context.Background(), &volume_server_pb.VolumeMarkWritableRequest{VolumeId: volumeID}); err != nil {
		t.Fatal(err)
	}
	response = framework.DoRequest(t, client, newUploadRequest(t, cluster.VolumeAdminURL()+"/"+fid, []byte("writable again")))
	body = framework.ReadAllAndClose(t, response)
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("unsealed upload: %d %s", response.StatusCode, body)
	}
	if got := response.Header.Get("X-Seaweed-Write-Outcome"); got != "" {
		t.Fatalf("successful write marked refused: %q", got)
	}
}
