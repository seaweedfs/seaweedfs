package volume_server_http_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

func TestVolumeStatusReportsClientReads(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const volumeID = uint32(97)
	const needleKey = uint64(771234)
	const cookie = uint32(0x1234ABCD)
	allocatedAfter := time.Now().Unix()
	framework.AllocateVolume(t, grpcClient, volumeID, "")

	status := func() *volume_server_pb.VolumeStatusResponse {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
		if err != nil {
			t.Fatalf("VolumeStatus: %v", err)
		}
		return resp
	}

	s := status()
	since := s.GetReadsCountedSinceSecond()
	if now := time.Now().Unix(); since < allocatedAfter || since > now {
		t.Fatalf("reads counted since %d, want the allocation time in [%d, %d]", since, allocatedAfter, now)
	}
	if s.GetLastReadAtSecond() != 0 {
		t.Fatalf("last read of a new volume = %d, want 0", s.GetLastReadAtSecond())
	}

	client := framework.NewHTTPClient()
	adminURL := clusterHarness.VolumeAdminURL()
	fid := framework.NewFileID(volumeID, needleKey, cookie)
	payload := "read-stats-payload"
	upload := framework.UploadBytes(t, client, adminURL, fid, []byte(payload))
	_ = framework.ReadAllAndClose(t, upload)
	if upload.StatusCode != http.StatusCreated {
		t.Fatalf("upload expected 201, got %d", upload.StatusCode)
	}

	// None of these reads the needle for a client.
	head := framework.DoRequest(t, client, mustNewRequest(t, http.MethodHead, adminURL+"/"+fid))
	_ = framework.ReadAllAndClose(t, head)
	if head.StatusCode != http.StatusOK {
		t.Fatalf("HEAD expected 200, got %d", head.StatusCode)
	}
	wrongCookie := framework.ReadBytes(t, client, adminURL, framework.NewFileID(volumeID, needleKey, cookie+1))
	_ = framework.ReadAllAndClose(t, wrongCookie)
	if wrongCookie.StatusCode != http.StatusNotFound {
		t.Fatalf("GET with a wrong cookie expected 404, got %d", wrongCookie.StatusCode)
	}
	missing := framework.ReadBytes(t, client, adminURL, framework.NewFileID(volumeID, needleKey+1, cookie))
	_ = framework.ReadAllAndClose(t, missing)
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("GET of a missing needle expected 404, got %d", missing.StatusCode)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, err := grpcClient.VolumeNeedleStatus(ctx, &volume_server_pb.VolumeNeedleStatusRequest{VolumeId: volumeID, NeedleId: needleKey})
	cancel()
	if err != nil {
		t.Fatalf("VolumeNeedleStatus: %v", err)
	}
	if last := status().GetLastReadAtSecond(); last != 0 {
		t.Fatalf("last read after a write, a HEAD, two 404s and a needle status = %d, want 0", last)
	}

	read := framework.ReadBytes(t, client, adminURL, fid)
	body := framework.ReadAllAndClose(t, read)
	if read.StatusCode != http.StatusOK || string(body) != payload {
		t.Fatalf("GET expected 200 %q, got %d %q", payload, read.StatusCode, string(body))
	}
	s = status()
	firstRead := s.GetLastReadAtSecond()
	if now := time.Now().Unix(); firstRead < since || firstRead > now {
		t.Fatalf("last read after a GET = %d, want in [%d, %d]", firstRead, since, now)
	}
	if s.GetReadsCountedSinceSecond() != since {
		t.Fatalf("reads counted since moved from %d to %d", since, s.GetReadsCountedSinceSecond())
	}

	// A conditional GET answered 304 is a read too: the client asked for the
	// data and holds it.
	time.Sleep(time.Until(time.Unix(firstRead+1, 0)) + 50*time.Millisecond)
	conditional := mustNewRequest(t, http.MethodGet, adminURL+"/"+fid)
	conditional.Header.Set("If-None-Match", read.Header.Get("ETag"))
	notModified := framework.DoRequest(t, client, conditional)
	_ = framework.ReadAllAndClose(t, notModified)
	if notModified.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional GET expected 304, got %d", notModified.StatusCode)
	}
	if last := status().GetLastReadAtSecond(); last <= firstRead {
		t.Fatalf("last read after a 304 = %d, want after %d", last, firstRead)
	}
}

// A GET of a chunk manifest reads its chunks too, and each counts on the volume
// that holds it, also when that volume is on the same server.
func TestManifestReadCountsTheChunkVolume(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	clusterHarness := framework.StartVolumeCluster(t, matrix.P1())
	conn, grpcClient := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress())
	defer conn.Close()

	const manifestVolumeID, chunkVolumeID = uint32(98), uint32(99)
	framework.AllocateVolume(t, grpcClient, manifestVolumeID, "")
	framework.AllocateVolume(t, grpcClient, chunkVolumeID, "")
	lastRead := func(volumeID uint32) int64 {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := grpcClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeID})
		if err != nil {
			t.Fatalf("VolumeStatus %d: %v", volumeID, err)
		}
		return resp.GetLastReadAtSecond()
	}

	client := framework.NewHTTPClient()
	adminURL := clusterHarness.VolumeAdminURL()
	chunkFID := framework.NewFileID(chunkVolumeID, 772101, 0x11223344)
	chunkPayload := []byte("read-stats-manifest-chunk")
	chunkUpload := framework.UploadBytes(t, client, adminURL, chunkFID, chunkPayload)
	_ = framework.ReadAllAndClose(t, chunkUpload)
	if chunkUpload.StatusCode != http.StatusCreated {
		t.Fatalf("chunk upload expected 201, got %d", chunkUpload.StatusCode)
	}
	manifestBytes, err := json.Marshal(&operation.ChunkManifest{
		Name:   "manifest.bin",
		Mime:   "application/octet-stream",
		Size:   int64(len(chunkPayload)),
		Chunks: []*operation.ChunkInfo{{Fid: chunkFID, Offset: 0, Size: int64(len(chunkPayload))}},
	})
	if err != nil {
		t.Fatalf("marshal chunk manifest: %v", err)
	}
	manifestFID := framework.NewFileID(manifestVolumeID, 772102, 0x55667788)
	manifestUpload, err := http.NewRequest(http.MethodPost, adminURL+"/"+manifestFID+"?cm=true", bytes.NewReader(manifestBytes))
	if err != nil {
		t.Fatalf("create manifest upload request: %v", err)
	}
	manifestUpload.Header.Set("Content-Type", "application/json")
	manifestUploadResp := framework.DoRequest(t, client, manifestUpload)
	_ = framework.ReadAllAndClose(t, manifestUploadResp)
	if manifestUploadResp.StatusCode != http.StatusCreated {
		t.Fatalf("manifest upload expected 201, got %d", manifestUploadResp.StatusCode)
	}
	// The manifest's chunks are looked up on the master, which learns about a
	// hand-allocated volume from a heartbeat.
	if !framework.WaitForMasterReplicaCount(t, client, clusterHarness.MasterURL(), chunkVolumeID, 1, 10*time.Second) {
		t.Fatalf("master did not report volume %d within deadline", chunkVolumeID)
	}
	if last := lastRead(chunkVolumeID); last != 0 {
		t.Fatalf("last read of the chunk volume before any read = %d, want 0", last)
	}

	read := framework.ReadBytes(t, client, adminURL, manifestFID)
	body := framework.ReadAllAndClose(t, read)
	if read.StatusCode != http.StatusOK || string(body) != string(chunkPayload) {
		t.Fatalf("manifest GET expected 200 %q, got %d %q", chunkPayload, read.StatusCode, body)
	}
	if lastRead(manifestVolumeID) == 0 {
		t.Fatalf("manifest volume %d shows no read after a GET of its manifest", manifestVolumeID)
	}
	if lastRead(chunkVolumeID) == 0 {
		t.Fatalf("chunk volume %d shows no read after a GET of a manifest that reads it", chunkVolumeID)
	}
}
