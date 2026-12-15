package volume_server_http_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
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
