package volume_server_http_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// TestUploadQueueTimeRefusesAndMarksTheReplica runs two volume servers with a
// -concurrentUploadLimitMB far above what the test uploads. Node 1 holds a
// large upload open while two small ones finish more than a measuring window
// apart, so it measures a rate of a few bytes a second with megabytes held: far
// more than it finishes in 10 s. A client write to it is refused at once. A
// primary's forward to it is not refused, and its answer says how far beyond
// those 10 s node 1 is; the primary then refuses client writes for the volume
// they share before appending anything.
func TestUploadQueueTimeRefusesAndMarksTheReplica(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	profile := matrix.P1()
	profile.ConcurrentUploadLimitMB = 64
	clusterHarness := framework.StartDualVolumeCluster(t, profile)

	conn0, grpc0 := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress(0))
	defer conn0.Close()
	conn1, grpc1 := framework.DialVolumeServer(t, clusterHarness.VolumeGRPCAddress(1))
	defer conn1.Close()

	const localVolume = uint32(121)      // on node 1 only
	const replicatedVolume = uint32(122) // on both nodes
	framework.AllocateVolume(t, grpc1, localVolume, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	allocate := &volume_server_pb.AllocateVolumeRequest{
		VolumeId:    replicatedVolume,
		Replication: "001",
		Version:     uint32(needle.GetCurrentVersion()),
	}
	if _, err := grpc0.AllocateVolume(ctx, allocate); err != nil {
		t.Fatalf("allocate replicated volume on node0: %v", err)
	}
	if _, err := grpc1.AllocateVolume(ctx, allocate); err != nil {
		t.Fatalf("allocate replicated volume on node1: %v", err)
	}
	client := framework.NewHTTPClient()
	if !framework.WaitForMasterReplicaCount(t, client, clusterHarness.MasterURL(), replicatedVolume, 2, 10*time.Second) {
		t.Fatalf("master did not report 2 replica locations for volume %d", replicatedVolume)
	}

	// The upload node 1 holds all along, so every window it measures has a
	// backlog. It asks for 100-continue, so its body is sent only once node 1
	// reads it, which it does after admitting it: the first read of the body
	// says node 1 holds it.
	const heldSize = 4 * 1024 * 1024
	unblock := make(chan struct{})
	heldDone := make(chan error, 1)
	held := make(chan struct{})
	go func() {
		req, err := http.NewRequest(http.MethodPost, clusterHarness.VolumeAdminURL(1)+"/"+framework.NewFileID(localVolume, 890001, 0x1F2E3D4C), &firstReadSignal{
			Reader: &pausableReader{
				remaining:  heldSize,
				pauseAfter: 1,
				unblock:    unblock,
			},
			first: held,
		})
		if err != nil {
			heldDone <- err
			return
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Expect", "100-continue")
		req.ContentLength = heldSize
		transport := &http.Transport{ExpectContinueTimeout: time.Minute}
		defer transport.CloseIdleConnections()
		resp, err := (&http.Client{Transport: transport}).Do(req)
		if resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
		heldDone <- err
	}()
	defer func() {
		close(unblock)
		select {
		case <-heldDone:
		case <-time.After(10 * time.Second):
			t.Errorf("timed out waiting for the held upload to finish")
		}
	}()
	select {
	case <-held:
	case err := <-heldDone:
		heldDone <- err
		t.Fatalf("held upload ended before node 1 read its body: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatalf("node 1 did not read the held upload's body within 10s")
	}

	upload := func(node int, fid string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, clusterHarness.VolumeAdminURL(node)+"/"+fid, bytes.NewReader([]byte("queued bytes")))
		if err != nil {
			t.Fatalf("create upload request: %v", err)
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		return framework.DoRequest(t, client, req)
	}
	expectStatus := func(resp *http.Response, want int, what string) string {
		t.Helper()
		body := framework.ReadAllAndClose(t, resp)
		if resp.StatusCode != want {
			t.Fatalf("%s: status %d, want %d: %s", what, resp.StatusCode, want, body)
		}
		return string(body)
	}

	// Two small uploads finishing more than a window (2 s) apart give node 1
	// its rate.
	expectStatus(upload(1, framework.NewFileID(localVolume, 890002, 0x1F2E3D4C)), http.StatusCreated, "first measured upload")
	time.Sleep(2100 * time.Millisecond)
	expectStatus(upload(1, framework.NewFileID(localVolume, 890003, 0x1F2E3D4C)), http.StatusCreated, "second measured upload")

	// A client write would finish far beyond the limit, longer than any
	// wait: refused at once, with the longest Retry-After.
	started := time.Now()
	refused := upload(1, framework.NewFileID(localVolume, 890004, 0x1F2E3D4C))
	body := expectStatus(refused, http.StatusServiceUnavailable, "client write to the server behind")
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("refusal took %v, want it at once", elapsed)
	}
	if got := refused.Header.Get("Retry-After"); got != "30" {
		t.Errorf("Retry-After = %q, want 30", got)
	}
	if !strings.Contains(body, "beyond 10s") {
		t.Errorf("refusal body %q does not say the uploads held take too long", body)
	}

	// Node 0 forwards to node 1, which takes the forward and reports how far
	// behind it is.
	forwarded := framework.NewFileID(replicatedVolume, 890005, 0x1F2E3D4C)
	expectStatus(upload(0, forwarded), http.StatusCreated, "write forwarded to the server behind")
	expectStatus(framework.ReadBytes(t, client, clusterHarness.VolumeAdminURL(1), forwarded), http.StatusOK, "forwarded write on node 1")

	// The next client write for that volume is refused before anything is
	// appended.
	notWritten := framework.NewFileID(replicatedVolume, 890006, 0x1F2E3D4C)
	refused = upload(0, notWritten)
	body = expectStatus(refused, http.StatusServiceUnavailable, "write for a volume whose replica is behind")
	if got := refused.Header.Get("X-Seaweed-Write-Outcome"); got != "refused-before-append" {
		t.Errorf("X-Seaweed-Write-Outcome = %q, want refused-before-append", got)
	}
	if got := refused.Header.Get("Retry-After"); got != "30" {
		t.Errorf("Retry-After = %q, want 30", got)
	}
	if !strings.Contains(body, "behind") {
		t.Errorf("refusal body %q does not say the replica is behind", body)
	}
	for node := 0; node < 2; node++ {
		expectStatus(framework.ReadBytes(t, client, clusterHarness.VolumeAdminURL(node), notWritten), http.StatusNotFound, "refused write")
	}
}

// firstReadSignal closes first when the body is first read. With
// Expect: 100-continue the client sends the body only once the server reads
// it.
type firstReadSignal struct {
	io.Reader
	once  sync.Once
	first chan struct{}
}

func (r *firstReadSignal) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.first) })
	return r.Reader.Read(p)
}
