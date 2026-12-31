package volume_server_merge_test

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/framework"
	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

const testCookie = uint32(0x5EA3EED5)

// replicatedVolume is a volume with replicas on servers 0 and 1 of a three
// server cluster. volume.merge uses server 2 for its temporary copy.
type replicatedVolume struct {
	id         uint32
	cluster    *framework.MultiVolumeCluster
	grpc       []volume_server_pb.VolumeServerClient
	httpClient *http.Client
}

func newReplicatedVolume(t *testing.T, volumeID uint32) *replicatedVolume {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	v := &replicatedVolume{
		id:         volumeID,
		cluster:    framework.StartTripleVolumeCluster(t, matrix.P1()),
		httpClient: framework.NewHTTPClient(),
	}
	for i := 0; i < 3; i++ {
		conn, client := framework.DialVolumeServer(t, v.cluster.VolumeGRPCAddress(i))
		t.Cleanup(func() { conn.Close() })
		v.grpc = append(v.grpc, client)
	}
	for i := 0; i < 2; i++ {
		framework.AllocateVolume(t, v.grpc[i], volumeID, "")
	}
	if !framework.WaitForMasterReplicaCount(t, v.httpClient, v.cluster.MasterURL(), volumeID, 2, 10*time.Second) {
		t.Fatalf("master did not learn both replicas of volume %d", volumeID)
	}
	return v
}

// url addresses one replica only: type=replicate keeps a delete, and
// proxied=true a read, from reaching the other one.
func (v *replicatedVolume) url(server int, key uint64) string {
	return fmt.Sprintf("%s/%s?type=replicate&proxied=true", v.cluster.VolumeAdminURL(server), framework.NewFileID(v.id, key, testCookie))
}

func (v *replicatedVolume) write(t *testing.T, server int, key uint64, content string) {
	t.Helper()
	fid := framework.NewFileID(v.id, key, testCookie) + "?type=replicate"
	resp := framework.UploadBytes(t, v.httpClient, v.cluster.VolumeAdminURL(server), fid, []byte(content))
	body := framework.ReadAllAndClose(t, resp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("write key %d on server %d: status %d: %s", key, server, resp.StatusCode, body)
	}
}

func (v *replicatedVolume) writeAll(t *testing.T, key uint64, content string) {
	t.Helper()
	for server := 0; server < 2; server++ {
		v.write(t, server, key, content)
	}
}

func (v *replicatedVolume) delete(t *testing.T, server int, key uint64) {
	t.Helper()
	req, err := http.NewRequest(http.MethodDelete, v.url(server, key), nil)
	if err != nil {
		t.Fatalf("build delete request: %v", err)
	}
	resp := framework.DoRequest(t, v.httpClient, req)
	body := framework.ReadAllAndClose(t, resp)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("delete key %d on server %d: status %d: %s", key, server, resp.StatusCode, body)
	}
}

// expect checks what one server returns for a key; an empty want means the key
// must not be found.
func (v *replicatedVolume) expect(t *testing.T, server int, key uint64, want string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, v.url(server, key), nil)
	if err != nil {
		t.Fatalf("build read request: %v", err)
	}
	resp := framework.DoRequest(t, v.httpClient, req)
	body := string(framework.ReadAllAndClose(t, resp))
	if want == "" {
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("key %d on server %d: got status %d %q, want 404", key, server, resp.StatusCode, body)
		}
		return
	}
	if resp.StatusCode != http.StatusOK || body != want {
		t.Errorf("key %d on server %d: got status %d %q, want %q", key, server, resp.StatusCode, body, want)
	}
}

func (v *replicatedVolume) expectAll(t *testing.T, key uint64, want string) {
	t.Helper()
	for server := 0; server < 2; server++ {
		v.expect(t, server, key, want)
	}
}

func (v *replicatedVolume) markReadonly(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for server := 0; server < 2; server++ {
		if _, err := v.grpc[server].VolumeMarkReadonly(ctx, &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: v.id}); err != nil {
			t.Fatalf("mark volume %d readonly on server %d: %v", v.id, server, err)
		}
	}
	v.expectReadonly(t, true)
}

func (v *replicatedVolume) expectReadonly(t *testing.T, want bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for server := 0; server < 2; server++ {
		status, err := v.grpc[server].VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: v.id})
		if err != nil {
			t.Fatalf("status of volume %d on server %d: %v", v.id, server, err)
		}
		if status.GetIsReadOnly() != want {
			t.Errorf("volume %d on server %d: readonly = %v, want %v", v.id, server, status.GetIsReadOnly(), want)
		}
	}
}

func (v *replicatedVolume) expectNoTemporaryCopy(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := v.grpc[2].VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: v.id})
	if err == nil || !strings.Contains(err.Error(), "not found volume") {
		t.Errorf("temporary copy of volume %d on server 2: got %v, want not found", v.id, err)
	}
}

func (v *replicatedVolume) runMerge(t *testing.T) (string, error) {
	t.Helper()
	weedBinary, err := framework.FindOrBuildWeedBinary()
	if err != nil {
		t.Fatalf("find weed binary: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, weedBinary, "shell", "-master="+v.cluster.MasterAddress())
	cmd.Stdin = strings.NewReader(fmt.Sprintf("lock\nvolume.merge -volumeId %d\nunlock\nexit\n", v.id))
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("volume.merge did not finish: %v\n%s", ctx.Err(), output)
	}
	return string(output), err
}

func (v *replicatedVolume) merge(t *testing.T) {
	t.Helper()
	output, err := v.runMerge(t)
	if err != nil {
		t.Fatalf("volume.merge: %v\n%s", err, output)
	}
	if !strings.Contains(output, fmt.Sprintf("merged volume %d from 2 replicas", v.id)) {
		t.Fatalf("no success message from volume.merge:\n%s", output)
	}
	v.expectNoTemporaryCopy(t)
}

func TestVolumeMergeBasic(t *testing.T) {
	v := newReplicatedVolume(t, 100)
	v.writeAll(t, 1, "same on both")

	v.merge(t)

	v.expectAll(t, 1, "same on both")
}

// Writable replicas are frozen for the merge and accept writes again after it.
func TestVolumeMergeReadonly(t *testing.T) {
	v := newReplicatedVolume(t, 101)
	v.writeAll(t, 1, "before")
	v.expectReadonly(t, false)

	v.merge(t)

	v.expectReadonly(t, false)
	v.writeAll(t, 2, "after")
	v.expectAll(t, 1, "before")
	v.expectAll(t, 2, "after")
}

// Replicas that were readonly without persisting it are writable once rebuilt.
func TestVolumeMergeRestore(t *testing.T) {
	v := newReplicatedVolume(t, 102)
	v.writeAll(t, 1, "content")
	v.markReadonly(t)

	v.merge(t)

	v.expectReadonly(t, false)
	v.expectAll(t, 1, "content")
}

// An overwrite and a delete both replicas have survive the merge.
func TestVolumeMergeTailNeedles(t *testing.T) {
	v := newReplicatedVolume(t, 200)
	const keys = 50
	for key := uint64(1); key <= keys; key++ {
		v.writeAll(t, key, fmt.Sprintf("needle %d", key))
	}
	v.writeAll(t, 1, "overwritten")
	for server := 0; server < 2; server++ {
		v.delete(t, server, 2)
	}

	v.merge(t)

	v.expectAll(t, 1, "overwritten")
	v.expectAll(t, 2, "")
	for key := uint64(3); key <= keys; key++ {
		v.expectAll(t, key, fmt.Sprintf("needle %d", key))
	}
}

// Each replica misses changes the other one has.
func TestVolumeMergeDivergentReplicas(t *testing.T) {
	v := newReplicatedVolume(t, 201)
	v.writeAll(t, 1, "same on both")
	v.writeAll(t, 2, "old")
	v.writeAll(t, 3, "deleted on server 0")
	v.write(t, 0, 4, "only on server 0")
	v.write(t, 1, 5, "only on server 1")
	v.write(t, 0, 2, "new")
	v.delete(t, 0, 3)

	v.expect(t, 1, 2, "old")
	v.expect(t, 1, 3, "deleted on server 0")
	v.expect(t, 1, 4, "")
	v.expect(t, 0, 5, "")

	v.merge(t)

	v.expectAll(t, 1, "same on both")
	v.expectAll(t, 2, "new")
	v.expectAll(t, 3, "")
	v.expectAll(t, 4, "only on server 0")
	v.expectAll(t, 5, "only on server 1")
}

// An empty merged copy never replaces the replicas.
func TestVolumeMergeEmptyReplicas(t *testing.T) {
	v := newReplicatedVolume(t, 202)

	output, err := v.runMerge(t)
	if err == nil {
		t.Fatalf("volume.merge accepted empty replicas:\n%s", output)
	}
	if !strings.Contains(output, fmt.Sprintf("merged volume %d is empty; keeping original replicas", v.id)) {
		t.Fatalf("unexpected volume.merge output:\n%s", output)
	}

	v.expectNoTemporaryCopy(t)
	v.expectReadonly(t, false)
	v.writeAll(t, 1, "still writable")
	v.expectAll(t, 1, "still writable")
}
