package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"testing"
)

// Manual run 3: an intentionally deleting/deleted old volume must not
// manufacture a failure when checking the remaining healthy volume.
func TestClusterCheckDoesNotProbeDeletingOrDeletedVolumes(t *testing.T) {
	for _, state := range []string{"deleting", "deleted"} {
		for _, local := range []bool{false, true} {
			o := &inspectionObservation{volumes: []inspectedVolume{
				{evidence: ops.VolumeEvidence{VolumeID: "kept", Status: ops.ObservationStatusOK}, local: true},
				{evidence: ops.VolumeEvidence{VolumeID: "gone", Status: state}, local: true},
			}}
			calls := 0
			f := o.each(local, func(v inspectedVolume) checkFinding {
				calls++
				if v.evidence.VolumeID == "gone" {
					return checkFinding{Status: "FAIL", Finding: "deleted holder has no lease or status endpoint"}
				}
				return checkFinding{Status: "ok", Finding: "healthy"}
			})
			if f.Status == "FAIL" || calls != 1 || !strings.Contains(f.Finding, "gone: "+state) {
				t.Fatalf("state=%s local=%v calls=%d result=%+v", state, local, calls, f)
			}
		}
	}
}

// Exercise runShell -> master collection -> lease/status collection, not only each.
type deletingCollectionServer struct {
	inspectionControlServer
	mu     sync.Mutex
	leases map[string]int
}

func (s *deletingCollectionServer) GetClusterStatus(ctx context.Context, q *control.GetClusterStatusRequest) (*control.ClusterStatusResponse, error) {
	r, err := s.inspectionControlServer.GetClusterStatus(ctx, q)
	live := r.Volumes[0]
	r.Volumes = nil
	for _, state := range []string{ops.ObservationStatusDeleting, ops.ObservationStatusDeleted} {
		v := proto.Clone(live).(*control.VolumeEvidence)
		v.VolumeId, v.Status = state, state
		r.Volumes = append(r.Volumes, v)
	}
	r.Volumes = append(r.Volumes, live) // retired entries must not starve this last live entry
	return r, err
}
func (s *deletingCollectionServer) QueryWorkspace(ctx context.Context, q *control.WorkspaceVolume) (*control.WorkspaceStatus, error) {
	s.mu.Lock()
	s.leases[q.VolumeId]++
	s.mu.Unlock()
	return s.inspectionControlServer.QueryWorkspace(ctx, q)
}
func TestClusterCheckCollectionSkipsDeletedRPCsAndKeepsLiveFailures(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	backend := &deletingCollectionServer{leases: map[string]int{}}
	srv := grpc.NewServer()
	control.RegisterClusterEvidenceServiceServer(srv, backend)
	control.RegisterWorkspaceServiceServer(srv, backend)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()
	var mu sync.Mutex
	requests := map[string]int{}
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("volume")
		mu.Lock()
		requests[id]++
		mu.Unlock()
		if r.URL.Path == "/status" {
			_ = json.NewEncoder(w).Encode(map[string]any{"VolumeID": id, "ReplicaID": "r2", "Epoch": 2, "FrontendPrimaryReady": false, "Version": "test-rev"})
			return
		}
		http.Error(w, "live durable read failed", http.StatusInternalServerError)
	}))
	defer holder.Close()
	var out, errs bytes.Buffer
	exit := runShell([]string{"-master", ln.Addr().String(), "-server-id", "host-b", "-status-addr", holder.URL, "-c", "cluster.check -o json"}, strings.NewReader(""), &out, &errs)
	rows := requireInspectionOutput(t, out.Bytes())
	if exit != 1 {
		t.Fatalf("live failure suppressed: exit=%d output=%s stderr=%s", exit, &out, &errs)
	}
	if row := rows["volume.frontend"]; row.Status != "FAIL" || !strings.Contains(row.Finding, "v1:") {
		t.Fatalf("live frontend failure lost: %+v", row)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{"deleting", "deleted"} {
		if backend.leases[id] != 0 || requests[id] != 0 {
			t.Fatalf("%s lease=%d HTTP=%d", id, backend.leases[id], requests[id])
		}
	}
	if backend.leases["v1"] != 1 || requests["v1"] != 2 {
		t.Fatalf("live collection missing: lease=%v HTTP=%v", backend.leases, requests)
	}
}

func TestClusterCheckKnownExcludesDeletingRecords(t *testing.T) {
	for _, state := range []string{ops.ObservationStatusDeleting, ops.ObservationStatusDeleted} {
		for _, requested := range []string{"", "gone"} {
			o := &inspectionObservation{requested: requested, volumes: []inspectedVolume{{evidence: ops.VolumeEvidence{VolumeID: "gone", Status: state}}}}
			if f := o.known(); f.Status == "FAIL" || f.Finding != "0 volume records" {
				t.Fatalf("%s requested=%s: %+v", state, requested, f)
			}
			if requested == "" {
				o.volumes = append(o.volumes, inspectedVolume{evidence: ops.VolumeEvidence{VolumeID: "live", Status: ops.ObservationStatusStopped}})
				if f := o.known(); f.Finding != "1 volume records" {
					t.Fatalf("stopped live record lost: %+v", f)
				}
			}
		}
	}
}
