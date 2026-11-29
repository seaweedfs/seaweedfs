package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestShellClusterStatusReadsTheMasterWithoutKubernetes(t *testing.T) {
	addr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	var out, errout bytes.Buffer
	code := run([]string{"shell", "-master", addr, "-c", "cluster.status -o json"}, &out, &errout)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, &errout, &out)
	}
	var body map[string]any
	if err := json.Unmarshal(out.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["schema_version"] == nil || body["volumes"] == nil {
		t.Fatalf("not cluster evidence: %s", &out)
	}
}

type inspectionControlServer struct {
	cmdFakeClusterEvidenceServer
	control.UnimplementedWorkspaceServiceServer
	mode string
}

func (s inspectionControlServer) GetClusterStatus(ctx context.Context, q *control.GetClusterStatusRequest) (*control.ClusterStatusResponse, error) {
	r, err := s.cmdFakeClusterEvidenceServer.GetClusterStatus(ctx, q)
	r.Volumes[0].ReplicationFactor = 1
	r.Volumes[0].Replicas = []*control.ReplicaEvidence{{ReplicaId: "r2", ServerId: "m02", Observed: true}}
	return r, err
}
func (s inspectionControlServer) QueryWorkspace(_ context.Context, q *control.WorkspaceVolume) (*control.WorkspaceStatus, error) {
	if s.mode == "disabled" {
		return nil, status.Error(codes.FailedPrecondition, "workspace RPC disabled")
	}
	if q.GetVolumeId() == "__cluster_check__" {
		return nil, status.Error(codes.NotFound, "not found")
	}
	l := &control.WorkspaceLeaseFact{ReplicaId: "r2", Epoch: 2, ValidForNs: int64(time.Second)}
	switch s.mode {
	case "lease-expired":
		l.ValidForNs = 0
	case "lease-revoking":
		l.Revoking = true
	case "lease-wrong-holder":
		l.ReplicaId = "r3"
	}
	return &control.WorkspaceStatus{Lease: l}, nil
}
func TestShellCheckUsesTypedLeaseReadinessCutAndVersionAnswers(t *testing.T) {
	for _, tc := range []struct{ mode, id string }{
		{"healthy", ""}, {"disabled", "master.lifecycle"}, {"lease-expired", "volume.lease"}, {"lease-revoking", "volume.lease"}, {"lease-wrong-holder", "volume.lease"},
		{"frontend-false", "volume.frontend"}, {"cut-pending", "volume.cut"}, {"snapshot-overdue", "volume.cut"}, {"missing-cut-fields", "volume.cut"}, {"version-missing", "versions.equal"}, {"version-mismatch", "versions.equal"},
		{"cleaning-error", "volume.cleaning"}, {"cleaning-not-run", "volume.cleaning"}, {"cleaning-running", "volume.cleaning"}, {"cleaning-missing", "volume.cleaning"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			s := inspectionControlServer{mode: tc.mode}
			srv := grpc.NewServer()
			control.RegisterClusterEvidenceServiceServer(srv, s)
			control.RegisterWorkspaceServiceServer(srv, s)
			go func() { _ = srv.Serve(ln) }()
			defer srv.Stop()
			defer ln.Close()
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/status" {
					body := map[string]any{"VolumeID": "v1", "ReplicaID": "r2", "Epoch": 2, "FrontendPrimaryReady": tc.mode != "frontend-false", "Version": "test-rev"}
					if tc.mode == "version-missing" {
						delete(body, "Version")
					}
					if tc.mode == "version-mismatch" {
						body["Version"] = "other-rev"
					}
					_ = json.NewEncoder(w).Encode(body)
					return
				}
				stats := map[string]any{"LastCutNs": time.Now().UnixNano(), "CutsFailed": 0, "PendingUnresolved": tc.mode == "cut-pending"}
				if tc.mode == "missing-cut-fields" {
					delete(stats, "PendingUnresolved")
				}
				chunk := map[string]any{"Attached": true, "Stats": stats, "ScheduledSnapshot": map[string]any{"snapshot_overdue": tc.mode == "snapshot-overdue", "lastFailure": map[string]any{"code": "remote_unavailable"}}}
				lastPass := map[string]any{"atNs": time.Now().UnixNano(), "planned": 3, "removed": 2, "error": "", "headGen": 7}
				if tc.mode == "cleaning-error" {
					lastPass["error"] = "filer unavailable"
				}
				maintenance := map[string]any{"passesOk": 1, "lastPass": lastPass, "inProgress": tc.mode == "cleaning-running", "currentStartNs": time.Now().UnixNano()}
				if tc.mode == "cleaning-not-run" {
					delete(maintenance, "lastPass")
					maintenance["passesOk"] = 0
				}
				if tc.mode != "cleaning-missing" {
					chunk["Maintenance"] = maintenance
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"Volumes": []any{map[string]any{"VolumeID": "v1", "Chunk": chunk}}})
			}))
			defer h.Close()
			var out, errout bytes.Buffer
			run([]string{"shell", "-master", ln.Addr().String(), "-server-id", "m02", "-status-addr", h.URL, "-c", "cluster.check -o json"}, &out, &errout)
			var rows []inspectionResult
			if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
				t.Fatalf("%v %s", err, &out)
			}
			for _, r := range rows {
				if r.Status == "FAIL" && (r.See != "docs/troubleshooting.md#"+strings.ReplaceAll(r.ID, ".", "") || r.Cure == "") {
					t.Fatalf("failure lacks a working page link and cure: %+v", r)
				}
			}
			if tc.id != "" {
				want := "FAIL"
				if tc.mode == "cleaning-running" || tc.mode == "cleaning-missing" {
					want = "not checked here"
				}
				for _, r := range rows {
					if r.ID == tc.id && r.Status != want {
						t.Fatalf("typed refusal missing %+v", r)
					}
				}
				return
			}
			for _, r := range rows {
				if r.ID != "filer.single" && r.Status != "ok" {
					t.Fatalf("healthy typed source failed %+v", r)
				}
			}
		})
	}
}

type futureInspectionMaster struct{ cmdFakeClusterEvidenceServer }

func (futureInspectionMaster) GetClusterStatus(ctx context.Context, q *control.GetClusterStatusRequest) (*control.ClusterStatusResponse, error) {
	r, err := (cmdFakeClusterEvidenceServer{}).GetClusterStatus(ctx, q)
	r.CapturedAt = timestamppb.New(time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC))
	return r, err
}
func TestShellClockCannotCallAnOverflowingDifferenceOK(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	control.RegisterClusterEvidenceServiceServer(srv, futureInspectionMaster{})
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()
	defer ln.Close()
	var out, errout bytes.Buffer
	run([]string{"shell", "-master", ln.Addr().String(), "-server-id", "m02", "-c", "cluster.check -o json"}, &out, &errout)
	var rows []inspectionResult
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.ID == "clock.skew" && r.Status != "FAIL" {
			t.Fatalf("impossible clock accepted: %+v", r)
		}
	}
}

func TestShellCheckNeverCallsOffHostChecksOK(t *testing.T) {
	addr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	var out, errout bytes.Buffer
	var requests atomic.Int32
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "must not read off-host", 500)
	}))
	defer holder.Close()
	code := run([]string{"shell", "-master", addr, "-server-id", "laptop", "-status-addr", holder.URL, "-c", "cluster.check -o json"}, &out, &errout)
	if code == 2 {
		t.Fatalf("command absent: %s", &errout)
	}
	var rows []struct{ ID, Status, Finding string }
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
		t.Fatalf("%v: %s", err, &out)
	}
	if len(rows) != 13 {
		t.Fatalf("got %d checks", len(rows))
	}
	for _, r := range rows {
		switch r.ID {
		case "volume.frontend", "volume.cut", "volume.cleaning", "versions.equal", "clock.skew":
			if r.Status != "not checked here" || !strings.Contains(r.Finding, "m02") {
				t.Fatalf("off-host claim: %+v", r)
			}
		}
	}
	if requests.Load() != 0 {
		t.Fatal("read an off-host status page")
	}
}

func TestShellCheckCuresAndOrderMatchTheTroubleshootingPage(t *testing.T) {
	raw, err := os.ReadFile("../../docs/troubleshooting.md")
	if err != nil {
		t.Fatal(err)
	}
	sections := regexp.MustCompile(`(?m)^## `).Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), -1)[1:]
	var checks []string
	idHeading := regexp.MustCompile(`^[a-z]+\.[a-z]+$`)
	for _, s := range sections {
		name, _, _ := strings.Cut(s, "\n")
		if idHeading.MatchString(strings.TrimSpace(name)) {
			checks = append(checks, s)
		}
	}
	if len(checks) != len(inspectionChecks) {
		t.Fatal("page and command check counts differ")
	}
	for i, c := range inspectionChecks {
		name, rest, _ := strings.Cut(checks[i], "\n")
		paragraph, _, _ := strings.Cut(strings.TrimSpace(rest), "\n\n")
		if strings.TrimSpace(name) != c.ID || strings.Join(strings.Fields(paragraph), " ") != c.Cure {
			t.Fatalf("page/table mismatch at %s", c.ID)
		}
	}
}

func TestShellReadsQuotedCommandsFromStdinAndKeepsFailures(t *testing.T) {
	addr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	var out, errout bytes.Buffer
	code := runShell([]string{"-master", addr}, strings.NewReader("volume.delete 'v1'\nvolume.status 'v1' -o json\nquit\n"), &out, &errout)
	if code != 2 || !strings.Contains(out.String(), `"volume_id":"v1"`) || !strings.Contains(errout.String(), "unknown inspection command") {
		t.Fatalf("exit=%d out=%s err=%s", code, &out, &errout)
	}
	for _, bad := range []string{`volume.status 'v1`, `volume.status v1\`} {
		if _, err := inspectionWords(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestShellCheckRefusesWrongHolderAndDoesNotFollowStatusRedirects(t *testing.T) {
	addr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	for _, mode := range []string{"missing", "wrong-epoch", "missing-readiness", "redirect"} {
		t.Run(mode, func(t *testing.T) {
			var redirected atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
			defer target.Close()
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "redirect" {
					http.Redirect(w, r, target.URL, 302)
					return
				}
				if r.URL.Path == "/status" {
					body := map[string]any{"VolumeID": "v1", "ReplicaID": "r2", "Epoch": 2, "FrontendPrimaryReady": true, "Version": "test-rev"}
					if mode == "wrong-epoch" {
						body["Epoch"] = 3
					}
					if mode == "missing-readiness" {
						delete(body, "FrontendPrimaryReady")
					}
					_ = json.NewEncoder(w).Encode(body)
					return
				}
				fmtBody := map[string]any{"Volumes": []any{map[string]any{"VolumeID": "v1", "Chunk": map[string]any{"Stats": map[string]any{"LastCutNs": 1}}}}}
				_ = json.NewEncoder(w).Encode(fmtBody)
			}))
			defer h.Close()
			statusAddr := h.URL
			if mode == "missing" {
				statusAddr = ""
			}
			var out, errout bytes.Buffer
			run([]string{"shell", "-master", addr, "-server-id", "m02", "-status-addr", statusAddr, "-c", "cluster.check -o json"}, &out, &errout)
			var rows []inspectionResult
			if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
				t.Fatalf("%v %s", err, &out)
			}
			for _, r := range rows {
				if r.ID == "volume.frontend" && r.Status != "FAIL" {
					t.Fatalf("wrong holder accepted: %+v", r)
				}
			}
			if redirected.Load() != 0 {
				t.Fatal("followed a status redirect")
			}
		})
	}
}
