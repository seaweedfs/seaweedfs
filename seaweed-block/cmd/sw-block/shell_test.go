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
	if len(sections) < len(inspectionChecks) {
		t.Fatal("page missing checks")
	}
	for i, c := range inspectionChecks {
		name, rest, _ := strings.Cut(sections[i], "\n")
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
