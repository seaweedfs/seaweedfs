package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHolderLongVolumeIDStillWritesExitRecord(t *testing.T) {
	root := t.TempDir()
	volume := strings.Repeat("v", 200)
	var line bytes.Buffer
	<-beginExitDiagnostics(flags{durableRoot: root, volumeID: volume}, workspaceExit{code: 75, reason: "lease_expired"}, &line)
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 {
		t.Fatalf("long identity lost its record: entries=%v err=%v line=%s", entries, err, &line)
	}
	if len(entries[0].Name()) != len(".last-exit-")+32+len(".json") {
		t.Fatalf("unbounded filename: %q", entries[0].Name())
	}
	raw, err := os.ReadFile(filepath.Join(root, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	var record holderExitRecord
	if err := json.Unmarshal(raw, &record); err != nil || record.Facts.VolumeID != volume || record.Code != 75 {
		t.Fatalf("record lost identity/status: %s %v", raw, err)
	}
}

func TestHolderRDMAPortConflictRecordsSpecificReason(t *testing.T) {
	root := t.TempDir()
	errStart := errors.New("configure kernel target: port ID already exists: 4420")
	var line bytes.Buffer
	exits := newProcessExit(context.Background())
	exits.observe = func(out workspaceExit) <-chan struct{} {
		return beginExitDiagnostics(flags{durableRoot: root}, out, &line)
	}
	if code := nvmeTargetStartExit(exits, "rdma", errStart); code != 1 {
		t.Fatalf("changed failure status: %d", code)
	}
	<-exits.observed
	raw, err := os.ReadFile(filepath.Join(root, ".last-exit.json"))
	if err != nil {
		t.Fatal(err)
	}
	var record holderExitRecord
	if err := json.Unmarshal(raw, &record); err != nil || record.Reason != "rdma_port_conflict" || record.Code != 1 {
		t.Fatalf("specific start refusal lost: %s %v", raw, err)
	}
}

func TestHolderACKDiagnosticNamingDoesNotChangeDecision(t *testing.T) {
	for _, tc := range []struct {
		code   int
		ack    bool
		reason string
	}{{0, true, "released"}, {79, false, "revoked"}} {
		out := workspaceExit{code: tc.code, reason: "revoked", facts: holderExitFacts{ACKConfirmed: tc.ack}}
		original := out
		var line bytes.Buffer
		<-beginExitDiagnostics(flags{}, out, &line)
		if out != original {
			t.Fatalf("diagnostic changed decision: before=%+v after=%+v", original, out)
		}
		if !bytes.Contains(line.Bytes(), []byte("reason="+tc.reason+" ")) {
			t.Fatalf("ACK/refusal naming conflated: %s", &line)
		}
	}
}

func TestHolderArgumentFixtureDoesNotInheritCHAPSecret(t *testing.T) {
	t.Setenv("SW_BLOCK_ISCSI_CHAP_SECRET", "synthetic-inherited-secret")
	line, _ := holderLastExitChild(t, "arguments notice", t.TempDir(), 2, "invalid_arguments", nil)
	if bytes.Contains(line, []byte("synthetic-inherited-secret")) {
		t.Fatal("fixture exposed inherited secret")
	}
}

func TestHolderRDMAReasonsHaveRegisteredClasses(t *testing.T) {
	for _, message := range []string{"port ID already exists", "subsystem already exists", "cannot assign requested address", "permission denied", "other target error"} {
		reason := nvmeRDMATargetStartFailureReason(errors.New(message))
		if class, ok := holderExitReasons[reason]; !ok || class != 1 {
			t.Errorf("target reason %q absent or misclassified", reason)
		}
	}
	for _, reason := range []string{"nvmet_rdma_module_not_loaded", "nbd_module_not_loaded", "rdma_device_missing", "rdma_bind_address_invalid", "configfs_missing", "nvme_rdma_transport_unsupported", "nvme_rdma_listener_disabled"} {
		if class, ok := holderExitReasons[reason]; !ok || class != 1 {
			t.Errorf("preflight reason %q absent or misclassified", reason)
		}
	}
}
