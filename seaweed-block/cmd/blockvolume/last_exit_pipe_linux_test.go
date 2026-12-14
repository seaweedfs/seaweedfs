package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestHolderClosedStderrPreservesSelectedStatus(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	defer writer.Close()
	root := t.TempDir()
	holderLastExitChild(t, "decision", root, 75, "lease_expired", writer)
	raw, err := os.ReadFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"))
	if err != nil {
		t.Fatal(err)
	}
	var record holderExitRecord
	if err := json.Unmarshal(raw, &record); err != nil || record.Code != 75 || record.Reason != "lease_expired" {
		t.Fatalf("closed stderr changed the record: %s %v", raw, err)
	}
}
func TestHolderFlagNoticeOnFullStderrIsBounded(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	fd := int(writer.Fd())
	if err := syscall.SetNonblock(fd, true); err != nil {
		t.Fatal(err)
	}
	for {
		_, err = syscall.Write(fd, make([]byte, 4096))
		if errors.Is(err, syscall.EAGAIN) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := syscall.SetNonblock(fd, false); err != nil {
		t.Fatal(err)
	}
	_, elapsed := holderLastExitChild(t, "arguments notice", t.TempDir(), 2, "invalid_arguments", writer)
	if elapsed > exitDiagnosticBudget+2*time.Second {
		t.Fatalf("notice delayed argument exit: %s", elapsed)
	}
}

func TestHolderCleanupLogWithClosedStderrKeepsChosenStatus(t *testing.T) {
	for _, tc := range []struct {
		code   int
		reason string
	}{{75, "lease_expired"}, {78, "superseded"}} {
		t.Run(tc.reason, func(t *testing.T) {
			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			reader.Close()
			defer writer.Close()
			root := t.TempDir()
			holderLastExitChild(t, "cleanup log", root, tc.code, tc.reason, writer)
			raw, err := os.ReadFile(filepath.Join(root, ".last-exit-7fcee37a07499603ba45ee100d8e667e.json"))
			if err != nil {
				t.Fatal(err)
			}
			var record holderExitRecord
			if err := json.Unmarshal(raw, &record); err != nil || record.Code != tc.code || record.Reason != tc.reason {
				t.Fatalf("cleanup changed selected record: %s %v", raw, err)
			}
		})
	}
}
