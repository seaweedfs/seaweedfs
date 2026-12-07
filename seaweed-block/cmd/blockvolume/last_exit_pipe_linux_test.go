package main

import (
	"errors"
	"os"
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
	holderLastExitChild(t, "decision", t.TempDir(), 75, "lease_expired", writer)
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
