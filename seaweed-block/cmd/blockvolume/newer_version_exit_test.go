package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// exitNewerVersion is a startup outcome that ended on a HEAD written by a
// newer version.
type exitNewerVersion struct{ exitStartupOutcome }

func (exitNewerVersion) ChunkStartupNewerVersion(string, uint64) bool { return true }

// A startup ended on a HEAD written by a newer version exits 78
// head_newer_version (no restart: a restart reads the same HEAD), where the
// same ended startup otherwise exits the restartable 75.
func TestANewerHeadVersionExits78NotRestartable(t *testing.T) {
	h, _ := exitAuthorityHost(t)
	e := newProcessExit(context.Background())
	if !chooseChunkStartupExit(e, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h, &exitNewerVersion{exitStartupOutcome{expired: true}}) {
		t.Fatal("the newer-version startup did not end the process")
	}
	if out := <-e.decision; out.code != 78 || out.reason != "head_newer_version" {
		t.Fatalf("newer-version startup exit = %+v, want 78 head_newer_version", out)
	}
	h2, _ := exitAuthorityHost(t)
	e2 := newProcessExit(context.Background())
	chooseChunkStartupExit(e2, flags{workspaceLease: true, durableImpl: "walstore-chunk", volumeID: "v"}, h2, &exitStartupOutcome{expired: true})
	if out := <-e2.decision; out.code != 75 {
		t.Fatalf("control: an ended startup without the refusal exits %+v, want 75", out)
	}
}

// A fatal durable open of a store written by a newer format exits 78
// store_format_newer; any other fatal open exits 1 as before.
func TestAStoreOfANewerFormatExits78(t *testing.T) {
	if code, reason := durableOpenFatalExit(fmt.Errorf("durable: OpenWALStore x: %w", storage.ErrStoreFormatNewer)); code != 78 || reason != "store_format_newer" {
		t.Fatalf("newer-format store exit = %d %q, want 78 store_format_newer", code, reason)
	}
	if code, reason := durableOpenFatalExit(errors.New("durable: OpenWALStore x: invalid superblock")); code != 1 || reason != "" {
		t.Fatalf("other fatal open exit = %d %q, want 1", code, reason)
	}
}
