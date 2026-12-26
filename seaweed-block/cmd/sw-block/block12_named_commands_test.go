package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Block 1.2: named-create and named-delete act on the store alone. The
// master is given an address and every way this command reaches it is
// counted: the count stays zero.

// countMaster points every master hook at a counter and listens at the
// address the commands are given; it returns the address and the counter.
func countMaster(t *testing.T) (string, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	ln := waits.Listen(t)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			calls.Add(1)
			c.Close()
		}
	}()
	refused := errors.New("a named command called the master")
	prevResolve, prevRestore, prevLevel := resolveVolumeID, restoreCreateRPC, readClusterFormatLevel
	resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) {
		calls.Add(1)
		return layout.VolumeID{}, refused
	}
	restoreCreateRPC = func(context.Context, string, *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
		calls.Add(1)
		return nil, refused
	}
	readClusterFormatLevel = func(context.Context, string) (uint32, error) { calls.Add(1); return 0, refused }
	t.Cleanup(func() {
		resolveVolumeID, restoreCreateRPC, readClusterFormatLevel = prevResolve, prevRestore, prevLevel
	})
	return ln.Addr().String(), &calls
}

func namedCmd(t *testing.T, master, verb string, extra ...string) (int, namedVolumeAnswer, string) {
	t.Helper()
	args := append([]string{verb, "--chunk-filer", "filer:18888", "--master", master}, extra...)
	code, out, _ := runChunkWithin(t, 30*time.Second, args...)
	var a namedVolumeAnswer
	if code == 0 {
		if err := json.Unmarshal([]byte(out), &a); err != nil {
			t.Fatalf("%s: stdout is not the answer: %q (%v)", verb, out, err)
		}
	}
	return code, a, out
}

func TestNamedCreateAndDeleteCallNoMaster(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, calls := countMaster(t)
	const size = "268435456"

	code, a, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", size)
	if code != 0 || a.Outcome != "CREATED" || a.SizeBytes != 268435456 || a.State != layout.StateDetached {
		t.Fatalf("create: %d %s", code, out)
	}
	id := a.ID
	if code, a, out = namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", size); code != 0 || a.Outcome != "EXISTS" || a.ID != id {
		t.Fatalf("rerun: %d %s, want EXISTS with id %s and exit 0", code, out, id)
	}
	if !strings.Contains(a.Note, "not that it is new or unused") {
		t.Fatalf("EXISTS without its warning: %s", out)
	}
	code, _, out = namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "536870912")
	if code == 0 || !strings.Contains(out, "CONFLICT: named volume") || !strings.Contains(out, "size_bytes="+size) {
		t.Fatalf("another size: %d %s, want CONFLICT reporting the existing size, exit non-zero", code, out)
	}
	// A delete names its target as a claim does: a stale version is refused,
	// final, with what the record shows; it never says "run again".
	if a.Gen != 1 {
		t.Fatalf("the create's answer carries generation %d, want 1: with the id it is the version a start or a delete names", a.Gen)
	}
	for what, args := range map[string][]string{
		"a version the record is not at": {"named-delete", "--name", "n", "--at", id + ",7"},
		"no version":                     {"named-delete", "--name", "n"},
	} {
		code, _, out = namedCmd(t, master, args[0], args[1:]...)
		if code == 0 || !strings.Contains(out, "id "+id) || !strings.Contains(out, "generation 1") || !strings.Contains(out, "state detached") || strings.Contains(out, "rerun") || strings.Contains(out, "interrupted") || chunkErrorOut(t, out).Retryable {
			t.Fatalf("delete with %s: %d %s; want a final refusal that shows the record's id, generation and state", what, code, out)
		}
	}
	rec := func() (uint64, string) {
		c, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
		if err != nil {
			t.Fatal(err)
		}
		_, h, err := c.OpenNamed(context.Background(), "n")
		if err != nil {
			t.Fatal(err)
		}
		return h.Gen, h.State
	}
	if g, st := rec(); g != 1 || st != layout.StateDetached {
		t.Fatalf("a refused delete changed the record: generation %d state %q", g, st)
	}
	if code, a, out = namedCmd(t, master, "named-delete", "--name", "n", "--at", id+",1"); code != 0 || a.Outcome != "DELETED" || a.Matched != "id and generation" || a.State != layout.StateDeleted || a.ID != id || a.Gen != 3 {
		t.Fatalf("delete: %d %s; want DELETED of (id, 3), matched by id and generation", code, out)
	}
	if code, a, out = namedCmd(t, master, "named-delete", "--name", "n", "--at", id+",1"); code != 0 || a.Outcome != "ALREADY_DELETED" || a.Matched != "id only" || a.State != layout.StateDeleted || a.Gen != 3 || len(a.Removed) != 0 {
		t.Fatalf("delete repeated with the same version: %d %s; want ALREADY_DELETED, matched by id only", code, out)
	}
	// With no version it is a refusal like every other: a non-zero exit, its
	// own reason, the record's three values, and no write.
	if code, _, out = namedCmd(t, master, "named-delete", "--name", "n"); code == 0 || !strings.Contains(out, "target not named") || !strings.Contains(out, "id "+id) || !strings.Contains(out, "generation ") || !strings.Contains(out, "state deleted") {
		t.Fatalf("a delete that names no version: %d %s; want a refusal with the record's id, generation and state", code, out)
	}
	if code, _, out = namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", size); code == 0 || !strings.Contains(out, "exists (deleted)") {
		t.Fatalf("create over a deleted name: %d %s; want a refusal that says the name exists (deleted)", code, out)
	}
	if g, st := rec(); st != layout.StateDeleted || g != 3 {
		t.Fatalf("the deleted record after a create over it: generation %d state %q; want it kept, unchanged", g, st)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("the named commands reached the master %d times", n)
	}
	// The record is the volume: nothing but it is left in the store.
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	if _, h, err := cat.OpenNamed(context.Background(), "n"); err != nil || h.State != layout.StateDeleted || h.VolumeID.String() != id {
		t.Fatalf("the record after the delete: %+v %v", h.State, err)
	}
}

// The unnamed delete never looks in the named namespace: given a named
// volume's spelling it finds no volume of its own and the named volume is
// untouched.
func TestTheUnnamedDeleteDoesNotReachANamedVolume(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, _ := countMaster(t)
	code, a, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "268435456")
	if code != 0 {
		t.Fatalf("create: %d %s", code, out)
	}
	id, err := layout.ParseVolumeID(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) { return id, nil } // the spelling, and even the id
	addr := startFakeLifecycle(t, &fakeLifecycle{})
	code, out, _ = runChunkWithin(t, 30*time.Second, "volume-delete", "--chunk-filer", "filer:18888", "--master", addr, "--volume", "n", "--request-id", "r", "--timeout", "2s")
	if code == 0 {
		t.Fatalf("the unnamed delete of a named spelling succeeded: %s", out)
	}
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	if _, h, err := cat.OpenNamed(context.Background(), "n"); err != nil || h.State != layout.StateDetached || h.Gen != 1 {
		t.Fatalf("the named volume after an unnamed delete of its spelling: state %q gen %d, %v; want untouched", h.State, h.Gen, err)
	}
}
