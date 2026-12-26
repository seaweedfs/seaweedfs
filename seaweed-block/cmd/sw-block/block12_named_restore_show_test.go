package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// THE SHOW AT THE COMMAND: sw-block ops chunk
// named-restore-show --name N is a READ, with no master. On a Live record it
// prints what the record shows (id, generation, history, the holder's host,
// epoch and copy id, the endpoint, the protected position), IN WORDS what a
// restore gives up (ALL acknowledged writes after that position: no bound),
// WHEN TO START BY NAME INSTEAD, the cold-boot sentence, and the exact
// restore arguments. On a record that is not Live it says which command
// applies instead and prints no restore arguments.
func TestNamedRestoreShowAtTheCommand(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, calls := countMaster(t)
	ctx := context.Background()
	code, a, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "268435456")
	if code != 0 || a.Outcome != "CREATED" {
		t.Fatalf("create: %d %s", code, out)
	}
	id := a.ID
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	record := func() string {
		t.Helper()
		_, h, err := cat.OpenNamed(ctx, "n")
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := h.Encode()
		return string(raw)
	}
	show := func(what string) (namedRestoreShowAnswer, string) {
		t.Helper()
		before := record()
		code, _, out := namedCmd(t, master, "named-restore-show", "--name", "n")
		if code != 0 {
			t.Fatalf("the show of %s: exit %d %s", what, code, out)
		}
		var s namedRestoreShowAnswer
		if err := json.Unmarshal([]byte(out), &s); err != nil {
			t.Fatalf("the show of %s: stdout is not the answer: %q (%v)", what, out, err)
		}
		if record() != before {
			t.Fatalf("the show of %s changed the record", what)
		}
		return s, out
	}

	// A paused volume: not restored; started by name.
	s, _ := show("a paused volume")
	if s.State != layout.StateDetached || s.RestoreArgs != "" || !strings.Contains(s.Instead, "--at "+id+",1") {
		t.Fatalf("the show of a paused volume: %+v; want no restore arguments and the start by name with --at %s,1", s, id)
	}

	// Live, held by srv-a.
	ref, born, err := cat.OpenNamed(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := born.Birth()
	live, err := layout.StartAt(ctx, st, "srv-a", layout.Endpoint{Data: "10.0.0.1:3260", Control: "10.0.0.1:9100"}, layout.LocalRoot{Geometry: g, ClaimID: "k-a", Fresh: true}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatal(err)
	}
	s, out = show("a live volume")
	if s.ID != id || s.State != "live" || s.Gen != live.Gen || s.History != 0 || s.Holder != "srv-a" || s.Epoch != live.Epoch || s.CopyID != "k-a" ||
		s.EndpointData != "10.0.0.1:3260" || s.EndpointControl != "10.0.0.1:9100" || s.Position != live.Position {
		t.Fatalf("the show of a live volume does not print the record: %s", out)
	}
	wantArgs := fmt.Sprintf("--restore %s,%d,0 --restore-from srv-a --restore-fenced", id, live.Gen)
	if !strings.Contains(s.RestoreArgs, wantArgs) || !strings.Contains(s.RestoreArgs, "--durable-root") || s.Instead != "" {
		t.Fatalf("the restore arguments %q (instead %q); want %q and a fresh --durable-root", s.RestoreArgs, s.Instead, wantArgs)
	}
	for field, c := range map[string]struct{ got, want string }{
		"what a restore gives up":   {s.GivesUp, "ALL acknowledged writes"},
		"no bound":                  {s.GivesUp, "no bound"},
		"when to start by name":     {s.StartByNameInstead, "START THE VOLUME BY NAME there"},
		"nothing is given up there": {s.StartByNameInstead, "nothing is given up"},
		"the cold boot":             {s.ColdBoot, "after a restore the guest must COLD BOOT: no memory image of it is valid"},
		"the fence statement":       {s.FenceStatement, "the product cannot check"},
		"the image's time":          {s.RootStamp, "information only: it decides nothing"},
	} {
		if !strings.Contains(c.got, c.want) {
			t.Errorf("%s: %q does not say %q", field, c.got, c.want)
		}
	}

	// A name with no record: refused.
	if code, _, out := namedCmd(t, master, "named-restore-show", "--name", "absent"); code == 0 {
		t.Fatalf("the show of a name with no record: exit 0 %s", out)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("the show called the master %d times; want never", n)
	}
}

// countedStore counts every write of any kind the command sends to the store:
// entries created, updated or deleted, and blobs put.
type countedStore struct {
	*memChunkStore
	writes atomic.Int64
}

func (c *countedStore) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	c.writes.Add(1)
	return c.memChunkStore.CreateEntry(ctx, dir, e, oExcl)
}

func (c *countedStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	c.writes.Add(1)
	return c.memChunkStore.UpdateEntry(ctx, dir, e, expected)
}

func (c *countedStore) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	c.writes.Add(1)
	return c.memChunkStore.UpdateEntryIfChunks(ctx, dir, e, expected, fids)
}

func (c *countedStore) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	c.writes.Add(1)
	return c.memChunkStore.DeleteEntry(ctx, dir, name, expected)
}

func (c *countedStore) Put(ctx context.Context, data []byte) (string, error) {
	c.writes.Add(1)
	return c.memChunkStore.Put(ctx, data)
}

// THE SHOW SENDS NO WRITE TO THE STORE, COUNTED AT THE COMMAND (until
// now this rested on two source lines). The commands
// of this scaffold that write first probe the store, and the probe itself
// writes; the show is run as a read, so not even the probe is sent. The same
// counter sees a writing command write: the count is not zero by blindness.
func TestNamedRestoreShowSendsNoWriteAtTheCommand(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, _ := countMaster(t)
	ctx := context.Background()
	if code, a, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "268435456"); code != 0 || a.Outcome != "CREATED" {
		t.Fatalf("create: %d %s", code, out)
	}
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	ref, born, err := cat.OpenNamed(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := born.Birth()
	if _, err := layout.StartAt(ctx, st, "srv-a", layout.Endpoint{}, layout.LocalRoot{Geometry: g, ClaimID: "k-a", Fresh: true}, layout.At{VolumeID: ref.ID, Gen: born.Gen}); err != nil {
		t.Fatal(err)
	}

	counted := &countedStore{memChunkStore: store}
	prev := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return counted, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prev })

	for _, name := range []string{"n", "absent"} { // a live record, and a name with no record
		code, _, out := namedCmd(t, master, "named-restore-show", "--name", name)
		if (name == "n") != (code == 0) {
			t.Fatalf("the show of %q: exit %d %s", name, code, out)
		}
		if n := counted.writes.Load(); n != 0 {
			t.Fatalf("the show of %q sent %d writes to the store; want none, the store probe included", name, n)
		}
	}
	// The counter's own control: a writing command through the same store is seen.
	if code, a, out := namedCmd(t, master, "named-create", "--name", "n2", "--size-bytes", "268435456"); code != 0 || a.Outcome != "CREATED" {
		t.Fatalf("the control's create: %d %s", code, out)
	}
	if counted.writes.Load() == 0 {
		t.Fatal("the counter saw no write of a create: it counts nothing")
	}
}
