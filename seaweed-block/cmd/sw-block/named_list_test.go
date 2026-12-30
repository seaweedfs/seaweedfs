package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

type namedListDoc struct {
	Volumes []struct {
		Name      string `json:"name"`
		ID        string `json:"id"`
		State     string `json:"state"`
		Gen       uint64 `json:"gen"`
		Holder    string `json:"holder"`
		SizeBytes uint64 `json:"size_bytes"`
		Error     string `json:"error"`
	} `json:"volumes"`
	Unreadable int    `json:"unreadable"`
	Next       string `json:"next"`
}

func namedList(t *testing.T, master string, extra ...string) (int, namedListDoc, string) {
	t.Helper()
	code, out, errOut := runChunkWithin(t, 30*time.Second, append([]string{"named-list", "--chunk-filer", "filer:18888", "--master", master}, extra...)...)
	var doc namedListDoc
	if err := json.Unmarshal([]byte(out), &doc); err != nil && code == 0 {
		t.Fatalf("named-list: stdout is not the answer: %q (%v)", out, err)
	}
	return code, doc, out + errOut
}

// A delete that stopped after its mark is in the list as deleting, and the
// id and generation of that row finish it by named-delete.
func TestNamedListFindsAnUnfinishedDelete(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, calls := countMaster(t)
	ctx := context.Background()
	for _, n := range []string{"half", "other"} {
		if code, _, out := namedCmd(t, master, "named-create", "--name", n, "--size-bytes", "268435456"); code != 0 {
			t.Fatalf("create %s: %d %s", n, code, out)
		}
	}
	// The caller of the first delete goes away between its mark and its sweep.
	stop := errors.New("the caller is gone")
	cat, err := chunkstore.NewBCatalog(goneAtSweep{Filer: store, err: stop}, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	ref, h, err := cat.OpenNamed(ctx, "half")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CreateEntry(ctx, defaultChunkPathCLI+"/"+ref.Dir(), &filerpb.Entry{Name: "left", Content: []byte("x")}, true); err != nil {
		t.Fatalf("fixture: an object of the volume: %v", err)
	}
	if _, err := cat.DeleteNamedVolume(ctx, ref, layout.At{VolumeID: ref.ID, Gen: h.Gen}); !errors.Is(err, stop) {
		t.Fatalf("fixture: the delete that stops: %v", err)
	}
	code, doc, out := namedList(t, master, "--state", "deleting")
	if code != 0 || len(doc.Volumes) != 1 || doc.Volumes[0].Name != "half" || doc.Volumes[0].State != "deleting" || doc.Volumes[0].SizeBytes != 268435456 || doc.Next != "" {
		t.Fatalf("exit %d, %s; want exactly half, deleting", code, out)
	}
	row := doc.Volumes[0]
	if code, a, out := namedCmd(t, master, "named-delete", "--name", row.Name, "--at", fmt.Sprintf("%s,%d", row.ID, row.Gen)); code != 0 || a.State != "deleted" {
		t.Fatalf("the finish from the list's own answer: exit %d, %s", code, out)
	}
	if es, err := store.ListEntries(ctx, defaultChunkPathCLI+"/"+ref.Dir(), "", "", 10); err != nil || len(es) != 0 {
		t.Fatalf("left under the id: %v %v", es, err)
	}
	if code, doc, out := namedList(t, master, "--state", "deleting"); code != 0 || len(doc.Volumes) != 0 {
		t.Fatalf("after the finish: exit %d, %s; want none", code, out)
	}
	if code, doc, out := namedList(t, master); code != 0 || len(doc.Volumes) != 2 {
		t.Fatalf("every state: exit %d, %s; want both names", code, out)
	}
	if calls.Load() != 0 {
		t.Fatalf("the master was asked %d times", calls.Load())
	}
}

type goneAtSweep struct {
	chunkstore.Filer
	err error
}

func (g goneAtSweep) DeleteEntry(context.Context, string, string, map[string][]byte) error {
	return g.err
}

// A name that cannot be read is in the answer, and the exit code says that
// the list is not whole; a page says where to go on; a wrong flag is refused.
func TestNamedListAnswers(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, _ := countMaster(t)
	for i := 0; i < 5; i++ {
		if code, _, out := namedCmd(t, master, "named-create", "--name", fmt.Sprintf("n%d", i), "--size-bytes", "268435456"); code != 0 {
			t.Fatalf("create: %d %s", code, out)
		}
	}
	var got []string
	after := ""
	for i := 0; i < 4; i++ {
		code, doc, out := namedList(t, master, "--limit", "2", "--after", after)
		if code != 0 || len(doc.Volumes) > 2 {
			t.Fatalf("a page: exit %d, %s", code, out)
		}
		for _, v := range doc.Volumes {
			got = append(got, v.Name)
		}
		if after = doc.Next; after == "" {
			break
		}
	}
	if s := strings.Join(got, " "); s != "n0 n1 n2 n3 n4" {
		t.Fatalf("the pages hold %q; want each name once", s)
	}
	if err := store.CreateEntry(context.Background(), defaultChunkPathCLI+"/"+layout.NamedRecordDir, &filerpb.Entry{Name: "n2-broken", Content: []byte("not a record")}, true); err != nil {
		t.Fatal(err)
	}
	code, doc, out := namedList(t, master)
	if code == 0 || doc.Unreadable != 1 || len(doc.Volumes) != 6 || doc.Volumes[3].Name != "n2-broken" || doc.Volumes[3].Error == "" || !strings.Contains(out, "not whole") {
		t.Fatalf("over a broken record: exit %d, %s; want it named, the others listed, and a failure", code, out)
	}
	for _, bad := range [][]string{{"--state", "paused"}, {"--limit", "0"}, {"--limit", "10001"}} {
		if code, _, out := namedList(t, master, bad...); code == 0 || !strings.Contains(out, bad[0]) {
			t.Errorf("%v: exit %d, %s; want a refusal that names the flag", bad, code, out)
		}
	}
}

// The list sends no write to the store, the store probe of a writing command
// included, counted at the command.
func TestNamedListSendsNoWrite(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	master, _ := countMaster(t)
	counted := &countedStore{memChunkStore: store}
	prev := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return counted, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prev })
	if code, _, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "268435456"); code != 0 {
		t.Fatalf("create: %d %s", code, out)
	}
	before := counted.writes.Load()
	if before == 0 {
		t.Fatal("the counter saw no write of a create: it counts nothing")
	}
	if code, doc, out := namedList(t, master); code != 0 || len(doc.Volumes) != 1 {
		t.Fatalf("the list: exit %d, %s", code, out)
	}
	if n := counted.writes.Load() - before; n != 0 {
		t.Fatalf("the list sent %d writes to the store; want none", n)
	}
}
