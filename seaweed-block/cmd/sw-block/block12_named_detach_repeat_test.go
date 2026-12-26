package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// reclaimNamed claims a Detached named record at its exact version, as the
// next start does (epoch + 1), and returns the Live record.
func reclaimNamed(t *testing.T, store *memChunkStore, v chunkstore.VolumeRef, claim string) layout.Head {
	t.Helper()
	ctx := context.Background()
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	cur, _, err := s.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	h, err := layout.StartAt(ctx, s, "s/r", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: claim, Fresh: true, Position: cur.Position, CanStartFrom: anyStart}, layout.At{VolumeID: cur.VolumeID, Gen: cur.Gen})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func namedRecord(t *testing.T, store *memChunkStore, name string) layout.Head {
	t.Helper()
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	_, h, err := cat.OpenNamed(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// A REPEATED DETACH OF A NAMED VOLUME: the process is
// gone after its own detach, so a repeat with the same token READS the
// record, writes nothing, asks no process, and answers the same done with
// the sealed (id, generation), but only when the record is Detached at the
// token's id AND ITS EPOCH (a detach keeps the epoch). After a later
// incarnation claimed and detached it, the old token's repeat must not
// report that later seal as its own: a final refusal showing the record.
// A record Live at the token's incarnation is a running holder: the
// request goes to it.
func TestBlock12NamedDetachRepeatReadsTheRecordAndMatchesItsEpoch(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliNamedVolume(t, store, "n") // claimed at epoch 1, detached
	var asked atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"volumeID":"n","cutLSN":1,"headGen":9,"headEpoch":3,"lastWrittenLSN":1}`))
	}))
	defer srv.Close()
	id := v.ID.String()
	detach := func(epoch uint64) (int, string) {
		code, out, errOut := runChunkWithin(t, 30*time.Second, "detach", "--volume", "n", "--named-volume", "n", "--at", id+","+strconv.FormatUint(epoch, 10),
			"--chunk-filer", "filer:18888", "--status-addr", srv.URL, "--timeout", "2s")
		return code, out + errOut
	}
	sealedOf := func(out string) string {
		var a struct {
			Sealed string `json:"sealed"`
		}
		_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &a)
		return a.Sealed
	}

	first := namedRecord(t, store, "n")
	if first.State != layout.StateDetached || first.Epoch != 1 {
		t.Fatalf("fixture: record %s at epoch %d, want detached at 1", first.State, first.Epoch)
	}
	want := id + "," + strconv.FormatUint(first.Gen, 10)
	code, out := detach(1)
	if code != 0 || sealedOf(out) != want || asked.Load() != 0 {
		t.Fatalf("repeat with its own token: %d %s, process asked %d times; want exit 0, sealed %s, no process asked", code, out, asked.Load(), want)
	}
	if h := namedRecord(t, store, "n"); h.Gen != first.Gen {
		t.Fatalf("the repeat wrote: generation %d -> %d", first.Gen, h.Gen)
	}

	// A later incarnation claims (epoch 2) and detaches.
	reclaimNamed(t, store, v, "k2")
	cliDetach(t, store, v)
	later := namedRecord(t, store, "n")
	if later.State != layout.StateDetached || later.Epoch != 2 {
		t.Fatalf("fixture: record %s at epoch %d, want detached at 2", later.State, later.Epoch)
	}
	code, out = detach(1)
	if code == 0 || sealedOf(out) != "" || strings.Contains(out, "sealed") || asked.Load() != 0 {
		t.Fatalf("old token after a later detach: %d %s (asked %d); want a refusal, no seal reported, no process asked", code, out, asked.Load())
	}
	if !strings.Contains(out, "epoch 2") || !strings.Contains(out, "generation "+strconv.FormatUint(later.Gen, 10)) {
		t.Fatalf("the refusal does not show the record (epoch 2, generation %d): %s", later.Gen, out)
	}
	if code, out = detach(2); code != 0 || sealedOf(out) != id+","+strconv.FormatUint(later.Gen, 10) {
		t.Fatalf("the later token's repeat: %d %s, want its own seal", code, out)
	}
	if h := namedRecord(t, store, "n"); h.Gen != later.Gen {
		t.Fatalf("a repeat wrote: generation %d -> %d", later.Gen, h.Gen)
	}

	// Live at the token's incarnation: the holder is asked.
	reclaimNamed(t, store, v, "k3")
	if code, out = detach(3); code != 0 || asked.Load() != 1 {
		t.Fatalf("live at the token: %d %s, process asked %d times; want the request sent once", code, out, asked.Load())
	}
}

// A named detach's flags are checked before its record is read: a command
// line the holder would refuse is refused as well when the record already
// shows the seal, never answered ALREADY_DETACHED with exit 0.
func TestBlock12NamedDetachChecksItsFlagsBeforeTheRecord(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliNamedVolume(t, store, "n")
	at := v.ID.String() + ",1"
	for _, extra := range [][]string{{"--frozen"}, {"--allow-over-budget"}, {"--freeze-started-at-ns", "1"}, {"--plain", "--timeout", "0s"}, {"--plain", "--frozen"}} {
		args := append([]string{"detach", "--volume", "n", "--named-volume", "n", "--at", at, "--chunk-filer", "filer:18888", "--status-addr", "127.0.0.1:1"}, extra...)
		code, out, errOut := runChunkWithin(t, 30*time.Second, args...)
		if code == 0 || strings.Contains(out, "ALREADY_DETACHED") || !strings.Contains(out+errOut, codeBadRequestCLI) {
			t.Fatalf("%v: exit %d %s %s; want the bad-request refusal, no seal answered", extra, code, out, errOut)
		}
	}
}

// A named holder serves the volume by its name, so a named detach whose
// --volume is another name is refused before the record is read: never
// another volume's seal answered under the --volume given.
func TestBlock12NamedDetachRefusesAnotherVolumeName(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliNamedVolume(t, store, "n")
	code, out, errOut := runChunkWithin(t, 30*time.Second, "detach", "--volume", "other", "--named-volume", "n", "--at", v.ID.String()+",1",
		"--chunk-filer", "filer:18888", "--status-addr", "127.0.0.1:1", "--timeout", "2s")
	if code == 0 || strings.Contains(out, "ALREADY_DETACHED") || !strings.Contains(out+errOut, codeBadRequestCLI) {
		t.Fatalf("exit %d %s %s; want the bad-request refusal, no seal answered", code, out, errOut)
	}
}

// A named detach with --frozen is refused before its record is read, with
// the holder's own reason frozen_detach_unsupported: the record already
// shows the seal, and a frozen detach is never answered ALREADY_DETACHED.
// Both a past and a future freeze origin are refused; no filer is dialed
// and the process is never asked.
func TestBlock12NamedFrozenDetachIsRefusedBeforeTheRecord(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliNamedVolume(t, store, "n") // claimed at epoch 1, detached
	var dials atomic.Int64
	prevDial := dialChunkFiler
	dialChunkFiler = func(addr string, tls link.TLSFiles) (chunkstore.Filer, func() error, error) {
		dials.Add(1)
		return prevDial(addr, tls)
	}
	t.Cleanup(func() { dialChunkFiler = prevDial })
	var asked atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { asked.Add(1) }))
	defer srv.Close()
	for _, o := range []struct {
		name   string
		origin time.Time
	}{{"past origin", time.Now().Add(-time.Minute)}, {"future origin", time.Now().Add(time.Hour)}} {
		t.Run(o.name, func(t *testing.T) {
			before, beforeAsked := dials.Load(), asked.Load()
			code, out, errOut := runChunkWithin(t, 30*time.Second, "detach", "--volume", "n", "--named-volume", "n", "--at", v.ID.String()+",1",
				"--frozen", "--freeze-started-at-ns", strconv.FormatInt(o.origin.UnixNano(), 10),
				"--chunk-filer", "filer:18888", "--status-addr", srv.URL, "--timeout", "2s")
			if code == 0 || strings.Contains(out, "ALREADY_DETACHED") || !strings.Contains(out+errOut, "frozen_detach_unsupported") {
				t.Errorf("exit %d %s %s; want frozen_detach_unsupported, no seal answered", code, out, errOut)
			}
			if d, a := dials.Load()-before, asked.Load()-beforeAsked; d != 0 || a != 0 {
				t.Errorf("the filer was dialed %d times and the process asked %d times; want neither", d, a)
			}
		})
	}
}
