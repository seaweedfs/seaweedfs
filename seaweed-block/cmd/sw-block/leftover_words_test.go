package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// A word left after the flags is refused by every chunk command before anything is read or sent: Go's flag parser
// stops at the first word that is not a flag, so the flags after it would be dropped in silence (a later --chunk-path
// or --frozen, say) and the command would act on what the user did not name. Each case puts a stray word before a
// flag that matters; each is refused bad_request, exit 2, with no filer dialed, no volume resolved at the master and
// no request sent to a process (the master included).
func TestEveryChunkCommandRefusesAWordLeftAfterItsFlags(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	var dials, resolves, asked atomic.Int64
	prevDial, prevResolve, prevRestore := dialChunkFiler, resolveVolumeID, restoreCreateRPC
	dialChunkFiler = func(addr string, tls link.TLSFiles) (chunkstore.Filer, func() error, error) {
		dials.Add(1)
		return prevDial(addr, tls)
	}
	resolveVolumeID = func(ctx context.Context, master, name string) (layout.VolumeID, error) {
		resolves.Add(1)
		return prevResolve(ctx, master, name)
	}
	restoreCreateRPC = func(ctx context.Context, master string, req *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
		resolves.Add(1) // a request to the master, as a resolution is
		return prevRestore(ctx, master, req)
	}
	t.Cleanup(func() { dialChunkFiler, resolveVolumeID, restoreCreateRPC = prevDial, prevResolve, prevRestore })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { asked.Add(1) }))
	defer srv.Close()
	const at = "0123456789abcdef0123456789abcdef,1"
	for _, c := range []struct {
		name string
		args []string
	}{
		{"snapshots", []string{"snapshots", "--master", "m:1", "--volume", "v", "stray", "--chunk-filer", "f:1"}},
		{"show", []string{"show", "--master", "m:1", "--volume", "v", "stray", "--chunk-filer", "f:1"}},
		{"usage", []string{"usage", "--master", "m:1", "--volume", "v", "stray", "--chunk-filer", "f:1"}},
		{"release", []string{"release", "--master", "m:1", "--source", "v", "--target", "t", "stray", "--chunk-filer", "f:1"}},
		{"retain", []string{"retain", "--master", "m:1", "--volume", "v", "stray", "--dry-run", "--chunk-filer", "f:1"}},
		{"restore", []string{"restore", "--master", "m:1", "--source", "v", "--snapshot", "s", "--target", "t", "stray", "--chunk-filer", "f:1"}},
		{"volume-delete", []string{"volume-delete", "--master", "m:1", "--volume", "v", "stray", "--chunk-path", "/elsewhere", "--chunk-filer", "f:1"}},
		{"snapshot-delete, catalog", []string{"snapshot-delete", "--master", "m:1", "--volume", "v", "--name", "s", "stray", "--chunk-filer", "f:1"}},
		{"snapshot-delete, holder", []string{"snapshot-delete", "--volume", "n", "--name", "s", "--gen", "3", "--status-addr", srv.URL, "stray", "--at", at}},
		{"named-create", []string{"named-create", "--name", "n", "--size-bytes", "1048576", "stray", "--chunk-path", "/elsewhere", "--chunk-filer", "f:1"}},
		{"named-delete", []string{"named-delete", "--name", "n", "--at", at, "stray", "--chunk-path", "/elsewhere", "--chunk-filer", "f:1"}},
		{"named-publish", []string{"named-publish", "--name", "n", "--at", at, "stray", "--chunk-filer", "f:1"}},
		{"named-start-from", []string{"named-start-from", "--name", "n", "--image", "i", "stray", "--chunk-filer", "f:1"}},
		{"named-images", []string{"named-images", "--chunk-filer", "f:1", "stray", "--chunk-path", "/elsewhere"}},
		{"named-list", []string{"named-list", "--chunk-filer", "f:1", "stray", "--state", "deleting"}},
		{"named-restore-show", []string{"named-restore-show", "--name", "n", "stray", "--chunk-filer", "f:1"}},
		{"detach, named", []string{"detach", "--volume", "n", "--named-volume", "n", "--at", at, "--chunk-filer", "f:1", "--status-addr", srv.URL, "stray", "--frozen", "--freeze-started-at-ns", "1"}},
		{"detach, plain", []string{"detach", "--plain", "--volume", "v", "--status-addr", srv.URL, "stray", "--timeout", "1s"}},
		{"detach", []string{"detach", "--volume", "v", "--status-addr", srv.URL, "stray", "--timeout", "1s"}},
		{"cut", []string{"cut", "--volume", "n", "--status-addr", srv.URL, "stray", "--at", at}},
		{"snapshot", []string{"snapshot", "--volume", "n", "--name", "s", "--status-addr", srv.URL, "stray", "--at", at}},
	} {
		t.Run(c.name, func(t *testing.T) {
			d0, r0, a0 := dials.Load(), resolves.Load(), asked.Load()
			code, out, errOut := runChunkWithin(t, 30*time.Second, c.args...)
			if code != 2 || !strings.Contains(out+errOut, codeBadRequestCLI) || !strings.Contains(out+errOut, "every flag must come before them") {
				t.Errorf("exit %d %s %s; want bad_request, exit 2: every flag must come before them", code, strings.TrimSpace(out), strings.TrimSpace(errOut))
			}
			if d, r, a := dials.Load()-d0, resolves.Load()-r0, asked.Load()-a0; d != 0 || r != 0 || a != 0 {
				t.Errorf("filer dialed %d, volume resolved %d, process asked %d; want none", d, r, a)
			}
		})
	}
}
