package volume

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The disk does not answer, and the store keeps its lock meanwhile. /status needs
// that lock and hangs. The question for the door and a save do not: the door is
// told, the save comes to its sync, and a second one hears that it is busy.
func TestRightsCallsWhileTheDiskHangs(t *testing.T) {
	for what, hang := range map[string]func(ws *storage.WALStore, write func(), g *waits.Gate){
		"in a sync of the flusher": func(ws *storage.WALStore, write func(), g *waits.Gate) {
			// Only a checkpoint is published under the store's lock. The
			// committer's and the idle flusher's publications are not.
			ws.WrapSyncForTest(func(sync func() error) error {
				stack := make([]byte, 64<<10)
				if strings.Contains(string(stack[:runtime.Stack(stack, false)]), ".publishCheckpointV3(") {
					g.Arrive()
				}
				return sync()
			})
			go func() { // the flusher may hang before this is through
				write()
				_, _ = ws.Sync() // it takes only what is synced
			}()
		},
		"in a write of the guest": func(ws *storage.WALStore, write func(), g *waits.Gate) {
			ws.HoldWALWritesForTest(g.Arrive)
			go write()
		},
	} {
		t.Run(what, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), time.Minute)
			defer cancel()
			fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
			cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16}
			fixture.Configure(&cfg)
			dp, err := durable.NewDurableProvider(cfg, healthyView{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = dp.Close() })
			store, err := dp.EnsureStorage("v1")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := dp.RecoverVolume(ctx, "v1"); err != nil {
				t.Fatal(err)
			}
			b, err := dp.Open(ctx, "v1")
			if err != nil {
				t.Fatal(err)
			}
			write := func() { _, _ = b.Write(context.Background(), 4096, make([]byte, 4096)) }
			write()
			if _, err := dp.CutVolume(ctx, "v1", 0); err != nil {
				t.Fatal(err)
			}
			tg := nvme.NewTarget(nvme.TargetConfig{ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return waits.Listen(t), nil }, SubsysNQN: "nqn.2026-12.example:v1", VolumeID: "v1", Provider: dp, Logger: log.New(io.Discard, "", 0)})
			tg.UseRights(dp.ServingGate("v1"), t.TempDir(), "v1", "c1")
			if _, err := tg.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tg.Close() })
			s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
			s.EnableChunkControlEndpoint()
			s.SetDurableStatusSource(dp)
			s.SetChunkControl(NewChunkControl(dp, fixture.Catalog, fixture.Ref))
			s.SetVolumeRights(tg)
			call := func(method, path, body string) <-chan *httptest.ResponseRecorder {
				req := httptest.NewRequest(method, path, strings.NewReader(body))
				req.RemoteAddr = "127.0.0.1:5555"
				w, c := httptest.NewRecorder(), make(chan *httptest.ResponseRecorder, 1)
				go func() {
					if path == "/status?volume=v1" {
						s.handleStatus(w, req)
					} else {
						s.chunkMux().ServeHTTP(w, req)
					}
					c <- w
				}()
				return c
			}
			soon := func(what string, c <-chan *httptest.ResponseRecorder) *httptest.ResponseRecorder {
				t.Helper()
				ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				w, err := waits.Recv(ctx, what, c)
				if err != nil {
					t.Fatal(err)
				}
				return w
			}
			door := func() string {
				t.Helper()
				var a struct{ Right, Door string }
				if w := soon("the answer for the door", call(http.MethodGet, "/chunk/attach?volume=v1", "")); w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &a) != nil || a.Right != "c1.1" {
					t.Fatalf("the question for the door: %d %s", w.Code, w.Body)
				}
				return a.Door
			}
			if w := soon("the attach", call(http.MethodPost, "/chunk/attach", `{"volumeID":"v1","expect":"none","host":"vm-a"}`)); w.Code != http.StatusOK {
				t.Fatalf("setup: the attach: %d %s", w.Code, w.Body)
			}

			gate := waits.NewGate(t)
			hang(store.(*storage.WALStore), write, gate)
			if err := gate.Arrived(ctx, "the disk hangs"); err != nil {
				t.Fatal(err)
			}
			status := call(http.MethodGet, "/status?volume=v1", "")
			if err := waits.Absent(ctx, "an answer of /status", 200*time.Millisecond, func() bool { return len(status) > 0 }); err != nil {
				t.Fatalf("setup: the store's lock is free, so this shows nothing: %v", err)
			}
			if d := door(); d != nvme.DoorOpen {
				t.Errorf("before the save the door is %q", d)
			}
			first := call(http.MethodPost, "/chunk/save", `{"volumeID":"v1","right":"c1.1"}`)
			if err := waits.Poll(ctx, "the save closes the door", 5*time.Millisecond, func(context.Context) (bool, error) { return door() == nvme.DoorClosed, nil }); err != nil {
				t.Fatal(err)
			}
			if w := soon("the second save", call(http.MethodPost, "/chunk/save", `{"volumeID":"v1","right":"c1.1"}`)); !strings.Contains(w.Body.String(), "attach_busy") {
				t.Errorf("a second save: %d %s; want attach_busy", w.Code, w.Body)
			}
			if len(first) > 0 || len(status) > 0 {
				t.Error("the save or /status was answered while the disk hung")
			}
			gate.Release()
			if w := soon("the save, when the disk is back", first); w.Code != http.StatusOK || door() != nvme.DoorSaved {
				t.Errorf("the save, when the disk is back: %d %s", w.Code, w.Body)
			}
			soon("/status, when the disk is back", status)
		})
	}
}
