package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

func TestManualCutProgressingBeyondFiveMinutesFinishesWithOneAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
		cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkUploadConcurrency: 1}
		fixture.Configure(&cfg)
		p, err := durable.NewDurableProvider(cfg, healthyView{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		st, err := p.EnsureStorage("v1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.RecoverVolume(context.Background(), "v1"); err != nil {
			t.Fatal(err)
		}
		fixture.Blobs.PutHook = func(ctx context.Context) error {
			select {
			case <-time.After(19 * time.Second):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for i := uint32(0); i < 16; i++ {
			if _, err = st.Write(i*16, bytes.Repeat([]byte{byte(i + 1)}, 4096)); err != nil {
				t.Fatal(err)
			}
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		began := time.Now()
		w := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1"}`, ""))
		var answer struct {
			CutLSN uint64 `json:"cutLSN"`
			Stats  struct {
				UploadedChunks int `json:"uploadedChunks"`
			} `json:"stats"`
		}
		if err = json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
			t.Fatal(err)
		}
		if w.Code != http.StatusOK || answer.CutLSN != 16 || answer.Stats.UploadedChunks != 16 || time.Since(began) <= 5*time.Minute {
			t.Fatalf("healthy progressing cut failed: elapsed=%s HTTP=%d answer=%s", time.Since(began), w.Code, w.Body.String())
		}
	})
}

// A volume without a birth: a cut that keeps finishing uploads for longer than its window (16 uploads of 19 s
// each, past 5 minutes) commits in one attempt, as the row above; then a bare detach (no timeout given, the
// detach's own 5 minutes) of the small tail written after it passes.
func TestALongCutThenABareDetachOfTheSmallTailPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
		cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkUploadConcurrency: 1}
		fixture.Configure(&cfg)
		p, err := durable.NewDurableProvider(cfg, healthyView{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		st, err := p.EnsureStorage("v1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.RecoverVolume(context.Background(), "v1"); err != nil {
			t.Fatal(err)
		}
		fixture.Blobs.PutHook = func(ctx context.Context) error {
			select {
			case <-time.After(19 * time.Second):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for i := uint32(0); i < 16; i++ {
			if _, err = st.Write(i*16, bytes.Repeat([]byte{byte(i + 1)}, 4096)); err != nil {
				t.Fatal(err)
			}
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		began := time.Now()
		w := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1"}`, ""))
		if w.Code != http.StatusOK || time.Since(began) <= 5*time.Minute {
			t.Fatalf("the long cut: elapsed=%s HTTP=%d answer=%s; want one attempt committed past 5 minutes", time.Since(began), w.Code, w.Body.String())
		}
		if _, err = st.Write(0, bytes.Repeat([]byte{0xee}, 4096)); err != nil { // the small tail: one chunk
			t.Fatal(err)
		}
		// The tail's uploads at 1 s each: a bare detach has one freeze budget (20 s by default) shared by the drain,
		// its final cut (three quarters) and the settlement; uploads that do not fit it abort the detach, retryable,
		// and the volume keeps serving.
		fixture.Blobs.PutHook = func(ctx context.Context) error {
			select {
			case <-time.After(time.Second):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		w = awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/detach", `{"volumeID":"v1"}`, ""))
		var answer struct {
			CutLSN uint64 `json:"cutLSN"`
		}
		if err = json.Unmarshal(w.Body.Bytes(), &answer); err != nil || w.Code != http.StatusOK || answer.CutLSN != 17 {
			t.Fatalf("the bare detach of the tail: HTTP=%d answer=%s; want 200 at LSN 17", w.Code, w.Body.String())
		}
	})
}

func TestManualCutCallTimeoutRetriesWithoutEndingTheWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, fixture, st, _ := limitVolume(t)
		calls := 0
		fixture.Blobs.PutHook = func(ctx context.Context) error {
			calls++
			if calls == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}
		if _, err := st.Write(0, bytes.Repeat([]byte{7}, 4096)); err != nil {
			t.Fatal(err)
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		began := time.Now()
		w := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":120000}`, ""))
		if w.Code != http.StatusOK || time.Since(began) < 30*time.Second || time.Since(began) >= 2*time.Minute {
			t.Fatalf("a per-call expiry ended a healthy window: elapsed=%s HTTP=%d body=%s", time.Since(began), w.Code, w.Body.String())
		}
	})
}

func TestManualCutSilenceReturnsTypedStallAtItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, fixture, st, _ := limitVolume(t)
		fixture.Blobs.PutHook = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		if _, err := st.Write(0, bytes.Repeat([]byte{7}, 4096)); err != nil {
			t.Fatal(err)
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		began := time.Now()
		w := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":2000}`, ""))
		var body struct {
			Code      string `json:"code"`
			Retryable bool   `json:"retryable"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if time.Since(began) != 2*time.Second || w.Code != http.StatusServiceUnavailable || body.Code != "cut_stalled" || !body.Retryable {
			t.Fatalf("stall: elapsed=%s HTTP=%d body=%s", time.Since(began), w.Code, w.Body.String())
		}
	})
}

// A manual cut that stalls ends its session with its one completed upload
// (nothing crosses an attempt); the retry uploads both chunks again and
// reports its own counters, and the next cut inherits nothing.
func TestManualCutStallRetryRedoesItsUploadsAndReportsAttemptCounters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, fixture, st, _ := limitVolume(t)
		var calls atomic.Uint64
		retry := false
		fixture.Blobs.PutHook = func(ctx context.Context) error {
			ticket := calls.Add(1)
			if retry {
				return nil
			}
			if ticket == 1 {
				select {
				case <-time.After(500 * time.Millisecond):
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			<-ctx.Done()
			return ctx.Err()
		}
		for _, lba := range []uint32{0, 16} {
			if _, err := st.Write(lba, bytes.Repeat([]byte{byte(lba + 1)}, 4096)); err != nil {
				t.Fatal(err)
			}
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		began := time.Now()
		failed := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":2000}`, ""))
		var failure struct {
			Code string `json:"code"`
		}
		json.Unmarshal(failed.Body.Bytes(), &failure)
		if failed.Code != 503 || failure.Code != "cut_stalled" || time.Since(began) != 2500*time.Millisecond || fixture.Blobs.Puts() != 1 {
			t.Fatalf("completed upload did not renew its window: elapsed=%s body=%s puts=%d", time.Since(began), failed.Body.String(), fixture.Blobs.Puts())
		}
		retry = true
		answer := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":2000}`, ""))
		var success struct {
			Stats struct {
				UploadedChunks   int `json:"uploadedChunks"`
				StagedChunksUsed int `json:"stagedChunksUsed"`
			} `json:"stats"`
		}
		if err := json.Unmarshal(answer.Body.Bytes(), &success); err != nil {
			t.Fatal(err)
		}
		if answer.Code != 200 || success.Stats.UploadedChunks != 2 || success.Stats.StagedChunksUsed != 0 {
			t.Fatalf("retry attempt counters: HTTP=%d body=%s", answer.Code, answer.Body.String())
		}
		noop := awaitManualCutAnswer(t, server, serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":2000}`, ""))
		if err := json.Unmarshal(noop.Body.Bytes(), &success); err != nil {
			t.Fatal(err)
		}
		if noop.Code != 200 || success.Stats.UploadedChunks != 0 {
			t.Fatalf("next cut inherited old uploads: HTTP=%d body=%s", noop.Code, noop.Body.String())
		}
	})
}

func TestManualCutTimedOutCallsDoNotRenewProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, fixture, st, _ := limitVolume(t)
		calls := 0
		fixture.Blobs.PutHook = func(ctx context.Context) error { calls++; <-ctx.Done(); return ctx.Err() }
		if _, err := st.Write(0, bytes.Repeat([]byte{7}, 4096)); err != nil {
			t.Fatal(err)
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		req := httptest.NewRequest(http.MethodPost, "/chunk/cut", strings.NewReader(`{"volumeID":"v1","timeoutMs":90000}`)).WithContext(ctx)
		req.RemoteAddr = "127.0.0.1:1"
		w := httptest.NewRecorder()
		began := time.Now()
		server.chunkMux().ServeHTTP(w, req)
		w = awaitManualCutAnswer(t, server, w)
		var body struct {
			Code string `json:"code"`
		}
		json.Unmarshal(w.Body.Bytes(), &body)
		if time.Since(began) != 90*time.Second || body.Code != "cut_stalled" || calls < 2 {
			t.Fatalf("timeouts renewed the window: elapsed=%s calls=%d HTTP=%d body=%s", time.Since(began), calls, w.Code, w.Body.String())
		}
	})
}

// The initial call is bounded even when healthy work outlives its window.
// Subsequent requests only observe its returned identity.
func awaitManualCutAnswer(t *testing.T, s *StatusServer, w *httptest.ResponseRecorder) *httptest.ResponseRecorder {
	t.Helper()
	if w.Code != http.StatusAccepted {
		return w
	}
	var admission struct {
		ID string `json:"cutID"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &admission); err != nil || admission.ID == "" {
		t.Fatalf("invalid admission: %s", w.Body.String())
	}
	for i := 0; i < 10000; i++ {
		synctest.Wait()
		w = serve(t, s, http.MethodGet, "/chunk/cut?volumeID=v1&cutID="+admission.ID, "", "")
		if w.Code != http.StatusAccepted {
			return w
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("terminal cut answer never arrived")
	return nil
}
