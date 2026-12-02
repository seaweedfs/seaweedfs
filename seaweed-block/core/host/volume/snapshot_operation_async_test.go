package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

type snapshotOperationSingleWorkerProvider struct {
	*durable.DurableProvider
	calls atomic.Int32
}

func (p *snapshotOperationSingleWorkerProvider) SnapshotVolume(ctx context.Context, volume, name string, meta layout.SnapshotMeta) (layout.Head, error) {
	if p.calls.Add(1) != 1 {
		return layout.Head{}, errors.New("second worker entered snapshot provider")
	}
	return p.DurableProvider.SnapshotVolume(ctx, volume, name, meta)
}

func TestSnapshotOperationSynchronousRetryDoesNotDuplicateAsyncWorker(t *testing.T) {
	ctx := context.Background()
	dp, f, s, head := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	f.Blobs.PutHook = func(ctx context.Context) error { entered <- struct{}{}; <-ctx.Done(); return ctx.Err() }
	p := &snapshotOperationSingleWorkerProvider{DurableProvider: dp}
	ctl := NewChunkControl(p, f.Catalog, f.Ref).(*chunkControl)
	t.Cleanup(func() {
		closing, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := ctl.closeSnapshotOperations(closing); err != nil {
			t.Error(err)
		}
	})
	req := ChunkSnapshotRequest{Name: "daily", RequestID: "single-worker"}
	if _, err := ctl.startSnapshotOperation(ctx, "v1", req); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("async worker did not enter upload")
	}
	st, _ := f.Catalog.Store(f.Ref)
	before, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
	if err != nil || !found {
		t.Fatal(err)
	}
	h := head()
	_, err = ctl.Snapshot(ctx, "v1", req)
	if !errors.Is(err, chunkstore.ErrSnapshotOperationOwner) {
		t.Fatalf("in-flight synchronous retry did not refuse typed/retryably: %v", err)
	}
	_, _, retryable := chunkErrorCode(err)
	if !retryable {
		t.Fatal("in-flight refusal is terminal")
	}
	changed := req
	changed.Name = "other"
	if _, err = ctl.Snapshot(ctx, "v1", changed); !errors.Is(err, chunkstore.ErrSnapshotOperationIntent) {
		t.Fatalf("in-flight changed intent lost conflict: %v", err)
	}
	after, _, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
	if err != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(h, head()) || p.calls.Load() != 1 {
		t.Fatalf("retry changed receipt/HEAD or ran duplicate worker: calls=%d err=%v", p.calls.Load(), err)
	}
}

func TestSnapshotOperationChangedIntentHTTPConflictBeforeWrite(t *testing.T) {
	ctx := context.Background()
	dp, f, _, head := limitVolume(t)
	ctl := NewChunkControl(dp, f.Catalog, f.Ref)
	if _, err := ctl.Snapshot(ctx, "v1", ChunkSnapshotRequest{Name: "daily", RequestID: "http-conflict"}); err != nil {
		t.Fatal(err)
	}
	server := chunkServer(t, ctl, true)
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	before := head()
	r := httptest.NewRequest(http.MethodPost, "/chunk/snapshot", bytes.NewBufferString(`{"volumeID":"v1","name":"other","requestID":"http-conflict"}`))
	r.RemoteAddr = "127.0.0.1:4444"
	r.Header.Set("Prefer", "respond-async")
	w := httptest.NewRecorder()
	server.chunkMux().ServeHTTP(w, r)
	var answer struct {
		Code      string `json:"code"`
		Retryable bool   `json:"retryable"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusConflict || answer.Code != "operation_conflict" || answer.Retryable {
		t.Fatalf("intent refusal: %d %s", w.Code, w.Body.String())
	}
	after := head()
	if !reflect.DeepEqual(before, after) {
		t.Fatal("changed intent wrote HEAD")
	}
}

func TestSnapshotOperationAsyncAdmissionOwnsWorkerAndPollIsReadOnly(t *testing.T) {
	ctx := context.Background()
	dp, f, s, head := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	var uploads atomic.Int32
	f.Blobs.PutHook = func(ctx context.Context) error {
		uploads.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	server := chunkServer(t, NewChunkControl(dp, f.Catalog, f.Ref), true)
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	requestCtx, cancel := context.WithCancel(ctx)
	req := httptest.NewRequest(http.MethodPost, "/chunk/snapshot", bytes.NewBufferString(`{"volumeID":"v1","name":"daily","requestID":"async-id"}`)).WithContext(requestCtx)
	req.RemoteAddr = "127.0.0.1:4444"
	req.Header.Set("Prefer", "respond-async")
	response := httptest.NewRecorder()
	returned := make(chan struct{})
	go func() { defer close(returned); server.chunkMux().ServeHTTP(response, req) }()
	select {
	case <-returned:
	case <-time.After(time.Second):
		cancel()
		select {
		case <-returned:
		case <-time.After(3 * time.Second):
			t.Error("request did not join after cancellation")
		}
		t.Fatal("async admission waited for snapshot work")
	}
	cancel() // Losing the HTTP observer must not cancel server-owned work.
	if response.Code != 202 || response.Header().Get("Location") == "" {
		t.Fatalf("admission: status=%d body=%s", response.Code, response.Body.String())
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("worker did not enter real upload")
	}
	st, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	before, found, err := st.ReadSnapshotOperation(ctx, "async-id", "create")
	if err != nil || !found || before.State != "running" {
		t.Fatalf("intent: found=%v receipt=%+v err=%v", found, before, err)
	}
	h := head()
	for i := 0; i < 3; i++ {
		w := serve(t, server, http.MethodGet, response.Header().Get("Location"), "", "")
		var answer struct {
			ID    string `json:"operation_id"`
			State string `json:"state"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil || w.Code != 200 || answer.ID != "async-id" || answer.State != "running" {
			t.Fatalf("poll: status=%d body=%s err=%v", w.Code, w.Body.String(), err)
		}
	}
	after, _, err := st.ReadSnapshotOperation(ctx, "async-id", "create")
	if err != nil || after.Revision != before.Revision || uploads.Load() != 1 || head().Gen != h.Gen {
		t.Fatalf("poll advanced work: revision=%d/%d uploads=%d err=%v", before.Revision, after.Revision, uploads.Load(), err)
	}
	stopCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err := server.Close(stopCtx); err != nil {
		t.Fatalf("worker did not cancel and join: %v", err)
	}
	stopped, _, err := st.ReadSnapshotOperation(ctx, "async-id", "create")
	if err != nil || stopped.State != "stalled" {
		t.Fatalf("shutdown must preserve nonterminal intent: state=%s err=%v", stopped.State, err)
	}
}

func TestSnapshotOperationAsyncMissingHeadRefuses(t *testing.T) {
	ctx := context.Background()
	dp, f, _, _ := limitVolume(t)
	if err := f.Filer.DeleteEntry(ctx, "/provider-test/"+f.Ref.Dir(), layout.HeadName, nil); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	defer ctl.closeSnapshotOperations(ctx)
	_, err := ctl.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "daily", RequestID: "absent-async"})
	if !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("absent HEAD admitted an async operation: %v", err)
	}
	st, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := st.ReadSnapshotOperation(ctx, "absent-async", "create"); err != nil || found {
		t.Fatalf("missing target persisted an async intent: found=%v err=%v", found, err)
	}
}

func TestSnapshotOperationAsyncCompletesAndReplaysAfterExecutorRestart(t *testing.T) {
	ctx := context.Background()
	dp, f, s, head := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	defer ctl.closeSnapshotOperations(ctx)
	request := ChunkSnapshotRequest{Name: "daily", RequestID: "async-replay"}
	admitted, err := ctl.startSnapshotOperation(ctx, "v1", request)
	if err != nil {
		t.Fatal(err)
	}
	var original json.RawMessage
	bound := time.NewTimer(5 * time.Second)
	defer bound.Stop()
	for {
		op, err := ctl.readSnapshotOperation(ctx, "v1", request.RequestID, "create", admitted.VolumeID.String())
		if err != nil {
			t.Fatal(err)
		}
		if op.State == "succeeded" {
			original = append(json.RawMessage(nil), op.Result...)
			break
		}
		if op.State == "refused" || op.State == "stalled" {
			t.Fatalf("async attempt did not succeed: %+v", op)
		}
		select {
		case <-bound.C:
			t.Fatal("async operation did not finish")
		case <-time.After(time.Millisecond):
		}
	}
	if err := ctl.closeSnapshotOperations(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := removeOperationSnapshotFixture(t, ctx, f.Catalog, f.Ref, "daily"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, bytes.Repeat([]byte{'B'}, 4096)); err != nil {
		t.Fatal(err)
	}
	before := head()
	restarted := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	defer restarted.closeSnapshotOperations(ctx)
	replay, err := restarted.startSnapshotOperation(ctx, "v1", request)
	if err != nil || replay.State != "succeeded" || !bytes.Equal(replay.Result, original) || head().Gen != before.Gen {
		t.Fatalf("executor restart lost the original outcome: receipt=%+v err=%v", replay, err)
	}
	if _, err := restarted.readSnapshotOperation(ctx, "v1", request.RequestID, "create", "00000000000000000000000000000001"); !errors.Is(err, layout.ErrIdentity) {
		t.Fatalf("foreign target handle was answered: %v", err)
	}
}

func TestSnapshotOperationAsyncQueueCapacityRefusesBeforeIntent(t *testing.T) {
	ctx := context.Background()
	dp, f, s, _ := limitVolume(t)
	ctl := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	defer ctl.closeSnapshotOperations(ctx)
	terminalRequest := ChunkSnapshotRequest{Name: "finished", RequestID: "terminal-replay"}
	if _, err := ctl.Snapshot(ctx, "v1", terminalRequest); err != nil {
		t.Fatal(err)
	}
	terminalStore, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	terminalReceipt, found, err := terminalStore.ReadSnapshotOperation(ctx, terminalRequest.RequestID, "create")
	if err != nil || !found {
		t.Fatalf("terminal handle seed: found=%v err=%v", found, err)
	}
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	f.Blobs.PutHook = func(ctx context.Context) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	for i := 0; i < 4096; i++ {
		req := ChunkSnapshotRequest{Name: fmt.Sprintf("q-%d", i), RequestID: fmt.Sprintf("pending-%d", i)}
		if _, err := ctl.startSnapshotOperation(ctx, "v1", req); err != nil {
			t.Fatalf("pending %d: %v", i, err)
		}
		if i == 0 {
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("first worker did not enter upload")
			}
		}
		if i == 4094 {
			if _, err := ctl.startSnapshotOperation(ctx, "v1", terminalRequest); err != nil {
				t.Fatalf("retained terminal replay consumed capacity: %v", err)
			}
		}
	}
	_, err = ctl.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "overflow", RequestID: "overflow"})
	var busy *chunkstore.CatalogError
	if !errors.As(err, &busy) || busy.Code != "operation_capacity" || !busy.Retryable {
		t.Fatalf("4097th pending operation was not refused retryably: %v", err)
	}
	store, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.ReadSnapshotOperation(ctx, "overflow", "create"); err != nil || found {
		t.Fatalf("capacity refusal persisted a new intent: found=%v err=%v", found, err)
	}
	if _, err := ctl.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "q-0", RequestID: "pending-0"}); err != nil {
		t.Fatalf("duplicate consumed capacity: %v", err)
	}
	// The last new admission retired this oldest terminal record. It is no
	// longer a retained replay; the all-pending durable/queue bound applies.
	if _, found, err := store.ReadSnapshotOperation(ctx, terminalRequest.RequestID, "create"); err != nil || found {
		t.Fatalf("oldest terminal receipt was not retired: found=%v err=%v", found, err)
	}
	server := chunkServer(t, ctl, true)
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	response := serve(t, server, http.MethodGet, snapshotOperationLocation("v1", terminalReceipt), "", "")
	var retired chunkErrorBody
	if err := json.Unmarshal(response.Body.Bytes(), &retired); err != nil || response.Code != http.StatusGone || retired.Code != "operation_retired" || retired.Retryable {
		t.Fatalf("retired handle did not give typed final answer: %d %s err=%v", response.Code, response.Body.String(), err)
	}
	if _, err := ctl.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "changed", RequestID: "pending-0"}); !errors.Is(err, chunkstore.ErrSnapshotOperationIntent) {
		t.Fatalf("capacity masked changed intent: %v", err)
	}
}

func TestSnapshotOperationControlReplacementJoinsAndCannotReopenStoppedOwner(t *testing.T) {
	ctx := context.Background()
	dp, f, s, _ := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	entered, exited := make(chan struct{}, 1), make(chan struct{})
	f.Blobs.PutHook = func(ctx context.Context) error { entered <- struct{}{}; <-ctx.Done(); close(exited); return ctx.Err() }
	old := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	server := chunkServer(t, old, true)
	t.Cleanup(func() { _ = server.Close(ctx) })
	if _, err := old.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "daily", RequestID: "replaced"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("old worker never started")
	}
	next := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	server.SetChunkControl(next)
	select {
	case <-exited:
	default:
		t.Fatal("replacement returned before old worker left its borrowed upload")
	}
	if _, err := old.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "other", RequestID: "old-owner"}); !errors.Is(err, storage.ErrChunkLayerClosed) {
		t.Fatalf("old owner remained active: %v", err)
	}
	if err := server.StopSnapshotOperations(ctx); err != nil {
		t.Fatal(err)
	}
	afterStop := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	server.SetChunkControl(afterStop)
	if _, err := afterStop.startSnapshotOperation(ctx, "v1", ChunkSnapshotRequest{Name: "other", RequestID: "after-stop"}); !errors.Is(err, storage.ErrChunkLayerClosed) {
		t.Fatalf("replacement reopened a stopped process owner: %v", err)
	}
	store, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.ReadSnapshotOperation(ctx, "after-stop", "create"); err != nil || found {
		t.Fatalf("stopped process admitted an intent: found=%v err=%v", found, err)
	}
}

func TestSnapshotOperationCloseAlsoJoinsLegacySynchronousRequest(t *testing.T) {
	ctx := context.Background()
	dp, f, s, _ := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	f.Blobs.PutHook = func(ctx context.Context) error { entered <- struct{}{}; <-ctx.Done(); return ctx.Err() }
	ctl := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	caller, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := ctl.Snapshot(caller, "v1", ChunkSnapshotRequest{Name: "daily", RequestID: "legacy-borrow"})
		done <- err
	}()
	joined := false
	defer func() {
		cancel()
		if !joined {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("legacy caller did not join")
			}
		}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("legacy request never borrowed storage")
	}
	closing, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err := ctl.closeSnapshotOperations(closing); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		joined = true
		if err == nil {
			t.Fatal("canceled legacy attempt answered success")
		}
	case <-time.After(time.Second):
		t.Fatal("close returned while a synchronous request still borrowed storage")
	}
}
