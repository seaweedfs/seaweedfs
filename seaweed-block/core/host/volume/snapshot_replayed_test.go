package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"
)

func TestSnapshotReplayFlagDoesNotRewriteOutcome(t *testing.T) {
	ctx := context.Background()
	dp, f, s, head := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'X'}, 4096)); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	defer ctl.closeSnapshotOperations(ctx)
	server := chunkServer(t, ctl, true)
	body := `{"volumeID":"v1","name":"daily","requestID":"replay-flag"}`
	request := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/chunk/snapshot", bytes.NewBufferString(body))
		req.RemoteAddr = "127.0.0.1:5555"
		req.Header.Set("Prefer", "respond-async")
		w := httptest.NewRecorder()
		server.chunkMux().ServeHTTP(w, req)
		return w
	}
	first := request()
	if first.Code != http.StatusAccepted {
		t.Fatalf("first: %d %s", first.Code, first.Body)
	}
	var firstFields map[string]json.RawMessage
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		poll := serve(t, server, http.MethodGet, first.Header().Get("Location"), "", "")
		var answer struct {
			State  string          `json:"state"`
			Result json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(poll.Body.Bytes(), &answer); err != nil || poll.Code != http.StatusOK {
			t.Fatalf("poll: %v %d %s", err, poll.Code, poll.Body)
		}
		if answer.State == "succeeded" {
			raw := answer.Result
			if err := json.Unmarshal(raw, &firstFields); err != nil {
				t.Fatal(err)
			}
			if string(firstFields["replayed"]) != "false" {
				t.Fatalf("first result: %s", raw)
			}
			break
		}
		if answer.State == "refused" || answer.State == "stalled" {
			t.Fatalf("first: %+v", answer)
		}
		select {
		case <-deadline.C:
			t.Fatal("snapshot did not finish")
		case <-time.After(time.Millisecond):
		}
	}
	st, _ := f.Catalog.Store(f.Ref)
	before, found, err := st.ReadSnapshotOperation(ctx, "replay-flag", "create")
	if err != nil || !found {
		t.Fatal(err)
	}
	beforeHead := head()
	for i := 0; i < 2; i++ {
		w := request()
		var envelope struct {
			Result map[string]json.RawMessage `json:"result"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || w.Code != http.StatusAccepted {
			t.Fatalf("replay: %v %d %s", err, w.Code, w.Body)
		}
		answer := envelope.Result
		for key, value := range firstFields {
			if key != "replayed" && !bytes.Equal(value, answer[key]) {
				t.Errorf("replay changed %s: %s -> %s", key, value, answer[key])
			}
		}
		if string(answer["replayed"]) != "true" {
			t.Errorf("repeat %d has replayed=%s: %s", i, answer["replayed"], w.Body)
		}
	}
	after, found, err := st.ReadSnapshotOperation(ctx, "replay-flag", "create")
	if err != nil || !found || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(beforeHead, head()) {
		t.Fatalf("replay changed durable facts: before=%+v after=%+v err=%v", before, after, err)
	}
}
