package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// POST /chunk/save, and /chunk/attach with "wake": each reaches its own call of
// the target, and only with the volume's incarnation and a right. The code of an
// unknown call stays for a program that has none: a caller tells them apart by it.
func TestChunkSaveAndWakeAnswers(t *testing.T) {
	s, _, id := attachServer(t, &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3})
	at := `,"at":"` + id + `,3"`
	post := func(route, fields string) (int, map[string]any) {
		w := serve(t, s, http.MethodPost, route, `{"volumeID":"v1"`+fields+`}`, "")
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return w.Code, body
	}
	if status, body := post("/chunk/save", at+`,"right":"c.7"`); status != http.StatusNotFound || body["code"] != "not_found" {
		t.Errorf("save without rights: %d %v; want the answer of an unknown route", status, body)
	}
	f := &fakeRights{address: "127.0.0.1:4420", answer: nvme.AttachedHost{Right: "c.8", HostNQN: "n", HostID: "i"}}
	s.SetVolumeRights(f)
	for what, c := range map[string]struct {
		fields string
		status int
		code   string
	}{
		"no incarnation":      {`,"right":"c.7"`, http.StatusConflict, "named_request_unchecked"},
		"another incarnation": {`,"at":"` + id + `,2","right":"c.7"`, http.StatusConflict, "named_incarnation_mismatch"},
		"no right":            {at, http.StatusBadRequest, "bad_request"},
		"an unknown field":    {at + `,"right":"c.7","host":"vm-a"`, http.StatusBadRequest, "bad_request"},
	} {
		if status, body := post("/chunk/save", c.fields); status != c.status || body["code"] != c.code {
			t.Errorf("save with %s: %d %v; want %d %s", what, status, body, c.status, c.code)
		}
	}
	for what, c := range map[string]struct {
		fields string
		status int
		code   string
	}{
		"no incarnation":      {`,"expect":"c.7","host":"vm-a","wake":true`, http.StatusConflict, "named_request_unchecked"},
		"another incarnation": {`,"at":"` + id + `,2","expect":"c.7","host":"vm-a","wake":true`, http.StatusConflict, "named_incarnation_mismatch"},
		"no expect":           {at + `,"host":"vm-a","wake":true`, http.StatusBadRequest, "bad_request"},
		"no label":            {at + `,"expect":"c.7","wake":true`, http.StatusBadRequest, "bad_request"},
	} {
		status, body := post("/chunk/attach", c.fields)
		if status != c.status || body["code"] != c.code || strings.Contains(fmt.Sprint(body["message"]), "unknown field") {
			t.Errorf("wake with %s: %d %v; want %d %s", what, status, body, c.status, c.code)
		}
	}
	if w := serve(t, s, http.MethodGet, "/chunk/save?volume=v1", "", ""); w.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /chunk/save: %d %s; want 405", w.Code, w.Body)
	}
	if len(f.calls) != 0 {
		t.Fatalf("a refused request reached the target: %q", f.calls)
	}
	if status, body := post("/chunk/save", at+`,"right":"c.7","timeoutMs":1000`); status != http.StatusOK || body["volumeID"] != "v1" || body["right"] != "c.7" {
		t.Errorf("a done save: %d %v; want 200 with the volume and the right", status, body)
	}
	if status, body := post("/chunk/attach", at+`,"expect":"c.7","host":"vm-a","wake":true`); status != http.StatusOK || body["right"] != "c.8" || body["hostNQN"] != "n" {
		t.Errorf("a done wake: %d %v; want the answer of an attach", status, body)
	}
	post("/chunk/attach", at+`,"expect":"c.8","host":"vm-b","wake":false`)
	if want := []string{"save c.7", "wake c.7 vm-a", "c.8 vm-b"}; !slices.Equal(f.calls, want) {
		t.Errorf("the target was asked %q; want %q", f.calls, want)
	}
	for _, c := range []struct {
		err   error
		code  string
		retry bool
	}{
		{&nvme.RightMismatchError{Right: "c.9", Label: "vm-c"}, "right_mismatch", false},
		{nvme.ErrAttachBusy, "attach_busy", true},
		{nvme.ErrRightUncertain, "attach_record_uncertain", false},
		{nvme.ErrTargetClosing, "closing", false},
		{nvme.ErrVolumeFaulted, "volume_faulted", false},
		{nvme.ErrNotSaved, "not_saved", false},
		{nvme.ErrRightNotAlive, "right_not_alive", false},
	} {
		f.err = c.err
		status, body := post("/chunk/save", at+`,"right":"c.7"`)
		if status != http.StatusConflict || body["code"] != c.code || body["retryable"] != c.retry {
			t.Errorf("save, %v: %d %v; want 409 %s, retryable %t", c.err, status, body, c.code, c.retry)
		}
		if c.code == "right_mismatch" && body["right"] != "c.9" {
			t.Errorf("the mismatch does not show the current right: %v", body)
		}
	}
	f.err = errors.New("the disk failed")
	if status, body := post("/chunk/save", at+`,"right":"c.7"`); status == http.StatusOK || body["retryable"] != false {
		t.Errorf("save with a failed sync: %d %v; want no success and not retryable", status, body)
	}
}

// openVolume serves always.
type openVolume struct{}

func (openVolume) Serves() bool          { return true }
func (openVolume) Hold() (func(), error) { return func() {}, nil }
func (openVolume) Faulted() bool         { return false }

// lostAnswer is a client that is gone when its answer comes: the handler stands
// in the write of the answer until release, and then the bytes are dropped.
type lostAnswer struct {
	*httptest.ResponseRecorder
	writing chan struct{}
	release chan struct{}
}

func (l *lostAnswer) Write([]byte) (int, error) {
	close(l.writing)
	<-l.release
	return 0, io.ErrClosedPipe
}

// rightsServer has the real target behind the calls.
func rightsServer(t *testing.T, b frontend.Backend) (s *StatusServer, tg *nvme.Target, id string) {
	t.Helper()
	s, _, id = attachServer(t, &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3})
	tg = nvme.NewTarget(nvme.TargetConfig{ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return waits.Listen(t), nil }, SubsysNQN: "nqn.2026-12.example:v1", VolumeID: "v1", Provider: testback.NewStaticProvider(b), Logger: log.New(io.Discard, "", 0)})
	tg.UseRights(openVolume{}, t.TempDir(), "v1", "c1")
	if _, err := tg.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tg.Close() })
	s.SetVolumeRights(tg)
	return s, tg, id
}

// slowSync is a disk that stands in its sync until release.
type slowSync struct {
	frontend.Backend
	inside, release chan struct{}
}

func (b *slowSync) Sync(ctx context.Context) error {
	close(b.inside)
	<-b.release
	return b.Backend.Sync(ctx)
}

// The client's deadline passes while the disk is at the sync of its save. The
// save goes on to its end, and nobody has its answer: the caller boots cold, by
// an attach over the same right, and that ends the mark.
func TestChunkSaveWhoseClientIsGone(t *testing.T) {
	disk := &slowSync{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1}), inside: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(disk.release) })
	s, tg, id := rightsServer(t, disk)
	t.Cleanup(release)
	body := func(fields string) string { return `{"volumeID":"v1","at":"` + id + `,3",` + fields + `}` }
	if w := serve(t, s, http.MethodPost, "/chunk/attach", body(`"expect":"none","host":"vm-a"`), ""); w.Code != http.StatusOK {
		t.Fatalf("setup: the attach: %d %s", w.Code, w.Body)
	}
	ctx, gone := context.WithCancel(context.Background())
	defer gone()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/chunk/save", strings.NewReader(body(`"right":"c1.1"`)))
	req.RemoteAddr = "127.0.0.1:5555"
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		s.chunkMux().ServeHTTP(httptest.NewRecorder(), req)
	}()
	limit := time.After(20 * time.Second)
	select {
	case <-disk.inside:
	case <-limit:
		t.Fatal("the save did not come to its sync")
	}
	gone()
	select {
	case <-ended:
		t.Fatal("the save ended with its client, while the disk was at its sync")
	case <-time.After(200 * time.Millisecond):
	}
	if r := tg.Right(); r.Door != nvme.DoorClosed {
		t.Errorf("while the sync runs: %+v; want the door closed", r)
	}
	release()
	select {
	case <-ended:
	case <-limit:
		t.Fatal("the save did not end")
	}
	if w := serve(t, s, http.MethodPost, "/chunk/attach", body(`"expect":"c1.1","host":"vm-a"`), ""); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"right":"c1.2"`) {
		t.Errorf("the cold boot: %d %s; want it done with right c1.2", w.Code, w.Body)
	}
	if w := serve(t, s, http.MethodPost, "/chunk/attach", body(`"expect":"c1.1","host":"vm-a","wake":true`), ""); !strings.Contains(w.Body.String(), "right_mismatch") {
		t.Errorf("a wake after the cold boot: %d %s; want right_mismatch", w.Code, w.Body)
	}
}

// The real target behind the call. The right has changed and the
// answer of the wake does not arrive: the same wake again gives no second right,
// neither while the answer is on its way nor after it was dropped, and names no
// host. The codes of a save and a wake that are refused for good are asked of the
// real target too.
func TestChunkWakeWhoseAnswerIsLost(t *testing.T) {
	s, tg, id := rightsServer(t, testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1}))
	body := func(fields string) string { return `{"volumeID":"v1","at":"` + id + `,3",` + fields + `}` }
	post := func(route, fields string) (status int, answer map[string]any) {
		w := serve(t, s, http.MethodPost, route, body(fields), "")
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
			t.Fatal(err)
		}
		return w.Code, answer
	}
	refused := func(what, code string, status int, answer map[string]any) {
		t.Helper()
		_, name := answer["hostNQN"]
		_, hostID := answer["hostID"]
		if status != http.StatusConflict || answer["code"] != code || answer["retryable"] != false || name || hostID || strings.Contains(fmt.Sprint(answer), "uuid:") {
			t.Errorf("%s: %d %v; want 409 %s, not retryable, and no host", what, status, answer, code)
		}
	}
	const wake = `"expect":"c1.1","host":"vm-a","wake":true`
	if status, answer := post("/chunk/attach", `"expect":"none","host":"vm-a"`); status != http.StatusOK || answer["right"] != "c1.1" {
		t.Fatalf("setup: the attach: %d %v", status, answer)
	}
	status, answer := post("/chunk/attach", wake)
	refused("a wake without a save", "not_saved", status, answer)
	if status, answer := post("/chunk/save", `"right":"c1.1"`); status != http.StatusOK {
		t.Errorf("the save: %d %v; want it saved", status, answer)
	}
	status, answer = post("/chunk/save", `"right":"c1.1"`)
	refused("a save of a saved right", "right_not_alive", status, answer)

	lost := &lostAnswer{ResponseRecorder: httptest.NewRecorder(), writing: make(chan struct{}), release: make(chan struct{})}
	req := httptest.NewRequest(http.MethodPost, "/chunk/attach", strings.NewReader(body(wake)))
	req.RemoteAddr = "127.0.0.1:5555"
	release := sync.OnceFunc(func() { close(lost.release) })
	t.Cleanup(release)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		s.chunkMux().ServeHTTP(lost, req)
	}()
	limit := time.After(20 * time.Second)
	select {
	case <-lost.writing:
	case <-limit:
		t.Fatal("the wake did not come to its answer")
	}
	if r := tg.Right(); r.Right != "c1.2" || r.Door != nvme.DoorOpen {
		t.Errorf("when the answer is written: %+v; want right c1.2, open", r)
	}
	again := func(when string) {
		t.Helper()
		answered := make(chan *httptest.ResponseRecorder, 1)
		go func() { answered <- serve(t, s, http.MethodPost, "/chunk/attach", body(wake), "") }()
		var w *httptest.ResponseRecorder
		select {
		case w = <-answered:
		case <-time.After(10 * time.Second): // longer than an attach waits for the host before
			t.Fatalf("the same wake %s has no answer", when)
		}
		var answer map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
			t.Fatal(err)
		}
		status := w.Code
		refused("the same wake "+when, "right_mismatch", status, answer)
		if r := tg.Right(); r.Right != "c1.2" || answer["right"] != "c1.2" {
			t.Errorf("the same wake %s: the right is %+v, the answer names %v; want c1.2 in both", when, r, answer["right"])
		}
	}
	again("while the answer is on its way")
	release()
	select {
	case <-ended:
	case <-limit:
		t.Fatal("the wake did not end")
	}
	again("after the answer was dropped")
}
