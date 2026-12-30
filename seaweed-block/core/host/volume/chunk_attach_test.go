package volume

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

type fakeRights struct {
	answer  nvme.AttachedHost
	err     error
	calls   []string
	address string
}

func (f *fakeRights) Attach(expect, label string) (nvme.AttachedHost, error) {
	f.calls = append(f.calls, expect+" "+label)
	return f.answer, f.err
}
func (f *fakeRights) Save(right string) error {
	f.calls = append(f.calls, "save "+right)
	return f.err
}
func (f *fakeRights) Wake(expect, label string) (nvme.AttachedHost, error) {
	f.calls = append(f.calls, "wake "+expect+" "+label)
	return f.answer, f.err
}
func (f *fakeRights) Right() nvme.RightState {
	return nvme.RightState{Right: "c.7", Label: "vm-a", Door: nvme.DoorOpen, Connected: true}
}
func (f *fakeRights) Addr() string { return f.address }

func attachServer(t *testing.T, p ChunkProvider) (*StatusServer, *chunkControl, string) {
	t.Helper()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(context.Background(), "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.EnableChunkControlEndpoint()
	ctl := newNamedControlForTest(p, cat, res.Ref)
	s.SetChunkControl(ctl)
	return s, ctl.(*chunkControl), res.Ref.ID.String()
}

func TestChunkAttachAnswers(t *testing.T) {
	const name = "nqn.2014-08.org.nvmexpress:uuid:secret"
	s, _, id := attachServer(t, &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3})
	at := `,"at":"` + id + `,3"`
	post := func(fields string) (int, map[string]any) {
		w := serve(t, s, http.MethodPost, "/chunk/attach", `{"volumeID":"v1"`+fields+`}`, "")
		var body map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		return w.Code, body
	}
	if status, body := post(at + `,"expect":"none","host":"vm-a"`); status != http.StatusNotFound || body["message"] != `no /chunk route "/chunk/attach"` {
		t.Errorf("without rights: %d %v; want the answer of an unknown route", status, body)
	}
	f := &fakeRights{address: "127.0.0.1:4420", answer: nvme.AttachedHost{Right: "c.8", HostNQN: name, HostID: "secret"}}
	s.SetVolumeRights(f)
	for what, c := range map[string]struct {
		fields string
		status int
		code   string
	}{
		"no incarnation":       {`,"expect":"none","host":"vm-a"`, http.StatusConflict, "named_request_unchecked"},
		"another incarnation":  {`,"at":"` + id + `,2","expect":"none","host":"vm-a"`, http.StatusConflict, "named_incarnation_mismatch"},
		"no expect":            {at + `,"host":"vm-a"`, http.StatusBadRequest, "bad_request"},
		"no label":             {at + `,"expect":"none"`, http.StatusBadRequest, "bad_request"},
		"a label of 65":        {at + `,"expect":"none","host":"` + strings.Repeat("a", 65) + `"`, http.StatusBadRequest, "bad_request"},
		"a label with a break": {at + `,"expect":"none","host":"a\nb"`, http.StatusBadRequest, "bad_request"},
	} {
		if status, body := post(c.fields); status != c.status || body["code"] != c.code {
			t.Errorf("%s: %d %v; want %d %s", what, status, body, c.status, c.code)
		}
	}
	if len(f.calls) != 0 {
		t.Fatalf("a refused request reached the target: %q", f.calls)
	}
	good := at + `,"expect":"c.7","host":"vm-b"`
	if status, body := post(good); status != http.StatusOK || body["right"] != "c.8" || body["hostNQN"] != name || body["hostID"] != "secret" || body["address"] != f.address {
		t.Errorf("a done attach: %d %v", status, body)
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
	} {
		f.err = c.err
		status, body := post(good)
		if status != http.StatusConflict || body["code"] != c.code || body["retryable"] != c.retry || body["hostNQN"] != nil {
			t.Errorf("%v: %d %v; want 409 %s, retryable %t", c.err, status, body, c.code, c.retry)
		}
		if c.code == "right_mismatch" && (body["right"] != "c.9" || body["label"] != "vm-c") {
			t.Errorf("the mismatch does not show the current right: %v", body)
		}
	}
	w := serve(t, s, http.MethodGet, "/chunk/attach?volume=v1", "", "")
	if want := `{"volumeID":"v1","right":"c.7","label":"vm-a","door":"open","connected":true,"at":"` + id + `,3"}`; w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != want {
		t.Errorf("show: %d %s; want %s", w.Code, w.Body, want)
	}
}

// The secret of a login is in the answer of the attach and of the wake that made
// it, and only when the target asks for a login.
func TestChunkAttachGivesTheSecretOnce(t *testing.T) {
	const secret = "DHHC-1:00:made-for-this-test:"
	s, _, id := attachServer(t, &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3})
	f := &fakeRights{address: "10.0.0.1:4420", answer: nvme.AttachedHost{Right: "c.8", HostNQN: "n", HostID: "i", Secret: secret}}
	s.SetVolumeRights(f)
	attach := func(more string) string {
		return serve(t, s, http.MethodPost, "/chunk/attach", `{"volumeID":"v1","at":"`+id+`,3","expect":"c.7","host":"vm-a"`+more+`}`, "").Body.String()
	}
	for _, more := range []string{"", `,"wake":true`} {
		if got := attach(more); !strings.Contains(got, `"dhchapSecret":"`+secret+`"`) {
			t.Errorf("attach%s: %s; want the secret", more, got)
		}
	}
	if got := serve(t, s, http.MethodGet, "/chunk/attach?volume=v1", "", "").Body.String(); !strings.Contains(got, `"c.7"`) || strings.Contains(got, "DHHC") {
		t.Errorf("GET: %s; want the right without a secret", got)
	}
	f.answer.Secret = ""
	if got := attach(""); strings.Contains(got, "dhchap") {
		t.Errorf("without a login: %s; want no secret", got)
	}
}
