package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// --- the shared builder against the shipped unit ---

// unitFlags renders the template unit's ExecStart for one instance: each
// "--flag=${KEY}" takes the settings file's value, "--volume-id=%i" the
// instance name, and $SWB_VOLUME_EXTRA_ARGS adds its words.
func unitFlags(t *testing.T, instance string, env map[string]string) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "systemd", "sw-blockvolume@.service"))
	if err != nil {
		t.Fatal(err)
	}
	flags := map[string]string{}
	re := regexp.MustCompile(`--([a-z0-9-]+)=(\$\{([A-Z0-9_]+)\}|%i)`)
	for _, m := range re.FindAllStringSubmatch(string(raw), -1) {
		if m[2] == "%i" {
			flags[m[1]] = instance
		} else {
			flags[m[1]] = env[m[3]]
		}
	}
	if !strings.Contains(string(raw), "$SWB_VOLUME_EXTRA_ARGS") {
		t.Fatal("the unit no longer passes $SWB_VOLUME_EXTRA_ARGS")
	}
	extra := strings.Fields(env["SWB_VOLUME_EXTRA_ARGS"])
	for i := 0; i+1 < len(extra); i += 2 {
		flags[strings.TrimPrefix(extra[i], "--")] = extra[i+1]
	}
	return flags
}

// argFlags is args() as flag -> value (a bare boolean flag is "true").
func argFlags(args []string) map[string]string {
	out := map[string]string{}
	for i := 0; i < len(args); i++ {
		name := strings.TrimPrefix(args[i], "--")
		if i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
			out[name] = args[i+1]
			i++
		} else {
			out[name] = "true"
		}
	}
	return out
}

func testSpecs() map[string]volumeSpec {
	base := volumeSpec{Master: "10.0.0.1:9180", ServerID: "s7", VolumeID: "vol-a", ReplicaID: "r3",
		DataAddr: "10.0.0.7:9201", CtrlAddr: "10.0.0.7:9202", StatusAddr: "127.0.0.1:9203",
		DurableRoot: "/var/lib/sw-block-volume/vol-a", Blocks: 262144, NVMeListen: "10.0.0.7:4420", NQN: "nqn.2026-05.io.seaweedfs:vol-a"}
	chunk := base
	chunk.Chunk, chunk.BlockSize, chunk.ChunkFiler, chunk.ChunkPath, chunk.LayoutID = true, 4096, "10.0.0.2:18888", "/swblock/chunks", "00112233445566778899aabbccddeeff"
	iscsi := chunk
	iscsi.ISCSIListen, iscsi.IQN = "10.0.0.7:3260", "iqn.2026-05.io.seaweedfs:vol-a"
	withTLS := chunk
	withTLS.ChunkTLS = link.TLSFiles{Cert: "/etc/sw-block/tls/swfs.crt", Key: "/etc/sw-block/tls/swfs.key", CA: "/etc/sw-block/tls/swfs-ca.crt"}
	return map[string]volumeSpec{"walstore": base, "walstore-chunk": chunk, "with-iscsi": iscsi, "with-tls": withTLS}
}

// What volume start writes, passed through the shipped unit, is the flags
// mini passes for the same settings: every flag of args() reaches
// blockvolume with the same value. Control: a settings value changed after
// rendering is seen.
func TestVolumeSettingsThroughTheUnitAreMinisFlags(t *testing.T) {
	for name, v := range testSpecs() {
		got := unitFlags(t, v.VolumeID, v.env())
		for flag, want := range argFlags(v.args()) {
			if got[flag] != want {
				t.Errorf("%s: --%s through the unit is %q; mini passes %q", name, flag, got[flag], want)
			}
		}
	}
	v := testSpecs()["walstore-chunk"]
	e := v.env()
	e["SWB_STATUS_ADDR"] = "127.0.0.1:1"
	if unitFlags(t, v.VolumeID, e)["status-addr"] == argFlags(v.args())["status-addr"] {
		t.Fatal("control: a changed settings value was not seen")
	}
}

// The defaults volume start fills in are the shipped settings file's.
func TestBlockvolumeEnvDefaultsAreTheShippedFile(t *testing.T) {
	shipped, err := readEnvFile(filepath.Join("..", "..", "deploy", "config", "blockvolume.env"))
	if err != nil {
		t.Fatal(err)
	}
	if len(shipped) != len(blockvolumeEnvDefaults) {
		t.Errorf("deploy/config/blockvolume.env has %d keys, blockvolumeEnvDefaults %d", len(shipped), len(blockvolumeEnvDefaults))
	}
	for k, v := range shipped {
		if got, ok := blockvolumeEnvDefaults[k]; !ok || got != v {
			t.Errorf("%s: shipped %q, blockvolumeEnvDefaults %q (present %v)", k, v, got, ok)
		}
	}
}

// A settings file reads back as written, quoted values included.
func TestRenderEnvRoundTrips(t *testing.T) {
	e := testSpecs()["with-iscsi"].env()
	e["SWB_CHUNK_COLLECTION"] = `a "quoted" $value # x`
	path := filepath.Join(t.TempDir(), "v.env")
	if err := os.WriteFile(path, []byte(renderEnv("# h\n", e)), 0o600); err != nil {
		t.Fatal(err)
	}
	back, err := readEnvFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range e {
		if back[k] != v {
			t.Errorf("%s: wrote %q, read %q", k, v, back[k])
		}
	}
}

// --- a fake host: systemctl and the volume's status server ---

type fakeHost struct {
	mu        sync.Mutex
	unit      string // "inactive", "active", "failed"
	calls     []string
	failStart bool
	failStop  bool
	healthy   atomic.Bool
	notReady  atomic.Bool // Healthy, but the frontend does not admit I/O
	queryErr  bool        // systemctl is-active cannot answer
	guests    atomic.Int64
	noGuests  atomic.Bool  // /status/guests answers 404
	cutMode   atomic.Value // "ok", "fail", "hang"
	cuts      atomic.Int64
	published atomic.Int64 // cuts the fake published although their answer was lost
	posts     atomic.Int64 // cut admissions (POSTs)
	polls     atomic.Int64 // observed-cut answers given
	lastCutNs atomic.Int64
	name      string // the volume /status names (vol-a unless a test sets it)
	srv       *httptest.Server
	lease     *fakeLeaseMaster
}

func newFakeHost(t *testing.T) *fakeHost {
	h := &fakeHost{unit: "inactive", name: "vol-a"}
	h.cutMode.Store("ok")
	mux := http.NewServeMux()
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		ready := h.healthy.Load() && !h.notReady.Load()
		reason := ""
		if !ready {
			reason = "durable_admission_refused"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"VolumeID": h.name, "ReplicaID": "r3", "Epoch": 3, "Healthy": h.healthy.Load(), "FrontendPrimaryReady": ready, "NotReadyReason": reason})
	})
	mux.HandleFunc("/status/guests", func(w http.ResponseWriter, r *http.Request) {
		if h.noGuests.Load() {
			http.Error(w, "404 page not found", http.StatusNotFound)
			return
		}
		n := int(h.guests.Load())
		_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-a", "frontends": map[string]int{"nvme": n}, "connected": n})
	})
	mux.HandleFunc("/status/durable", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"Volumes": []any{map[string]any{"Chunk": map[string]any{"Stats": map[string]any{"LastCutNs": h.lastCutNs.Load()}}}}})
	})
	mux.HandleFunc("/chunk/cut", func(w http.ResponseWriter, r *http.Request) {
		h.cuts.Add(1)
		if r.Method == http.MethodPost {
			h.posts.Add(1)
		}
		switch h.cutMode.Load().(string) {
		case "observed": // in progress past the window, its sequence rising, then the cut
			if seq := h.polls.Add(1); seq <= 4 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "in_progress", "cutID": "c1", "sequence": seq})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "volumeID": "vol-a", "cutID": "c1", "cutLSN": 9, "headGen": 4})
		case "foreign-success": // this stop's cut c1 progresses, then another cut c2 answers success
			if seq := h.polls.Add(1); seq <= 1 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "in_progress", "cutID": "c1", "sequence": seq})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "volumeID": "vol-a", "cutID": "c2", "cutLSN": 9, "headGen": 4})
		case "idless-refusal-after-progress": // admitted c1, then a refusal naming no cut (a restarting holder)
			if seq := h.polls.Add(1); seq <= 1 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "in_progress", "cutID": "c1", "sequence": seq})
				return
			}
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "not_primary", "message": "not the primary"})
		case "unversioned-stalled-after-progress": // admitted c1, then an unversioned stall naming c1
			if seq := h.polls.Add(1); seq <= 1 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "in_progress", "cutID": "c1", "sequence": seq})
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "cut_stalled", "cutID": "c1", "message": "stalled"})
		case "null-version":
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": nil, "volumeID": "vol-a", "cutID": "c1", "cutLSN": 9, "headGen": 4})
		case "unversioned-progress": // unversioned progress, then an unversioned matching success
			if seq := h.polls.Add(1); seq <= 1 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": "in_progress", "cutID": "c1", "sequence": seq})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-a", "cutID": "c1", "cutLSN": 9, "headGen": 4})
		case "unversioned-with-id": // an initial unversioned success naming a handle
			_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-a", "cutID": "c1", "cutLSN": 9, "headGen": 4})
		case "bad-version-terminal":
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 9, "volumeID": "vol-a", "cutID": "c1", "cutLSN": 9, "headGen": 4})
		case "bad-version-progress":
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 9, "code": "in_progress", "cutID": "c1", "sequence": 1})
		case "observed-silent": // in progress, its sequence never rising
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "in_progress", "cutID": "c1", "sequence": 1})
		case "fail":
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": 1, "code": "not_primary", "message": "not the primary"})
		case "drop": // published (the holder confirms it), then the answer is lost
			h.lastCutNs.Store(time.Date(2026, 11, 28, 22, 59, 0, 0, time.UTC).UnixNano())
			h.published.Add(1)
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				_ = c.Close()
			}
		case "malformed":
			_, _ = io.WriteString(w, `{"volumeID": "vol-a", "cutL`)
		case "foreign":
			_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-b", "cutLSN": 9})
		case "unknown-code":
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "outcome_unknown", "message": "the HEAD write's result is not known"})
		case "hang": // past the command's timeout; bounded so the server can close
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		case "missing-fields":
			_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-a"})
		case "zero":
			_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-a", "cutLSN": 0, "headGen": 1})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": "vol-a", "cutLSN": 9, "headGen": 4})
		}
	})
	h.srv = httptest.NewServer(mux)
	t.Cleanup(h.srv.Close)
	h.lease = newFakeLeaseMaster(t)
	return h
}

func (h *fakeHost) addr() string { return strings.TrimPrefix(h.srv.URL, "http://") }

func (h *fakeHost) systemctl(_ context.Context, args ...string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, strings.Join(args, " "))
	switch args[0] {
	case "is-active":
		if h.queryErr {
			return "Failed to connect to bus", errors.New("exit status 1")
		}
		return h.unit, errors.New("exit status 3") // is-active exits non-zero unless active; the output decides
	case "set-state": // test only: put the unit in a state
		h.unit = args[1]
	case "enable":
		if h.failStart {
			h.unit = "failed"
			return "Job failed", errors.New("exit status 1")
		}
		h.unit = "active"
		h.healthy.Store(true)
	case "stop":
		if h.failStop {
			return "Job failed", errors.New("exit status 1")
		}
		h.unit = "inactive"
		h.healthy.Store(false)
	}
	return "", nil
}

func (h *fakeHost) called(prefix string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.calls {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func (h *fakeHost) env(t *testing.T) verbEnv {
	return verbEnv{EtcDir: t.TempDir(), Systemctl: h.systemctl, HTTP: &http.Client{Timeout: 5 * time.Second},
		Now: func() time.Time { return time.Date(2026, 11, 28, 23, 0, 0, 0, time.UTC) }, Poll: 10 * time.Millisecond}
}

func (h *fakeHost) spec(chunk bool) volumeSpec {
	v := testSpecs()["walstore"]
	if chunk {
		v = testSpecs()["walstore-chunk"]
	}
	v.StatusAddr = h.addr()
	return v
}

func stubResolve(t *testing.T, id string, err error) {
	old := resolveVolumeID
	resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) {
		if err != nil {
			return layout.VolumeID{}, err
		}
		return layout.ParseVolumeID(id)
	}
	t.Cleanup(func() { resolveVolumeID = old })
}

func runStart(env verbEnv, v volumeSpec, o startOpts) (int, string, string) {
	var out, errb bytes.Buffer
	code := volumeStart(context.Background(), env, v, o, &out, &errb)
	return code, out.String(), errb.String()
}

func runStop(env verbEnv, o stopOpts) (int, string, string) {
	var out, errb bytes.Buffer
	code := volumeStop(context.Background(), env, o, &out, &errb)
	return code, out.String(), errb.String()
}

// --- volume start ---

// start writes the settings file (the layout id resolved from the master
// for walstore-chunk), starts the unit, waits until the volume serves, and
// prints the connect command; an identical re-run finds it done.
func TestVolumeStartStartsTheUnitAndWaitsUntilItServes(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	v := h.spec(true)
	v.LayoutID = ""
	code, out, errs := runStart(env, v, startOpts{Wait: 5 * time.Second})
	if code != 0 {
		t.Fatalf("start: %d %s", code, errs)
	}
	written, err := readEnvFile(filepath.Join(env.EtcDir, "vol-a.env"))
	if err != nil {
		t.Fatal(err)
	}
	if written["SWB_VOLUME_EXTRA_ARGS"] != "--layout-id 00112233445566778899aabbccddeeff" || written["SWB_DURABLE_IMPL"] != "walstore-chunk" {
		t.Fatalf("settings: %v", written)
	}
	if h.called("enable --now sw-blockvolume@vol-a.service") != 1 {
		t.Fatalf("systemctl calls: %v", h.calls)
	}
	for _, want := range []string{"+ resolve", "+ write", "+ systemctl enable --now", "+ wait until", "serves", "sudo nvme connect -t tcp -a 10.0.0.7 -s 4420 -n nqn.2026-05.io.seaweedfs:vol-a"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output lacks %q:\n%s", want, out)
		}
	}
	if code, out, errs := runStart(env, v, startOpts{Wait: 5 * time.Second}); code != 0 || !strings.Contains(out, "unchanged") {
		t.Fatalf("identical re-run: %d %s %s", code, out, errs)
	}
}

// start refuses other settings over a volume's file unless --replace, and
// --replace while the unit runs; a unit that fails, a volume that never
// serves within --wait, and a layout id that cannot be resolved each stop
// start at their step.
func TestVolumeStartRefusals(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	v := h.spec(false)
	if code, _, errs := runStart(env, v, startOpts{Wait: time.Second}); code != 0 {
		t.Fatalf("setup: %s", errs)
	}
	other := v
	other.NVMeListen = "10.0.0.7:4421"
	if code, _, errs := runStart(env, other, startOpts{Wait: time.Second}); code == 0 || !strings.Contains(errs, "--replace") {
		t.Fatalf("other settings: %d %s; want a refusal naming --replace", code, errs)
	}
	if code, _, errs := runStart(env, other, startOpts{Wait: time.Second, Replace: true}); code == 0 || !strings.Contains(errs, "is active") {
		t.Fatalf("--replace while running: %d %s; want a refusal", code, errs)
	}
	before, _ := os.ReadFile(filepath.Join(env.EtcDir, "vol-a.env"))
	if !strings.Contains(string(before), "4420") {
		t.Fatal("a refused start changed the settings file")
	}

	f := newFakeHost(t)
	f.failStart = true
	if code, _, errs := runStart(f.env(t), f.spec(false), startOpts{Wait: time.Second}); code == 0 || !strings.Contains(errs, "journalctl -u sw-blockvolume@vol-a.service") {
		t.Fatalf("unit failing: %d %s", code, errs)
	}

	n := newFakeHost(t)
	ne := n.env(t)
	ne.Systemctl = func(ctx context.Context, a ...string) (string, error) { // starts, never serves
		out, err := n.systemctl(ctx, a...)
		n.healthy.Store(false)
		return out, err
	}
	if code, _, errs := runStart(ne, n.spec(false), startOpts{Wait: 50 * time.Millisecond}); code == 0 || !strings.Contains(errs, "not serving after") {
		t.Fatalf("never serving: %d %s", code, errs)
	}

	r := newFakeHost(t)
	stubResolve(t, "", errors.New("volume vol-a not found"))
	re := r.env(t)
	if code, _, errs := runStart(re, r.spec(true), startOpts{Wait: time.Second}); code == 0 || !strings.Contains(errs, "existing volume") {
		t.Fatalf("unresolvable: %d %s", code, errs)
	}
	if _, err := os.Stat(filepath.Join(re.EtcDir, "vol-a.env")); !os.IsNotExist(err) || r.called("enable") != 0 {
		t.Fatal("an unresolvable volume got a settings file or a unit start")
	}
}

// --- volume stop ---

func startedHost(t *testing.T, chunk bool) (*fakeHost, verbEnv) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	if code, _, errs := runStart(env, h.spec(chunk), startOpts{Wait: time.Second}); code != 0 {
		t.Fatalf("setup start: %s", errs)
	}
	return h, env
}

// stop with no guest: cut, then the unit stops, and the output ends with
// the recovery-point sentence at the cut's time.
func TestVolumeStopCutsThenStopsAndSaysWhatItPromises(t *testing.T) {
	h, env := startedHost(t, true)
	code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 {
		t.Fatalf("stop: %d %s", code, errs)
	}
	if h.cuts.Load() != 1 || h.called("stop sw-blockvolume@vol-a.service") != 1 {
		t.Fatalf("cuts %d, calls %v", h.cuts.Load(), h.calls)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if want := fmt.Sprintf(stopRecoveryPoint, "2026-11-28T23:00:00Z"); lines[len(lines)-1] != want {
		t.Fatalf("last line %q; want %q", lines[len(lines)-1], want)
	}
	if strings.Index(out, "+ cut") > strings.Index(out, "+ systemctl stop") {
		t.Fatal("the unit was stopped before the cut")
	}
	if code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || !strings.Contains(out, "not running") || h.cuts.Load() != 1 {
		t.Fatalf("second stop: %d %s (cuts %d)", code, out, h.cuts.Load())
	}
}

// Every refusal stops before the unit: a connected guest (unless --force),
// guests that cannot be read (unless --force), a failed cut and a cut whose
// outcome is unknown (unless --no-cut), and an unknown volume.
func TestVolumeStopRefusalsLeaveTheUnitRunning(t *testing.T) {
	cases := []struct {
		name    string
		set     func(h *fakeHost)
		opts    stopOpts
		want    string
		cutWant int64
	}{
		{"guest connected", func(h *fakeHost) { h.guests.Store(1) }, stopOpts{}, "vanished", 0},
		{"guests unreadable", func(h *fakeHost) { h.noGuests.Store(true) }, stopOpts{}, "cannot read whether a guest is connected", 0},
		{"cut failed", func(h *fakeHost) {
			h.cutMode.Store("fail")
			h.lastCutNs.Store(time.Date(2026, 11, 28, 22, 50, 0, 0, time.UTC).UnixNano())
		},
			stopOpts{}, "the last confirmed cut was at 2026-11-28T22:50:00Z, 10m0s ago", 1},
		{"cut failed after a restart", func(h *fakeHost) { h.cutMode.Store("fail") }, stopOpts{}, "age unknown (since restart)", 1},
		{"cut outcome unknown", func(h *fakeHost) { h.cutMode.Store("hang") }, stopOpts{Timeout: 100 * time.Millisecond}, "outcome is unknown", 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h, env := startedHost(t, true)
			c.set(h)
			o := c.opts
			o.Volume = "vol-a"
			if o.Timeout == 0 {
				o.Timeout = time.Second
			}
			code, _, errs := runStop(env, o)
			if code != 2 || !strings.Contains(errs, c.want) {
				t.Fatalf("exit %d, stderr %s; want 2 and %q", code, errs, c.want)
			}
			if h.called("stop ") != 0 || h.cuts.Load() != c.cutWant {
				t.Fatalf("a refusal touched the unit or cut wrongly: calls %v, cuts %d", h.calls, h.cuts.Load())
			}
		})
	}
	h := newFakeHost(t)
	if code, _, errs := runStop(h.env(t), stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 2 || !strings.Contains(errs, "volume start") {
		t.Fatalf("unknown volume: %d %s", code, errs)
	}
}

// --force stops with a guest connected (it says the guest gets I/O errors);
// --no-cut stops without a cut and says the recovery point did not move; a
// walstore volume has no object store and says so.
func TestVolumeStopForceNoCutAndWalstore(t *testing.T) {
	h, env := startedHost(t, true)
	h.guests.Store(2)
	if code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Force: true, Timeout: time.Second}); code != 0 || !strings.Contains(out, "I/O errors") || h.called("stop ") != 1 {
		t.Fatalf("--force: %d %s %s", code, out, errs)
	}
	n, nenv := startedHost(t, true)
	n.cutMode.Store("fail")
	code, out, errs := runStop(nenv, stopOpts{Volume: "vol-a", NoCut: true, Timeout: time.Second})
	if code != 0 || n.cuts.Load() != 0 || n.called("stop ") != 1 || !strings.Contains(out, "no cut taken (--no-cut)") || !strings.Contains(out, "since restart") {
		t.Fatalf("--no-cut: %d %s %s (cuts %d)", code, out, errs, n.cuts.Load())
	}
	w, wenv := startedHost(t, false)
	if code, out, _ := runStop(wenv, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || w.cuts.Load() != 0 || !strings.Contains(out, "walstore: no object store") {
		t.Fatalf("walstore: %d %s", code, out)
	}
	f, fenv := startedHost(t, true)
	f.failStop = true
	if code, _, errs := runStop(fenv, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 1 || !strings.Contains(errs, "journalctl") {
		t.Fatalf("systemctl stop failing: %d %s", code, errs)
	}
}

// --- interrupted at every step, then run again ---

// An interrupt before any step of start leaves a state the same command
// completes; one before any step of stop leaves the unit running (or, at
// the last step, cut but running), and the same command completes.
func TestVolumeVerbsInterruptedAtEveryStepComplete(t *testing.T) {
	for _, step := range []string{"resolve", "settings", "unit", "serve"} {
		t.Run("start/"+step, func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			stubResolve(t, "00112233445566778899aabbccddeeff", nil)
			env.Step = func(name string) error {
				if name == step {
					return errors.New("interrupted")
				}
				return nil
			}
			if code, _, _ := runStart(env, h.spec(true), startOpts{Wait: time.Second}); code == 0 {
				t.Fatal("an interrupted start succeeded")
			}
			env.Step = nil
			if code, _, errs := runStart(env, h.spec(true), startOpts{Wait: time.Second}); code != 0 {
				t.Fatalf("re-run after an interrupt at %s: %s", step, errs)
			}
		})
	}
	for _, step := range []string{"guests", "cut", "unit"} {
		t.Run("stop/"+step, func(t *testing.T) {
			h, env := startedHost(t, true)
			env.Step = func(name string) error {
				if name == step {
					return errors.New("interrupted")
				}
				return nil
			}
			if code, _, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code == 0 {
				t.Fatal("an interrupted stop succeeded")
			}
			if h.called("stop ") != 0 {
				t.Fatalf("interrupted at %s, the unit was stopped", step)
			}
			env.Step = nil
			if code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || !strings.Contains(out, "recovery point in the object store") {
				t.Fatalf("re-run after an interrupt at %s: %d %s", step, code, errs)
			}
		})
	}
}

// --- the CLI ---

// Without root both commands refuse before any step, naming sudo.
func TestVolumeCommandsNeedRoot(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root")
	}
	for _, verb := range []string{"start", "stop"} {
		var out, errb bytes.Buffer
		if code := run([]string{"volume", verb, "vol-a"}, &out, &errb); code != 2 || !strings.Contains(errb.String(), "run with sudo") || out.Len() != 0 {
			t.Fatalf("volume %s without root: %d %q %q", verb, code, out.String(), errb.String())
		}
	}
}

// The help says the stop sentence, word for word.
func TestVolumeHelpSaysTheStopSentence(t *testing.T) {
	if !strings.Contains(volumeHelp(), strings.Replace(stopRecoveryPoint, "%s", "<time>", 1)) {
		t.Fatal("the help does not carry the stop sentence")
	}
}

// Start's flags: required ones refused when missing, the name checked, the
// size a multiple of 4KiB, defaults derived from the volume.
func TestVolumeStartFlags(t *testing.T) {
	ok := []string{"vol-a", "--server-id", "s1", "--replica-id", "r1", "--data-addr", "a:1", "--ctrl-addr", "a:2", "--status-addr", "127.0.0.1:3", "--size", "1GiB", "--nvme-listen", "a:4420"}
	v, _, err := parseVolumeStart(ok, &bytes.Buffer{})
	if err != nil || v.Blocks != 262144 || v.DurableRoot != "/var/lib/sw-block-volume/vol-a" || v.NQN != "nqn.2026-05.io.seaweedfs:vol-a" || v.Chunk {
		t.Fatalf("parse %+v %v", v, err)
	}
	for name, args := range map[string][]string{
		"missing --server-id": append([]string{"vol-a"}, ok[3:]...),
		"bad name":            append([]string{"vol/a"}, ok[1:]...),
		"odd size":            append(append([]string{}, ok[:12]...), "1000", "--nvme-listen", "a:4420"),
		"iscsi half":          append(append([]string{}, ok...), "--iscsi-listen", "a:3260"),
	} {
		if _, _, err := parseVolumeStart(args, &bytes.Buffer{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// --chunk-tls-cert, --chunk-tls-key and --chunk-ca go together with
// --chunk-filer, are absolute paths without spaces, quotes or backslashes (the
// unit does not run in the caller's directory, splits its extra arguments on
// spaces and removes quotes and backslashes) and load
// before anything is written. They go in SWB_VOLUME_EXTRA_ARGS after the
// layout id; a volume without them has the settings an earlier release wrote.
func TestVolumeStartTLSFlags(t *testing.T) {
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	cert, key := ca.Issue(t, "s1", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	ok := []string{"vol-a", "--server-id", "s1", "--replica-id", "r1", "--data-addr", "a:1", "--ctrl-addr", "a:2", "--status-addr", "127.0.0.1:3",
		"--size", "1GiB", "--nvme-listen", "a:4420", "--chunk-filer", "f:18888"}
	with := func(extra ...string) []string { return append(append([]string{}, ok...), extra...) }
	// The certificate under a name the unit would not pass on intact.
	odd := func(name string) string {
		b, err := os.ReadFile(cert)
		if err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	v, _, err := parseVolumeStart(with("--chunk-tls-cert", cert, "--chunk-tls-key", key, "--chunk-ca", caPath), &bytes.Buffer{})
	if err != nil || v.ChunkTLS != (link.TLSFiles{Cert: cert, Key: key, CA: caPath}) {
		t.Fatalf("parse with SeaweedFS TLS: %+v %v", v.ChunkTLS, err)
	}
	for name, c := range map[string]struct {
		args []string
		want string
	}{
		"no CA":          {with("--chunk-tls-cert", cert, "--chunk-tls-key", key), "go together, with --chunk-filer"},
		"no filer":       {append(append([]string{}, ok[:len(ok)-2]...), "--chunk-tls-cert", cert, "--chunk-tls-key", key, "--chunk-ca", caPath), "go together, with --chunk-filer"},
		"no file":        {with("--chunk-tls-cert", filepath.Join(dir, "missing"), "--chunk-tls-key", key, "--chunk-ca", caPath), "--chunk-tls-cert/--chunk-tls-key/--chunk-ca"},
		"relative":       {with("--chunk-tls-cert", "client.crt", "--chunk-tls-key", "client.key", "--chunk-ca", "ca.crt"), "absolute paths"},
		"spaces":         {with("--chunk-tls-cert", "/tls dir/client.crt", "--chunk-tls-key", key, "--chunk-ca", caPath), "paths without spaces"},
		"no-break space": {with("--chunk-tls-cert", odd("client\u00a0one.crt"), "--chunk-tls-key", key, "--chunk-ca", caPath), "paths without spaces"},
		"quotes":         {with("--chunk-tls-cert", odd(`client"one".crt`), "--chunk-tls-key", key, "--chunk-ca", caPath), "paths without spaces"},
		"backslash":      {with("--chunk-tls-cert", odd(`client\one.crt`), "--chunk-tls-key", key, "--chunk-ca", caPath), "paths without spaces"},
		"control":        {with("--chunk-tls-cert", odd("client\x01.crt"), "--chunk-tls-key", key, "--chunk-ca", caPath), "paths without spaces"},
	} {
		if _, _, err := parseVolumeStart(c.args, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v; want a refusal naming %q", name, err, c.want)
		}
	}
	v.LayoutID = "00112233445566778899aabbccddeeff"
	if got := settingsChunkTLS(v.env()); got != v.ChunkTLS {
		t.Fatalf("the settings name TLS files %+v; want %+v", got, v.ChunkTLS)
	}
	plain, _, err := parseVolumeStart(ok, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	plain.LayoutID = v.LayoutID
	if got := plain.env()["SWB_VOLUME_EXTRA_ARGS"]; got != "--layout-id "+plain.LayoutID {
		t.Fatalf("a volume without TLS has SWB_VOLUME_EXTRA_ARGS %q; want only its layout id, as an earlier release wrote", got)
	}
}

// A hand-edited SWB_VOLUME_EXTRA_ARGS names the TLS files to restore and its
// abort as blockvolume's own flags read them, in every form they accept.
func TestSettingsChunkTLSReadsWhatBlockvolumeReads(t *testing.T) {
	for _, extra := range []string{
		"--layout-id L",
		"--layout-id L --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /a",
		"--layout-id L --chunk-tls-cert=/c --chunk-tls-key=/k --chunk-ca=/a",
		"-layout-id=L -chunk-tls-cert /c -chunk-tls-key=/k --chunk-ca /a",
		"--layout-id L --chunk-tls-cert /old --chunk-tls-key /k --chunk-ca=/a --chunk-tls-cert=/c",
		"--layout-id L --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /a -- --chunk-tls-cert=/unused",
		"--layout-id L --chunk-collection --chunk-tls-cert=/unused",
		"--layout-id L --log-level debug --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /a",
		"--layout-id L --status-recovery --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /a",
		"--layout-id L --status-recovery=true --chunk-tls-cert=/c --chunk-tls-key=/k --chunk-ca=/a",
		"--layout-id L --status-recovery true --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /a",
		"--layout-id L - --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /a",
	} {
		fs := flag.NewFlagSet("blockvolume", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		var filer, path, collection, replication, layoutID, logLevel string
		var want link.TLSFiles
		chunkstore.RegisterSWFSFlags(fs, &filer, &path, &collection, &replication, &want)
		fs.StringVar(&layoutID, "layout-id", "", "")
		fs.StringVar(&logLevel, "log-level", "", "")
		for name := range blockvolumeBoolFlags {
			fs.Bool(name, false, "")
		}
		if err := fs.Parse(strings.Fields(extra)); err != nil {
			t.Fatalf("blockvolume's flags refuse %q: %v", extra, err)
		}
		if got := settingsChunkTLS(map[string]string{"SWB_VOLUME_EXTRA_ARGS": extra}); got != want {
			t.Errorf("%q: settings name TLS files %+v; blockvolume reads %+v", extra, got, want)
		}
	}
}

// settingsChunkTLS knows which of blockvolume's flags take no value word.
func TestBlockvolumeBoolFlagsAreBlockvolumes(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "blockvolume", "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || (sel.Sel.Name != "Bool" && sel.Sel.Name != "BoolVar") {
				return true
			}
			for _, a := range call.Args {
				if lit, ok := a.(*ast.BasicLit); ok && lit.Kind == token.STRING {
					got[strings.Trim(lit.Value, "\"`")] = true
					break
				}
			}
			return true
		})
	}
	if len(got) == 0 || fmt.Sprint(got) != fmt.Sprint(blockvolumeBoolFlags) {
		t.Fatalf("blockvolume's bool flags %v; settingsChunkTLS knows %v", got, blockvolumeBoolFlags)
	}
}

// Both supervisors take the host volume lock in its fixed directory:
// neither mini's blockvolume flags nor the unit's ExecStart move it with
// the test-only flag (blockvolume refuses that flag under systemd too).
func TestMiniAndTheUnitKeepTheHostVolumeLock(t *testing.T) {
	const testOnly = "volume-lock-dir-test-only"
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "systemd", "sw-blockvolume@.service"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), testOnly) {
		t.Fatal("the unit moves the host volume lock")
	}
	for name, v := range testSpecs() {
		if strings.Contains(strings.Join(v.args(), " "), testOnly) || strings.Contains(renderEnv("", v.env()), testOnly) {
			t.Fatalf("%s: mini's flags or the settings move the host volume lock", name)
		}
	}
}

// The page says the stop sentence word for word, as the help does.
func TestVolumePageSaysTheStopSentence(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "standalone-deployment.md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), strings.Replace(stopRecoveryPoint, "%s", "<time>", 1)) {
		t.Fatal("docs/standalone-deployment.md does not carry the stop sentence")
	}
}

// A transitional unit (activating, deactivating, reloading) may have a live
// holder: stop keeps the guest read and the cut. Live: it refuses for a
// guest, otherwise cuts and stops. Down (status unreadable): it refuses,
// and --force --no-cut stops it. Only inactive and failed are nothing to
// stop.
func TestVolumeStopKeepsItsChecksForATransitionalUnit(t *testing.T) {
	for _, st := range []string{"activating", "deactivating", "reloading"} {
		h, env := startedHost(t, true)
		_, _ = h.systemctl(context.Background(), "set-state", st)
		h.guests.Store(1)
		if code, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 2 || h.called("stop ") != 0 || !strings.Contains(errs, "guest connection") {
			t.Fatalf("%s with a guest: %d %s; want the guest refusal", st, code, errs)
		}
		h.guests.Store(0)
		if code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || h.cuts.Load() != 1 || h.called("stop ") != 1 || !strings.Contains(out, "recovery point in the object store") {
			t.Fatalf("%s, live holder: %d %s %s (cuts %d)", st, code, out, errs, h.cuts.Load())
		}
		d, denv := startedHost(t, true)
		_, _ = d.systemctl(context.Background(), "set-state", st)
		d.srv.Close() // the holder is down: status unreadable
		if code, _, errs := runStop(denv, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 2 || d.called("stop ") != 0 {
			t.Fatalf("%s, holder down: %d %s; want a refusal", st, code, errs)
		}
		// The unit stops, but with the holder down nothing releases the
		// lease: the stop says so and does not exit 0.
		if code, out, errs := runStop(denv, stopOpts{Volume: "vol-a", Force: true, NoCut: true, Timeout: time.Second}); code != 1 || d.called("stop ") != 1 || !strings.Contains(out, "no cut taken") || !strings.Contains(out, "release not confirmed: the running holder's status could not be read") {
			t.Fatalf("%s, holder down, --force --no-cut: %d %s %s", st, code, out, errs)
		}
	}
	for _, st := range []string{"inactive", "failed"} {
		h, env := startedHost(t, true)
		_, _ = h.systemctl(context.Background(), "set-state", st)
		// Nothing to cut or stop; the lease record decides the answer, and
		// the stopped unit's holder is never revoked.
		if code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 1 || h.called("stop ") != 0 || !strings.Contains(out, "nothing to cut or stop") || !strings.Contains(out, "not released: the unit is stopped") || len(h.lease.revoked()) != 0 {
			t.Fatalf("%s: %d %s; want nothing to stop, not released", st, code, out)
		}
		h.lease.set(func(m *fakeLeaseMaster) { m.revoking, m.acked = true, true })
		if code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || !strings.Contains(out, "released: the master recorded") {
			t.Fatalf("%s, released: %d %s", st, code, out)
		}
	}
}

// A zero cut LSN (an empty volume) with a head generation is a complete
// answer; a success answer without the fields is not (above).
func TestVolumeStopAcceptsAZeroLSNCut(t *testing.T) {
	h, env := startedHost(t, true)
	h.cutMode.Store("zero")
	if code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || !strings.Contains(out, "cut: LSN 0, head generation 1") {
		t.Fatalf("zero LSN: %d %s %s", code, out, errs)
	}
}

// The cut time printed is the one taken before the cut's request, never a
// later reading: the barrier is no earlier than it.
func TestVolumeStopPrintsTheTimeTakenBeforeTheCut(t *testing.T) {
	h, env := startedHost(t, true)
	var calls atomic.Int64
	base := time.Date(2026, 11, 28, 23, 0, 0, 0, time.UTC)
	env.Now = func() time.Time { return base.Add(time.Duration(calls.Add(1)) * time.Minute) }
	cutsBefore := h.cuts.Load()
	var seenAtCut atomic.Int64
	env.Step = func(name string) error {
		if name == "unit" {
			seenAtCut.Store(calls.Load())
		}
		return nil
	}
	code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 || h.cuts.Load() != cutsBefore+1 {
		t.Fatalf("stop: %d %s", code, errs)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	last := lines[len(lines)-1]
	if want := base.Add(time.Minute).Format(time.RFC3339); !strings.Contains(last, "the cut at "+want) {
		t.Fatalf("last line %q; want the time read before the cut (%s)", last, want)
	}
}

// A timed-out cut's refusal says its progress is kept, and the help says
// how to add a new volume until volume start can create one.
func TestVolumeTextsForTimeoutsAndNewVolumes(t *testing.T) {
	h, env := startedHost(t, true)
	h.cutMode.Store("hang")
	if _, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: 100 * time.Millisecond}); !strings.Contains(errs, "keeps what it uploaded") || !strings.Contains(errs, "running the same command again continues from it") {
		t.Fatalf("timed-out cut: %s", errs)
	}
	if !strings.Contains(volumeHelp(), "cluster spec and restart blockmaster") {
		t.Fatal("the help does not say how to add a new volume")
	}
}

// start waits for the frontend to admit I/O, not authority Healthy alone:
// Healthy with FrontendPrimaryReady false is not serving (the reason is
// said), and the same start succeeds once it is ready.
func TestVolumeStartWaitsForFrontendReadiness(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	h.notReady.Store(true)
	code, _, errs := runStart(env, h.spec(false), startOpts{Wait: 100 * time.Millisecond})
	if code == 0 || !strings.Contains(errs, "frontend not ready: durable_admission_refused") {
		t.Fatalf("Healthy, not ready: %d %s; want a failure naming the reason", code, errs)
	}
	go func() { time.Sleep(50 * time.Millisecond); h.notReady.Store(false) }()
	if code, out, errs := runStart(env, h.spec(false), startOpts{Wait: 5 * time.Second}); code != 0 || !strings.Contains(out, "serves") {
		t.Fatalf("ready later: %d %s %s", code, out, errs)
	}
}

// A state systemctl cannot report certifies nothing: stop refuses and does
// nothing, and --replace is refused; a transitional unit is not stopped
// for --replace either.
func TestVolumeUnitStateErrorsAndTransitionsAreNotStopped(t *testing.T) {
	h, env := startedHost(t, true)
	h.mu.Lock()
	h.queryErr = true
	h.mu.Unlock()
	if code, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 2 || !strings.Contains(errs, "cannot tell whether") || h.called("stop ") != 0 || h.cuts.Load() != 0 {
		t.Fatalf("stop with an unreadable unit state: %d %s", code, errs)
	}
	other := h.spec(true)
	other.NVMeListen = "10.0.0.7:4421"
	if code, _, errs := runStart(env, other, startOpts{Wait: time.Second, Replace: true}); code == 0 || !strings.Contains(errs, "cannot tell whether") {
		t.Fatalf("--replace with an unreadable unit state: %d %s", code, errs)
	}
	h.mu.Lock()
	h.queryErr = false
	h.unit = "activating"
	h.mu.Unlock()
	if code, _, errs := runStart(env, other, startOpts{Wait: time.Second, Replace: true}); code == 0 || !strings.Contains(errs, "is activating") {
		t.Fatalf("--replace while activating: %d %s", code, errs)
	}
}

// Only a complete success answer for this volume is a cut. A published cut
// whose answer is lost, a truncated answer, another volume's answer and
// outcome_unknown are each an unknown outcome: stop refuses, says the cut
// may have published, stops nothing; the same command then completes.
func TestVolumeStopUnknownCutAnswersRefuse(t *testing.T) {
	for _, mode := range []string{"drop", "malformed", "foreign", "unknown-code", "missing-fields"} {
		t.Run(mode, func(t *testing.T) {
			h, env := startedHost(t, true)
			h.cutMode.Store(mode)
			code, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
			if code != 2 || !strings.Contains(errs, "may have published") || h.called("stop ") != 0 {
				t.Fatalf("%s: %d %s (calls %v)", mode, code, errs, h.calls)
			}
			if mode == "drop" && (h.published.Load() != 1 || !strings.Contains(errs, "the last confirmed cut was at 2026-11-28T22:59:00Z")) {
				t.Fatalf("drop: published %d; the refusal must report the holder's confirmed cut: %s", h.published.Load(), errs)
			}
			if strings.Contains(errs, "did not move") {
				t.Fatalf("%s: the refusal claims the recovery point did not move: %s", mode, errs)
			}
			h.cutMode.Store("ok")
			if code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || !strings.Contains(out, "recovery point in the object store") {
				t.Fatalf("%s: re-run: %d %s", mode, code, errs)
			}
		})
	}
}

// A guest that connects after the guest read does not stop the stop (the
// read is an observation, not admission control); the closing line still
// promises only the cut, writes after it being on this host.
func TestVolumeStopGuestConnectingAfterTheRead(t *testing.T) {
	h, env := startedHost(t, true)
	env.Step = func(name string) error {
		if name == "cut" {
			h.guests.Store(1) // connects between the read and the cut
		}
		return nil
	}
	code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 || !strings.Contains(out, "none connected (as counted") || !strings.Contains(out, "a write acknowledged after the cut (only from a guest that connected after the check) is on this host's disk only") {
		t.Fatalf("guest after the read: %d %s %s", code, out, errs)
	}
}

// unitOnlyFlags are the flags the unit passes that mini does not: the
// shipped settings file's defaults, which mini leaves to blockvolume's own.
// They are listed, not compared: the two supervisors differ on exactly
// these (the degraded probe interval is the one whose value differs from
// blockvolume's default: 0 in the shipped file, 5s in blockvolume).
var unitOnlyFlags = []string{"chunk-capture-interval", "chunk-collection", "chunk-replication", "chunk-snapshot-schedule",
	"chunk-upload-concurrency", "degraded-probe-cooldown-base", "degraded-probe-cooldown-cap", "degraded-probe-interval",
	"heartbeat-interval", "iscsi-dataout-timeout", "iscsi-lun", "iscsi-portal-addr", "nvme-max-h2c-data-length", "nvme-ns",
	"recover-timeout", "recovery-mode", "replication-ack", "ublk-device", "ublk-queue-depth", "ublk-queues", "wal-retention-lsns"}

// Every flag the unit passes is either one mini passes too (compared above)
// or in unitOnlyFlags: a new unit flag must be classified here.
func TestTheUnitOnlyFlagsAreListed(t *testing.T) {
	v := testSpecs()["with-iscsi"]
	mini := argFlags(v.args())
	listed := map[string]bool{}
	for _, f := range unitOnlyFlags {
		listed[f] = true
	}
	for flag := range unitFlags(t, v.VolumeID, v.env()) {
		if _, ok := mini[flag]; !ok && !listed[flag] {
			t.Errorf("the unit passes --%s, which mini does not and unitOnlyFlags does not list", flag)
		}
	}
	for f := range listed {
		if _, ok := mini[f]; ok {
			t.Errorf("--%s is listed as unit-only but mini passes it", f)
		}
	}
}

// The stop's cut is observed (CutTime r7): one admission, then the cut is
// read by its id while it progresses past the window, and the stop waits
// for it instead of giving up at the window.
func TestVolumeStopObservesALongCutByItsID(t *testing.T) {
	h, env := startedHost(t, true)
	env.Poll = 10 * time.Millisecond
	h.cutMode.Store("observed")
	code, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: 30 * time.Millisecond})
	if code != 0 || h.posts.Load() != 1 || h.polls.Load() != 5 || h.called("stop sw-blockvolume@vol-a.service") != 1 {
		t.Fatalf("stop over a progressing cut: %d %s (posts %d, answers %d)", code, errs, h.posts.Load(), h.polls.Load())
	}
}

// A cut whose sequence stops rising is an unknown outcome once the window
// and its slack pass: the stop refuses and leaves the unit running.
func TestVolumeStopGivesUpUnknownWhenItsCutStopsProgressing(t *testing.T) {
	prev := volumeCutSlack
	volumeCutSlack = 50 * time.Millisecond
	t.Cleanup(func() { volumeCutSlack = prev })
	h, env := startedHost(t, true)
	env.Poll = 10 * time.Millisecond
	h.cutMode.Store("observed-silent")
	code, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: 50 * time.Millisecond})
	if code == 0 || !strings.Contains(errs, "unknown") || h.posts.Load() != 1 || h.called("stop sw-blockvolume@vol-a.service") != 0 {
		t.Fatalf("stop over a silent cut: %d %s (posts %d), want an unknown outcome with the unit left running", code, errs, h.posts.Load())
	}
}

// The stop stops the unit only on its own cut's success in the protocol it
// speaks: another cut's success after this stop's cut was admitted, or an
// answer in an unsupported cut API version, is an unknown outcome and the
// unit keeps running.
func TestVolumeStopAcceptsOnlyItsOwnCutInItsProtocol(t *testing.T) {
	for _, mode := range []string{"foreign-success", "bad-version-terminal", "bad-version-progress", "null-version", "unversioned-progress", "unversioned-with-id", "idless-refusal-after-progress", "unversioned-stalled-after-progress"} {
		t.Run(mode, func(t *testing.T) {
			h, env := startedHost(t, true)
			env.Poll = 5 * time.Millisecond
			h.cutMode.Store(mode)
			code, _, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: 100 * time.Millisecond})
			if code == 0 || !strings.Contains(errs, "outcome is unknown") || strings.Contains(errs, "was refused") || h.posts.Load() != 1 || h.called("stop sw-blockvolume@vol-a.service") != 0 {
				t.Fatalf("%s: %d %s (posts %d), want unknown with the unit left running", mode, code, errs, h.posts.Load())
			}
		})
	}
}

func TestVolumeStopDisablesBootStartAndStartEnablesItAgain(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	enabled := false
	env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
		if args[0] == "enable" {
			enabled = true
		}
		if args[0] == "disable" {
			enabled = false
		}
		return h.systemctl(ctx, args...)
	}
	v := h.spec(false)
	if c, _, er := runStart(env, v, startOpts{Wait: time.Second}); c != 0 || !enabled {
		t.Fatalf("start=%d enabled=%v %s", c, enabled, er)
	}
	if c, _, er := runStop(env, stopOpts{Volume: v.VolumeID, NoCut: true, Timeout: time.Second}); c != 0 || enabled {
		t.Fatalf("stop=%d enabled=%v %s", c, enabled, er)
	}
	enabled = true // An already inactive but enabled unit must also be disabled.
	if c, _, er := runStop(env, stopOpts{Volume: v.VolumeID, NoCut: true, Timeout: time.Second}); c != 0 || enabled {
		t.Fatalf("inactive stop=%d enabled=%v %s", c, enabled, er)
	}
	// Reboot starts only enabled units. The stop must have removed that setting.
	if enabled {
		t.Fatal("stopped unit would restart at boot")
	}
	if c, _, er := runStart(env, v, startOpts{Wait: time.Second}); c != 0 || !enabled {
		t.Fatalf("restart=%d enabled=%v %s", c, enabled, er)
	}
}

func TestVolumeStopReportsDisableFailureAndRerunRepairsIt(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	stubResolve(t, "00112233445566778899aabbccddeeff", nil)
	v := h.spec(false)
	if c, _, er := runStart(env, v, startOpts{Wait: time.Second}); c != 0 {
		t.Fatal(c, er)
	}
	fail := true
	env.Systemctl = func(ctx context.Context, args ...string) (string, error) {
		if args[0] == "disable" && fail {
			return "denied", errors.New("disable failed")
		}
		return h.systemctl(ctx, args...)
	}
	if c, _, er := runStop(env, stopOpts{Volume: v.VolumeID, NoCut: true, Timeout: time.Second}); c != 1 || !strings.Contains(er, "stopped but could not disable boot start") {
		t.Fatalf("disable failure=%d %s", c, er)
	}
	fail = false
	if c, _, er := runStop(env, stopOpts{Volume: v.VolumeID, NoCut: true, Timeout: time.Second}); c != 0 || h.called("disable") != 1 {
		t.Fatalf("repair=%d %s", c, er)
	}
}
