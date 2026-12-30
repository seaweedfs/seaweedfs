//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
)

// THE RIGHT TO USE A VOLUME, with the real program and a real filer. One call
// gives the volume to one host: the host before is cut off and its last write
// has ended before the answer. The rules of the target itself are in
// core/frontend/nvme/attach_right_test.go.

// attachHost is what the answer of an attach gives a host.
type attachHost struct {
	Right        string `json:"right"`
	HostNQN      string `json:"hostNQN"`
	HostID       string `json:"hostID"`
	DHCHAPSecret string `json:"dhchapSecret"`
	Address      string `json:"address"`
}

// attachReply is any answer of /chunk/attach.
type attachReply struct {
	attachHost
	status    int
	Code      string `json:"code"`
	Label     string `json:"label"`
	Door      string `json:"door"`
	Connected bool   `json:"connected"`
	body      string
}

type attachProc struct {
	*namedProc
	hosts []attachHost // every host that an answer named
	texts []string     // every body that must not name one
	logs  []*daemon
}

func newAttachProc(t *testing.T) *attachProc { return &attachProc{namedProc: newNamedProc(t)} }

// attachFlag is the argument that turns the rights on. A program without it is
// started without: the test fails and shows what it does.
func (p *attachProc) attachFlag(t *testing.T) []string {
	t.Helper()
	usage, _ := exec.Command(p.h.volume, "-h").CombinedOutput() // the usage goes with a non-zero exit
	if !bytes.Contains(usage, []byte("-durable-root")) {
		t.Fatalf("%s -h does not list its flags: %s", p.h.volume, usage)
	}
	if !bytes.Contains(usage, []byte("-attach-rights")) {
		t.Error("this program has no --attach-rights: started without it, to show what it does")
		return nil
	}
	return []string{"--attach-rights"}
}

// up starts a volume and waits until its target answers a login, in any way.
func (p *attachProc) up(t *testing.T, name string, a bvAddrs, args []string) *daemon {
	t.Helper()
	v := p.h.start(t, name, p.h.volume, args...)
	p.logs = append(p.logs, v)
	poll(t, 90*time.Second, name+" never answered a login", func() bool {
		select {
		case <-v.done:
			t.Fatalf("%s ended before it served (%v); its log ends:\n%s", name, v.err, v.tail(30))
		default:
		}
		c, err := dialNVMeErr(a.nvme, plannedHandoffNQN)
		if err == nil {
			c.close()
		}
		return err == nil || strings.Contains(err.Error(), "status 0x")
	})
	return v
}

func (p *attachProc) call(t *testing.T, method, address string, body map[string]any) attachReply {
	t.Helper()
	return p.callRoute(t, method, address, "/chunk/attach", body)
}

func (p *attachProc) callRoute(t *testing.T, method, address, route string, body map[string]any) attachReply {
	t.Helper()
	target := "http://" + address + route
	var data io.Reader
	if method == http.MethodGet {
		target += "?" + url.Values{"volume": {"n1"}}.Encode()
	} else {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		data = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, target, data)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return attachReply{Code: "no answer", body: err.Error()}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return attachReply{Code: "no answer", body: err.Error()}
	}
	r := attachReply{status: resp.StatusCode, body: string(b)}
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatalf("%s %s: %d, not JSON: %s", method, route, resp.StatusCode, b)
	}
	if r.HostNQN != "" {
		p.hosts = append(p.hosts, r.attachHost)
	} else {
		p.texts = append(p.texts, r.body)
	}
	return r
}

// attach names the incarnation by the record: a restored volume's start line is
// another one than startIncarnation reads.
func (p *attachProc) attach(t *testing.T, a bvAddrs, expect, label string) attachReply {
	t.Helper()
	return p.call(t, http.MethodPost, a.status, map[string]any{"volumeID": "n1", "at": fmt.Sprintf("%s,%d", p.id, p.record(t).Epoch), "expect": expect, "host": label})
}

// noCall: this program has no attach call at all.
func (r attachReply) noCall() bool {
	return r.status == http.StatusNotFound && strings.Contains(r.body, "no /chunk route")
}

// mustAttach gives the volume to label. Without the call the test has failed
// and goes on with a made-up host, to show what the program does.
func (p *attachProc) mustAttach(t *testing.T, a bvAddrs, expect, label string) attachHost {
	t.Helper()
	r := p.attach(t, a, expect, label)
	if r.noCall() {
		t.Errorf("attach for %s: %s", label, r.body)
		return attachHost{Right: "none", HostNQN: "nqn.2026-12.io.seaweedfs:" + label, HostID: fmt.Sprintf("00000000-0000-4000-8000-0000000000%02x", label[len(label)-1])}
	}
	if r.status != http.StatusOK || r.Right == "" || r.HostNQN == "" || r.HostID == "" || r.Address != a.nvme {
		t.Fatalf("attach for %s with expect %q: %d, code %q, right %q, address %q; want it done at %s", label, expect, r.status, r.Code, r.Right, r.Address, a.nvme)
	}
	return r.attachHost
}

func (h attachHost) dial(t *testing.T, a bvAddrs) (*nvmeInitiator, error) {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(h.HostID, "-", ""))
	if err != nil || len(b) != 16 {
		t.Fatalf("the host identifier %q is not a UUID: %v", h.HostID, err)
	}
	return dialNVMeWith(a.nvme, plannedHandoffNQN, h.HostNQN, [16]byte(b), h.DHCHAPSecret)
}

func (h attachHost) mustDial(t *testing.T, a bvAddrs) *nvmeInitiator {
	t.Helper()
	c, err := h.dial(t, a)
	if err != nil {
		t.Fatalf("the login with the current right %s: %v", h.Right, err)
	}
	return c
}

// mustRefuse: 84h with Do Not Retry.
func (h attachHost) mustRefuse(t *testing.T, a bvAddrs, what string) {
	t.Helper()
	c, err := h.dial(t, a)
	if err == nil {
		c.close()
		t.Errorf("%s got in; want 84h, Do Not Retry", what)
	} else if !strings.Contains(err.Error(), "status 0x8308") {
		t.Errorf("%s: %v; want 84h, Do Not Retry (0x8308)", what, err)
	}
}

func (p *attachProc) mustShow(t *testing.T, a bvAddrs, right, door string) {
	t.Helper()
	if r := p.call(t, http.MethodGet, a.status, nil); r.status != http.StatusOK || r.Right != right || r.Door != door {
		t.Errorf("show: %d %s; want right %q, door %q", r.status, r.body, right, door)
	}
}

// requireNoNames: with the name a host gets in, so no log, no status and
// no error has one, neither the name nor the identifier.
func (p *attachProc) requireNoNames(t *testing.T, statusAddrs ...string) {
	t.Helper()
	places := map[string]string{"an answer that is not an attach": strings.Join(p.texts, "\n")}
	for _, d := range p.logs {
		b, err := os.ReadFile(d.log)
		if err != nil {
			t.Fatal(err)
		}
		places["the log of "+d.name] = string(b)
	}
	for _, address := range statusAddrs {
		for _, page := range []string{"/status", "/status/chunk", "/status/nvme", "/status/guests", "/status/durable", "/metrics"} {
			resp, err := http.Get("http://" + address + page + "?volume=n1")
			if err != nil {
				t.Fatalf("%s%s: %v", address, page, err)
			}
			b, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			places[page] = string(b)
		}
	}
	for where, text := range places {
		for _, h := range p.hosts {
			for _, secret := range []string{h.HostNQN, strings.TrimPrefix(h.HostNQN, "nqn.2014-08.org.nvmexpress:uuid:"), h.HostID, strings.ReplaceAll(h.HostID, "-", "")} {
				if i := strings.Index(text, secret); i >= 0 {
					t.Errorf("%s names the host of right %s: ...%s", where, h.Right, text[max(0, i-80):i+len(secret)])
				}
			}
		}
	}
}

func block(tag string) []byte { return bytes.Repeat([]byte(tag), 4096/len(tag)) }

// A restore makes a new copy, and every right of the copy before is void,
// also one with the same number.
func TestBlock12Attach_ARestoreVoidsTheRight(t *testing.T) {
	p := newAttachProc(t)
	flag, a := p.attachFlag(t), p.own()
	first := p.up(t, "attach-first-copy", a, append(p.args("s1", p.base, a, flag...), scheduleOff...))
	old := p.mustAttach(t, a, "none", "vm-a")
	c := old.mustDial(t, a)
	guestWriteAndCut(t, p.namedProc, first, c, a.status, 5)
	c.close()
	first.kill(t)

	dead := p.record(t)
	root, locks := filepath.Join(p.h.dir, "attach-restored"), filepath.Join(p.h.dir, "attach-restore-locks")
	if err := errors.Join(os.Mkdir(root, 0o700), os.Mkdir(locks, 0o700)); err != nil {
		t.Fatal(err)
	}
	b := bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	args := append(p.restoreArgs("s2", root, locks, b, fmt.Sprintf("%s,%d,%d", p.id, dead.Gen, dead.History()), "s1/r1", "off"), scheduleOff...)
	p.up(t, "attach-second-copy", b, append(args, flag...))
	old.mustRefuse(t, b, "the host of the copy before, at the restored one before any attach")
	now := p.mustAttach(t, b, "none", "vm-b")
	if number := func(right string) string { return right[strings.LastIndexByte(right, '.')+1:] }; old.Right != "none" && (now.Right == old.Right || number(now.Right) != number(old.Right)) {
		t.Errorf("the rights are %q and %q; want the same number for another copy", old.Right, now.Right)
	}
	if r := p.attach(t, b, old.Right, "vm-c"); r.Code != "right_mismatch" || r.Right != now.Right {
		t.Errorf("attach with the right of the copy before: %d %s; want right_mismatch and the current right", r.status, r.body)
	}
	old.mustRefuse(t, b, "the host of the copy before, at the restored one")
	c = now.mustDial(t, b)
	defer c.close()
	if got := c.read(t, 5, 4096); !bytes.Equal(got, block("first-guest-wr!!")) {
		t.Error("the restored volume does not read back the block of the checkpoint")
	}
	p.requireNoNames(t, b.status)
}

// A stop, clean or by a kill, ends the right: show says so, its host is
// refused, and an attach with it gives the next one.
func TestBlock12Attach_AStopEndsTheRight(t *testing.T) {
	p := newAttachProc(t)
	a := p.own()
	args := append(p.args("s1", p.base, a, p.attachFlag(t)...), scheduleOff...)
	v := p.up(t, "attach-start-0", a, args)
	right, tag := "none", block("answered-write!!")
	for i, stop := range []func(){func() { v.term(t, 30*time.Second) }, func() { v.kill(t) }} {
		h := p.mustAttach(t, a, right, "vm-a")
		c := h.mustDial(t, a)
		c.write(t, uint64(i), tag)
		c.flush(t)
		c.close()
		stop()
		v = p.up(t, fmt.Sprintf("attach-start-%d", i+1), a, args)
		p.mustShow(t, a, h.Right, "ended")
		h.mustRefuse(t, a, "the host of before the stop")
		right = h.Right
	}
	h := p.mustAttach(t, a, right, "vm-b")
	c := h.mustDial(t, a)
	defer c.close()
	for i := range uint64(2) {
		if !bytes.Equal(c.read(t, i, 4096), tag) {
			t.Errorf("the write that was answered before stop %d does not read back", i)
		}
	}
	p.requireNoNames(t, a.status)
}

// The way out: with a damaged record nobody gets in and no attach is taken;
// detach and a new claim make a new copy, and that one takes an attach.
func TestBlock12Attach_ADamagedRecordEndsWithDetachAndClaim(t *testing.T) {
	p := newAttachProc(t)
	flag, a := p.attachFlag(t), p.own()
	args := append(p.args("s1", p.base, a, flag...), scheduleOff...)
	v := p.up(t, "attach-good", a, args)
	h := p.mustAttach(t, a, "none", "vm-a")
	c := h.mustDial(t, a)
	guestWriteAndCut(t, p.namedProc, v, c, a.status, 5)
	c.close()
	v.term(t, 30*time.Second)
	files := attachRecords(t, p.base)
	if len(files) != 1 {
		t.Fatalf("after an attach there are %d attach records below the volume's root: %v; want one", len(files), files)
	}
	good, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(files[0], good[:len(good)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	v = p.up(t, "attach-damaged", a, args)
	if r := p.call(t, http.MethodGet, a.status, nil); r.Door != "uncertain" {
		t.Errorf("show with a damaged record: %d %s; want door uncertain", r.status, r.body)
	}
	h.mustRefuse(t, a, "the host of the damaged record")
	for _, expect := range []string{"none", h.Right} {
		if r := p.attach(t, a, expect, "vm-b"); r.Code != "attach_record_uncertain" {
			t.Errorf("attach with expect %q and a damaged record: %d %s; want attach_record_uncertain", expect, r.status, r.body)
		}
	}
	p.detach(t, v, a)
	root := filepath.Join(p.h.dir, "attach-claimed")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	rec := p.record(t)
	p.at = fmt.Sprintf("%s,%d", p.id, rec.Gen)
	v = p.up(t, "attach-new-copy", a, append(p.args("s1", root, a, flag...), scheduleOff...))
	c = p.mustAttach(t, a, "none", "vm-b").mustDial(t, a)
	defer c.close()
	if got := c.read(t, 5, 4096); !bytes.Equal(got, block("first-guest-wr!!")) {
		t.Error("the new copy does not read back the block of the checkpoint")
	}
	p.requireNoNames(t, a.status)
}

// attachRecords finds the attach records below root by their first line.
func attachRecords(t *testing.T, root string) []string {
	t.Helper()
	var found []string
	if err := filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err != nil || !e.Type().IsRegular() {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, 4096))
		line, _, _ := bytes.Cut(b, []byte("\n"))
		if bytes.Contains(line, []byte(`"copy":`)) && bytes.Contains(line, []byte(`"login":`)) {
			found = append(found, path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return found
}

// detach detaches the volume and waits for the end of its process.
func (p *attachProc) detach(t *testing.T, v *daemon, a bvAddrs) {
	t.Helper()
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", a.status, "--at", startIncarnation(t, v), "--timeout", "120s"); code != 0 {
		t.Fatalf("the detach: exit %d: %s %s", code, out, errOut)
	}
	if err := v.wait(30 * time.Second); err != nil {
		t.Fatalf("the detached process: %v; its log ends:\n%s", err, v.tail(20))
	}
}

// An attach and a detach at the same time. The detach is done; the attach
// was before it or is refused, and in neither case can its host write to the
// volume afterwards. (The places inside the call need the hook of the change.)
func TestBlock12Attach_AttachAgainstDetach(t *testing.T) {
	p := newAttachProc(t)
	flag, a := p.attachFlag(t), p.own()
	for i := range 5 {
		root := filepath.Join(p.h.dir, fmt.Sprintf("attach-detach-%d", i))
		if err := os.Mkdir(root, 0o700); err != nil {
			t.Fatal(err)
		}
		v := p.up(t, fmt.Sprintf("attach-detach-%d", i), a, append(p.args("s1", root, a, flag...), scheduleOff...))
		h := p.mustAttach(t, a, "none", "vm-a")
		at := startIncarnation(t, v)
		answered := make(chan attachReply, 1)
		go func() {
			answered <- p.call(t, http.MethodPost, a.status, map[string]any{"volumeID": "n1", "at": at, "expect": h.Right, "host": "vm-b"})
		}()
		p.detach(t, v, a)
		r := <-answered
		t.Logf("round %d: the attach beside the detach: %d %q", i, r.status, r.Code)
		if r.noCall() {
			t.Errorf("round %d: attach: %s", i, r.body)
		}
		rec := p.record(t)
		if rec.State != layout.StateDetached {
			t.Fatalf("round %d: after the detach the record is %s", i, layout.StateName(rec.State))
		}
		p.at = fmt.Sprintf("%s,%d", p.id, rec.Gen)
	}
	p.requireNoNames(t)
}

// The checkpoint: an attach during a checkpoint is done, and so is the
// checkpoint.
func TestBlock12Attach_AttachDuringACheckpoint(t *testing.T) {
	p := newAttachProc(t)
	a := p.own()
	v := p.up(t, "attach-checkpoint", a, append(p.args("s1", p.base, a, p.attachFlag(t)...), scheduleOff...))
	h := p.mustAttach(t, a, "none", "vm-a")
	c := h.mustDial(t, a)
	defer c.close()
	for i := range uint64(256) {
		c.write(t, i*16, block(fmt.Sprintf("block-%09d\n", i)))
	}
	c.flush(t)
	before := p.record(t).Gen
	type cutResult struct {
		text string
		code int
	}
	at, cut := startIncarnation(t, v), make(chan cutResult, 1)
	go func() {
		out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", at, "--timeout", "60s")
		cut <- cutResult{out + errOut, code}
	}()
	b := p.mustAttach(t, a, h.Right, "vm-b")
	if r := <-cut; r.code != 0 || p.record(t).Gen == before {
		t.Errorf("the checkpoint beside the attach: exit %d, record generation %d before and %d after: %s", r.code, before, p.record(t).Gen, r.text)
	}
	h.mustRefuse(t, a, "vm-a after the attach for vm-b")
	d := b.mustDial(t, a)
	defer d.close()
	for i := range uint64(256) {
		if !bytes.Equal(d.read(t, i*16, 4096), block(fmt.Sprintf("block-%09d\n", i))) {
			t.Fatalf("vm-b does not read what vm-a was answered for at block %d", i*16)
		}
	}
	p.requireNoNames(t, a.status)
}

// Without the flag nothing changes: no attach call, no file, and a host
// gets in as in 1.2.
func TestBlock12Attach_WithoutTheFlagNothingChanges(t *testing.T) {
	p := newAttachProc(t)
	a := p.own()
	v := p.up(t, "attach-no-flag", a, append(p.args("s1", p.base, a), scheduleOff...))
	if r := p.attach(t, a, "none", "vm-a"); r.status == http.StatusOK || r.HostNQN != "" {
		t.Errorf("attach without the flag was done: %d %s", r.status, r.body)
	}
	c := p.serve(t, v, a.nvme)
	defer c.close()
	guestWriteAndCut(t, p.namedProc, v, c, a.status, 5)
	if files := attachRecords(t, p.base); len(files) != 0 {
		t.Errorf("without the flag there are attach records: %v", files)
	}
}

// nvmeCounters is what the target received so far, from its own status page.
func nvmeCounters(t *testing.T, a bvAddrs) nvme.Stats {
	t.Helper()
	resp, err := http.Get("http://" + a.status + "/status/nvme?volume=n1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var s volume.NVMeStatus
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil || resp.StatusCode != http.StatusOK || s.Stats.WriteCommands == 0 {
		t.Fatalf("/status/nvme: %d, %v, %d writes", resp.StatusCode, err, s.Stats.WriteCommands)
	}
	return s.Stats
}

// A host with the Linux kernel's driver writes when the volume goes to
// another one. The volume's own log and counters show that the old host came back,
// was refused each time, and that no command of it was taken after the handoff; the
// new host reads every block that the old one was answered for. The kernel is alone
// behind a relay: each connection there is one of its attempts. If it never comes
// back, nothing is proven and the test fails.
//
// Whether the disk then ends by itself is the kernel's doing: the test says what
// this kernel did. One kernel host: the new host is the fixture's client.
func TestBlock12Attach_KernelHostLosesTheVolume(t *testing.T) {
	if os.Getenv("SWBLOCK_ATTACH_KERNEL") != "1" {
		t.Skip("SWBLOCK_ATTACH_KERNEL=1 runs it: root and nvme-tcp, on a disposable host")
	}
	p := newAttachProc(t)
	a := p.own()
	v := p.up(t, "attach-kernel", a, append(p.args("s1", p.base, a, p.attachFlag(t)...), scheduleOff...))
	h := p.mustAttach(t, a, "none", "vm-a")
	relay := startMasterProxy(t, a.nvme)
	attempts := func() int {
		relay.mu.Lock()
		defer relay.mu.Unlock()
		return len(relay.conns) / 2
	}
	host, port, err := net.SplitHostPort(relay.addr)
	if err != nil {
		t.Fatal(err)
	}
	fabric, err := os.OpenFile("/dev/nvme-fabrics", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fabric.Close() })
	if _, err := fmt.Fprintf(fabric, "transport=tcp,traddr=%s,trsvcid=%s,nqn=%s,hostnqn=%s,hostid=%s,nr_io_queues=1", host, port, plannedHandoffNQN, h.HostNQN, h.HostID); err != nil {
		t.Fatalf("kernel connect with the current right: %v", err)
	}
	answer, err := io.ReadAll(io.LimitReader(fabric, 4096))
	if err != nil {
		t.Fatal(err)
	}
	instance, err := retryControllerInstance(string(answer))
	if err != nil {
		t.Fatal(err)
	}
	name := "nvme" + strconv.Itoa(instance)
	controller := filepath.Join("/sys/class/nvme", name)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := disconnectRetryController(ctx, controller, plannedHandoffNQN); err != nil {
			t.Error(err)
		}
	})
	device := ""
	poll(t, 20*time.Second, "the kernel made no disk for the volume", func() bool {
		blocks, _ := filepath.Glob("/sys/block/nvme*n*")
		for _, b := range blocks {
			nqn, _ := os.ReadFile(filepath.Join(b, "device", "subsysnqn"))
			info, err := os.Stat("/dev/" + filepath.Base(b))
			if strings.TrimSpace(string(nqn)) == plannedHandoffNQN && err == nil && info.Mode()&os.ModeDevice != 0 {
				device = "/dev/" + filepath.Base(b)
			}
		}
		return device != ""
	})
	disk, err := os.OpenFile(device, os.O_RDWR|unix.O_DIRECT|unix.O_EXCL, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	page, err := unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	const blocks = 2048
	type ending struct {
		answered int
		err      error
	}
	some, ended, stop := make(chan struct{}), make(chan ending, 1), make(chan struct{})
	go func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				ended <- ending{i, nil}
				return
			default:
			}
			binary.LittleEndian.PutUint64(page, uint64(i)+1)
			if _, err := disk.WriteAt(page, int64(i%blocks)*4096); err != nil {
				ended <- ending{i, err}
				return
			}
			if i == 100 {
				close(some)
			}
		}
	}()
	select {
	case <-some:
	case e := <-ended:
		t.Fatalf("the kernel host stopped after %d writes: %v", e.answered, e.err)
	}
	before, began := attempts(), time.Now()
	b := p.mustAttach(t, a, h.Right, "vm-b")
	called := time.Since(began)
	atHandoff := nvmeCounters(t, a)
	c, err := b.dial(t, a)
	if err != nil {
		close(stop)
		e := <-ended
		t.Fatalf("vm-b does not get in after its attach: %v; the kernel host of vm-a wrote on, %d writes answered, its error: %v", err, e.answered, e.err)
	}
	defer c.close()
	c.read(t, 0, 4096)
	t.Logf("from the call to its answer %v, to the first read of vm-b %v", called, time.Since(began))
	var u unix.Utsname
	if err := unix.Uname(&u); err != nil {
		t.Fatal(err)
	}
	release := unix.ByteSliceToString(u.Release[:])
	var e ending
	select {
	case e = <-ended:
		t.Logf("OBSERVED, Linux %s: the write of vm-a ended by itself", release)
	case <-time.After(60 * time.Second):
		t.Logf("OBSERVED, Linux %s: 60 s after the attach the write of vm-a still waits; the test disconnects that host", release)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := disconnectRetryController(ctx, controller, plannedHandoffNQN); err != nil {
			t.Fatal(err)
		}
		e = <-ended
	}
	t.Logf("the kernel host of vm-a: %d writes answered, then %v, %v after the call", e.answered, e.err, time.Since(began))
	reads := uint64(1)
	for i := max(0, e.answered-blocks); i < e.answered; i++ {
		reads++
		got := binary.LittleEndian.Uint64(c.read(t, uint64(i%blocks), 4096))
		// The one write without an answer may have landed.
		if got != uint64(i)+1 && !(i == e.answered-blocks && got == uint64(e.answered)+1) {
			t.Fatalf("block %d: vm-b reads write %d; vm-a was answered for write %d", i%blocks, got, i+1)
		}
	}
	poll(t, 60*time.Second, "the kernel still has the controller of vm-a", func() bool {
		_, err := os.Stat(controller)
		return errors.Is(err, fs.ErrNotExist)
	})
	raw, err := os.ReadFile(v.log)
	if err != nil {
		t.Fatal(err)
	}
	_, after, found := strings.Cut(string(raw), ": right "+b.Right+" for ")
	if !found {
		t.Fatal("the volume's log has no line for the right of vm-b")
	}
	came, refused := attempts()-before, strings.Count(after, "nvme: admin Connect refused, status 0x8308: host without the current right")
	if came == 0 {
		t.Fatal("NOT PROVEN: the kernel host of vm-a never came back after the handoff")
	}
	if in, ofB := strings.Count(after, " Connect accepted "), strings.Count(after, " Connect accepted right="+b.Right+" "); came != refused || in != 2 || ofB != 2 {
		t.Errorf("after the handoff: %d attempts of vm-a, %d refused; %d logins accepted, %d of vm-b; want each attempt refused and only the two logins of vm-b", came, refused, in, ofB)
	}
	now := nvmeCounters(t, a)
	if w, f, r := now.WriteCommands-atHandoff.WriteCommands, now.FlushCommands-atHandoff.FlushCommands, now.ReadCommands-atHandoff.ReadCommands; w != 0 || f != 0 || r != reads {
		t.Errorf("after the handoff the volume took %d writes, %d flushes, %d reads; vm-b sent 0, 0, %d", w, f, r, reads)
	}
	t.Logf("after the handoff: %d attempts of the kernel host of vm-a, %d refused; %d writes, %d flushes and %d reads taken, of them %d reads of vm-b", came, refused, now.WriteCommands-atHandoff.WriteCommands, now.FlushCommands-atHandoff.FlushCommands, now.ReadCommands-atHandoff.ReadCommands, reads)
	h.mustRefuse(t, a, "vm-a after the attach for vm-b")
	p.requireNoNames(t, a.status)
}
