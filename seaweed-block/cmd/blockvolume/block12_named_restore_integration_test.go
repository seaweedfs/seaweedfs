//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// restoreArgs is a named process's command line under the operator's
// restore: --restore with the holder shown and the fence statement, given
// INSTEAD of --at. An empty statement leaves the flag out.
func (p *namedProc) restoreArgs(server, root, locks string, a bvAddrs, version, from, fenced string) []string {
	args := []string{"--volume-lock-dir-test-only", locks, "--named-volume", "n1", "--restore", version, "--restore-from", from,
		"--server-id", server, "--replica-id", "r1",
		"--data-addr", a.data, "--ctrl-addr", a.ctrl, "--status-addr", a.status,
		"--durable-root", root, "--durable-impl", "walstore-chunk",
		"--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--chunk-control-endpoint",
		"--nvme-listen", a.nvme, "--nvme-subsysnqn", plannedHandoffNQN}
	if fenced != "" {
		args = append(args, "--restore-fenced", fenced)
	}
	return args
}

// exitDetail decodes the detail of d's last-exit record from its final line.
// The line carries the record's exact JSON after record=, and the cure before
// it is printed quoted: quotes inside the detail are escaped in both, so the
// raw log is never searched for a text that contains quotes.
func exitDetail(t *testing.T, d *daemon) string {
	t.Helper()
	line := d.line("blockvolume: exiting status=")
	i := strings.Index(line, "record=")
	if i < 0 {
		t.Fatalf("%s printed no final line with its exit record; its log ends:\n%s", d.name, d.tail(20))
	}
	var rec struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(line[i+len("record="):])), &rec); err != nil {
		t.Fatalf("%s: the exit record on the final line does not decode: %v: %s", d.name, err, line)
	}
	return rec.Detail
}

// THE PROCESS ROW OF THE NAMED RESTORE, against a real
// filer, by the real binaries, with no master.
//
// Host A serves the named volume to a guest: one block is written and CUT
// (the protected position P), a second block is written and acknowledged
// AFTER P. A's process is KILLED (SIGKILL): the record stays Live and names
// A. Then, as an operator would:
//
//   - the show (a read: the record's bytes unchanged) prints the record and
//     the exact restore arguments;
//   - a restore with NO fence statement is refused at the flags: nothing
//     read, nothing created, the record unchanged; a restore with the store
//     away ends restartable and its final line carries the restore's
//     arguments;
//   - host T, on a FRESH root, starts with the restore arguments shown and
//     the statement: it serves; the guest reads THE IMAGE AT P (the block
//     cut before P; the block acknowledged after P is given up and reads
//     zeros); the record names T at history + 1 and epoch + 1; the start line
//     prints the arguments, the statement and the cold-boot sentence;
//   - a request with A's old token at T's entry is refused
//     (named_incarnation_mismatch);
//   - A started again on its old root is refused for good (exit 78) and told
//     what the record shows; the record is unchanged and T goes on serving;
//   - then T's cut, its detach, and the volume's delete.
func TestBlock12Named_TheRestoreOfAVolumeWhoseHolderIsGone(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	filer, base := p.env.cluster.filerGRPC, p.env.chunkPath
	other := func() bvAddrs {
		return bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	}
	kept := bytes.Repeat([]byte("cut-before-P-kept"), 4096/17+1)[:4096]
	lost := bytes.Repeat([]byte("acked-after-P-lost"), 4096/18+1)[:4096]
	zeros := make([]byte, 4096)

	// A serves, cuts at P, acknowledges one more write, and is killed.
	volA := p.h.start(t, "named-holder-a", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, volA, a.nvme)
	c.write(t, 5, kept)
	c.flush(t)
	tokenA := startIncarnation(t, volA)
	if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", tokenA, "--timeout", "120s"); code != 0 {
		t.Fatalf("A's cut: exit %d: %s %s", code, out, errOut)
	}
	c.write(t, 6, lost)
	c.flush(t)
	if got := c.read(t, 6, 4096); !bytes.Equal(got, lost) {
		t.Fatal("A does not read back the block it acknowledged after its cut")
	}
	c.close()
	volA.kill(t)
	dead := p.record(t)
	if dead.State != layout.StateLive || dead.Holder != "s1/r1" || dead.Position == 0 {
		t.Fatalf("after A's kill the record is %s, held by %q, position %d; want live, s1/r1, a cut position", layout.StateName(dead.State), dead.Holder, dead.Position)
	}
	deadBytes := p.recordBytes(t)
	version := fmt.Sprintf("%s,%d,%d", p.id, dead.Gen, dead.History())

	// The show: a read.
	out, errOut, code := p.env.h.run(t, "ops", "chunk", "named-restore-show", "--chunk-filer", filer, "--chunk-path", base, "--name", "n1")
	var shown map[string]any
	_ = json.Unmarshal([]byte(out), &shown)
	wantArgs := fmt.Sprintf("--restore %s --restore-from s1/r1 --restore-fenced", version)
	if code != 0 || shown["state"] != "live" || shown["holder"] != "s1/r1" || shown["id"] != p.id.String() ||
		!strings.Contains(fmt.Sprint(shown["restore_args"]), wantArgs) || !strings.Contains(fmt.Sprint(shown["a_restore_gives_up"]), "ALL acknowledged writes") ||
		!strings.Contains(fmt.Sprint(shown["cold_boot"]), "COLD BOOT") {
		t.Fatalf("the show: exit %d: %s %s; want the live record held by s1/r1, the restore arguments %q, what a restore gives up and the cold-boot sentence", code, out, errOut, wantArgs)
	}
	if !bytes.Equal(p.recordBytes(t), deadBytes) {
		t.Fatal("the show changed the record")
	}
	t.Logf("NAMED-RESTORE show: %s", strings.TrimSpace(out))

	// T: another host, its own lock directory and a FRESH root.
	rootT, locksT := filepath.Join(p.h.dir, "restore-target-root"), filepath.Join(p.h.dir, "restore-target-locks")
	for _, d := range []string{rootT, locksT} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	// No fence statement: refused at the flags.
	unfenced := p.h.start(t, "named-restore-unfenced", p.h.volume, p.restoreArgs("s2", rootT, locksT, other(), version, "s1/r1", "")...)
	if code := exited(t, unfenced, 60*time.Second, "the restore with no fence statement"); code == 0 || !unfenced.has("--restore-fenced") {
		t.Fatalf("the restore with no fence statement ended with %d; want a refusal naming --restore-fenced; its log ends:\n%s", code, unfenced.tail(20))
	}
	if _, err := os.Stat(filepath.Join(rootT, p.id.String())); !os.IsNotExist(err) {
		t.Fatalf("the unfenced restore created the volume's directory (%v)", err)
	}
	if !bytes.Equal(p.recordBytes(t), deadBytes) {
		t.Fatal("the unfenced restore changed the record")
	}

	// The store cannot be reached: nothing is read, and the exit still says who stated what.
	away := p.restoreArgs("s2", rootT, locksT, other(), version, "s1/r1", "off")
	for i := range away {
		if away[i] == "--chunk-filer" {
			away[i+1] = handoffAddress(t) // nothing listens there
		}
	}
	noStore := p.h.start(t, "named-restore-no-store", p.h.volume, away...)
	if code := exited(t, noStore, 120*time.Second, "the restore with the store away"); code != 75 || !noStore.has("named_store_unavailable") {
		t.Fatalf("the restore with the store away ended with %d; want exit 75 named_store_unavailable; its log ends:\n%s", code, noStore.tail(20))
	}
	if detail := exitDetail(t, noStore); !strings.Contains(detail, "--restore "+version) || !strings.Contains(detail, "--restore-fenced off") {
		t.Fatalf("the exit record of a restore that read nothing does not carry the restore's arguments: %s", detail)
	}
	if !bytes.Equal(p.recordBytes(t), deadBytes) {
		t.Fatal("the restore with the store away changed the record")
	}

	// The restore.
	tAddrs := other()
	began := time.Now()
	volT := p.h.start(t, "named-restore-target", p.h.volume, p.restoreArgs("s2", rootT, locksT, tAddrs, version, "s1/r1", "off")...)
	c = p.serveTimed(t, volT, tAddrs.nvme)
	served := time.Since(began)
	if got := c.read(t, 5, 4096); !bytes.Equal(got, kept) {
		t.Fatal("after the restore the block cut before P does not read the image's bytes")
	}
	if got := c.read(t, 6, 4096); !bytes.Equal(got, zeros) {
		t.Fatalf("after the restore the block acknowledged after P reads something else than the image at P (zeros): it reads A's bytes: %t", bytes.Equal(got, lost))
	}
	now := p.record(t)
	if now.State != layout.StateLive || now.Holder != "s2/r1" || now.History() != dead.History()+1 || now.Epoch != dead.Epoch+1 || now.Position != dead.Position {
		t.Fatalf("after the restore the record is %s, held by %q, history %d, epoch %d, position %d; want live, s2/r1, %d, %d, %d",
			layout.StateName(now.State), now.Holder, now.History(), now.Epoch, now.Position, dead.History()+1, dead.Epoch+1, dead.Position)
	}
	tokenT := fmt.Sprintf("%s,%d", p.id, now.Epoch)
	for _, want := range []string{"opened under the operator's restore", "--restore " + version, "--restore-from s1/r1", "--restore-fenced off",
		"after a restore the guest must COLD BOOT: no memory image of it is valid", "incarnation " + tokenT} {
		want := want
		poll(t, 30*time.Second, "the restore's start line does not print: "+want, func() bool { return volT.has(want) })
	}

	// A's old token at T's entry.
	if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", tAddrs.status, "--at", tokenA, "--timeout", "60s"); code == 0 || !strings.Contains(out+errOut, "named_incarnation_mismatch") {
		t.Fatalf("a cut with the dead holder's token at the restored holder's entry: exit %d: %s %s; want refused, named_incarnation_mismatch", code, out, errOut)
	}

	// T serves on: a write, its own cut.
	more := bytes.Repeat([]byte("the-restored-one"), 4096/16)
	c.write(t, 7, more)
	c.flush(t)
	if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", tAddrs.status, "--at", tokenT, "--timeout", "120s"); code != 0 {
		t.Fatalf("the restored holder's cut: exit %d: %s %s", code, out, errOut)
	}
	// The restored holder's own first scheduled snapshot (unless the restored
	// record already carries one) must be in the record before its bytes are taken.
	sched := p.waitScheduledTaken(t)
	held := p.recordBytes(t)

	// A comes back on its old root: refused for good, told what the record shows.
	again := p.h.start(t, "named-old-holder-again", p.h.volume, p.args("s1", p.base, other())...)
	if code := exited(t, again, 90*time.Second, "the old holder started again after the restore"); code != 78 || !again.has("opening_refused") {
		t.Fatalf("the old holder started again ended with %d; want exit 78 opening_refused; its log ends:\n%s", code, again.tail(20))
	}
	refusal := exitDetail(t, again)
	for _, want := range []string{`names host "s2/r1"`, "this local copy is not that copy", "THE OPERATOR RULE: do not start the volume from this root again", "Any writes that only this copy holds are given up"} {
		if !strings.Contains(refusal, want) {
			t.Fatalf("the old holder's refusal does not say %q: %s", want, refusal)
		}
	}
	if strings.Contains(refusal, "after the record's position") {
		t.Fatalf("the old holder's refusal ties what it lost to the record's current position (the restored holder has cut since): %s", refusal)
	}
	p.requireNoNewScheduled(t, sched)
	if !bytes.Equal(p.recordBytes(t), held) {
		t.Fatal("the old holder's refused start changed the record")
	}
	select {
	case <-volT.done:
		t.Fatalf("the restored holder ended (%v); its log ends:\n%s", volT.err, volT.tail(30))
	default:
	}
	if got := c.read(t, 7, 4096); !bytes.Equal(got, more) {
		t.Fatal("the restored holder's own block does not read back after the old holder's refused start")
	}
	c.close()

	// Stop and delete: the detach by T's token, then the delete at the sealed version.
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", tAddrs.status, "--at", tokenT, "--timeout", "120s"); code != 0 {
		t.Fatalf("the restored holder's detach: exit %d: %s %s", code, out, errOut)
	}
	if code := exited(t, volT, 30*time.Second, "the restored holder after its detach"); code != 0 {
		t.Fatalf("the restored holder after its detach exited %d; its log ends:\n%s", code, volT.tail(30))
	}
	// Its normal end, long after the restore: the final line still carries the arguments and the statement.
	if detail := exitDetail(t, volT); !strings.Contains(detail, "--restore "+version) || !strings.Contains(detail, "--restore-fenced off") {
		t.Fatalf("the exit record of the restored holder's normal end does not carry the restore's arguments: %q; its log ends:\n%s", detail, volT.tail(10))
	}
	sealed := p.record(t)
	if sealed.State != layout.StateDetached || sealed.History() != dead.History()+1 {
		t.Fatalf("after the detach the record is %s at history %d; want detached, history %d kept", layout.StateName(sealed.State), sealed.History(), dead.History()+1)
	}
	out, errOut, code = p.env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", filer, "--chunk-path", base, "--name", "n1", "--at", fmt.Sprintf("%s,%d", p.id, sealed.Gen))
	var deleted map[string]any
	_ = json.Unmarshal([]byte(out), &deleted)
	if code != 0 || deleted["outcome"] != "DELETED" {
		t.Fatalf("the delete after the restore: exit %d: %s %s", code, out, errOut)
	}
	p.noMaster(t)
	t.Logf("NAMED-RESTORE: A (s1/r1) killed at (%s, generation %d, history %d) with one block acknowledged after position %d; the show printed the arguments; an unfenced restore was refused at the flags; T (s2/r1) on a fresh root served the image at that position %.2f s after its start (the block after it reads zeros), at history %d, epoch %d; A's old token was refused at T; A started again was refused for good (exit 78); then T's cut, detach and the delete",
		p.id, dead.Gen, dead.History(), dead.Position, served.Seconds(), now.History(), now.Epoch)
}
