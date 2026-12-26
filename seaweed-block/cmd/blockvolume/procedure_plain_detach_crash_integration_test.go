//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// P12.6 / INV-WS-SEAL-REPLAY-001: a SIGKILL during plain-seal upload
// must not strand the hand-over. The kill is witnessed by a new chunk object
// of the volume and an active HEAD whose current root, position, state and
// claim are the baseline's, not by a delay or a successful CLI exit.
func TestProcedureKillDuringPlainDetachThenCompleteHandoff(t *testing.T) {
	env := startHandoffEnv(t, 2)
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off", "--chunk-upload-concurrency", "1"}
	holder := env.start(t, "holder-before-detach-kill", "s1")
	e := env.adopt(t, holder, "s1")
	env.writeCutCrashImage(t, 'A')
	env.h.command(t, "ops", "chunk", "cut", "--volume", "v1", "--status-addr", env.hosts["s1"].status)
	out, _ := env.h.command(t, env.chunkShow()...)
	before, err := parseLayoutHead(out)
	if err != nil || before.State != "" || before.ClaimID == "" || before.Epoch != e {
		t.Fatalf("baseline HEAD: %+v: %v", before, err)
	}
	// No session may be open at the baseline: the session seen at the kill
	// must be the detach's own, not a cut's.
	if before.Activity.Session != "" {
		t.Fatalf("setup: baseline HEAD has an open %s session %q", before.Activity.Kind, before.Activity.Session)
	}
	// The witness: v1's chunk objects, by the shared walk that fails on any
	// listing that is not a complete listing of its directory (f1FilerCount,
	// filerWalkCount), and only files that parse as chunks of v1's own pool
	// (cutChunkObject). A NEW object is required, never a count.
	shown, _ := env.h.command(t, env.chunkShow()...)
	volDir, err := shownVolumeDir(shown)
	if err != nil {
		t.Fatal(err)
	}
	chunks := func() map[string]bool {
		got := map[string]bool{}
		f1FilerCount(t, env, func(full string, dir bool) bool {
			if cutChunkObject(env.chunkPath, volDir, full, dir) {
				got[full] = true
			}
			return false
		})
		return got
	}
	env.writeCutCrashImage(t, 'B')
	baseline := chunks()
	cli := env.h.start(t, "plain-detach-interrupted", env.h.cli, "ops", "chunk", "detach", "--plain",
		"--volume", "v1", "--status-addr", env.hosts["s1"].status, "--timeout", plainDetachTimeout.String())
	uploadDeadline := time.Now().Add(60 * time.Second)
	for {
		select {
		case <-cli.done:
			t.Fatal("detach finished before the mid-upload kill witness")
		default:
		}
		if newIn(chunks(), baseline) > 0 {
			break
		}
		if time.Now().After(uploadDeadline) {
			t.Fatal("plain detach stored no new immutable object")
		}
		time.Sleep(2 * time.Millisecond)
	}
	// Stop only this child before reading the remote proof, so the uploader
	// cannot cross its CAS while the test verifies where the kill will land.
	if err := holder.proc.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	out, _ = env.h.command(t, env.chunkShow()...)
	atKill, err := parseLayoutHead(out)
	// Mid-upload: the detach's session is open (its one HEAD write, before
	// its first upload) and nothing is published: the position, the state and
	// the claim are those of the baseline.
	if err != nil || atKill.Gen != before.Gen+1 || atKill.Activity.Kind != layout.ActSnap || atKill.Activity.Session == "" ||
		atKill.State != "" || atKill.ClaimID != before.ClaimID || atKill.Position != before.Position || !bytes.Equal(atKill.Current, before.Current) {
		t.Fatalf("missed mid-upload window: before=%+v stopped=%+v: %v", before, atKill, err)
	}
	t.Logf("kill witness: %d new chunk object(s) of v1 (%d before), HEAD gen=%d LSN=%d and its current root unchanged, session %s open", newIn(chunks(), baseline), len(baseline), atKill.Gen, atKill.Position, atKill.Activity.Session)
	select {
	case <-cli.done:
		t.Fatal("detach completed or aborted before the verified kill window")
	default:
	}
	holder.kill(t)
	var exited *exec.ExitError
	if !errors.As(holder.err, &exited) {
		t.Fatalf("holder did not have a signal exit: %v", holder.err)
	}
	status, ok := exited.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("holder exit %v; want SIGKILL", exited)
	}
	if err := cli.wait(15 * time.Second); err == nil {
		t.Fatal("interrupted detach unexpectedly returned success")
	}
	select {
	case <-cli.done:
	default:
		t.Fatal("interrupted detach command did not join")
	}
	// No graceful Close ran. Reopen the same root and prove every Flush-
	// acknowledged block survives before retrying the public plain detach.
	holder = env.start(t, "holder-after-detach-kill", "s1")
	if got := env.adopt(t, holder, "s1"); got != e {
		t.Fatalf("reopened epoch %d; want %d", got, e)
	}
	env.requireCutCrashImage(t, "s1", 'B')
	g := env.seal(t, "s1", e)
	l := env.sealedLSN(t, e, g)
	if l <= before.Position {
		t.Fatalf("retry did not publish the acknowledged image: remote LSN %d <= baseline %d", l, before.Position)
	}
	if again := plainDetachReplay(t, env, "s1", e); again != g {
		t.Fatalf("plain seal replay changed generation %d -> %d", g, again)
	}
	env.revoke(t, e, g)
	if err := holder.wait(30 * time.Second); err != nil {
		t.Fatalf("revoked restarted holder did not exit cleanly: %v", err)
	}
	env.waitAck(t, e, g)
	out, _ = env.h.command(t, env.moveClean(e, "s2", "move-v1-1")...)
	_, mustU := fatalOn(t)
	e2 := mustU(movedEpochTo(out, e, g, l, "s2"))
	next := env.start(t, "holder-after-clean-move", "s2")
	if got := env.adopt(t, next, "s2"); got != e2 {
		t.Fatalf("clean move adopted epoch %d; want %d", got, e2)
	}
	// A fresh root on another host cannot satisfy this from the source WAL.
	env.requireCutCrashImage(t, "s2", 'B')
	verified, _ := env.h.command(t, "ops", "chunk", "verify", "--master", env.h.masterAddr, "--volume", "v1",
		"--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath,
		"--depth", "data", "--timeout", "60s")
	var result layout.VerifyResult
	if err := json.Unmarshal([]byte(verified), &result); err != nil || !result.Complete ||
		len(result.Findings) != 0 || result.Chunks == 0 {
		t.Fatalf("post-move data verify incomplete or corrupt: %s: %v", verified, err)
	}
}

// plainDetachTimeout is the --timeout of the detach and of its replay.
const plainDetachTimeout = 120 * time.Second

// plainDetachReplay asks the plain seal again and returns the generation it
// names. The holder keeps an ended detach's slot for its --timeout plus 5 s
// (its observation slack) and answers cut_busy (detach_in_progress) until
// then: the replay is asked again every 2 s, for that long plus 60 s; any
// other answer fails at once.
func plainDetachReplay(t *testing.T, env *handoffEnv, id string, e uint64) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), plainDetachTimeout+5*time.Second+60*time.Second)
	defer cancel()
	var g uint64
	try := 0
	err := waits.Poll(ctx, "the plain seal replay after the detach's slot", 2*time.Second, func(pctx context.Context) (bool, error) {
		try++
		stdout, stderr, code, err := env.h.runCtx(pctx, t, "ops", "chunk", "detach", "--plain", "--volume", "v1",
			"--status-addr", env.hosts[id].status, "--timeout", plainDetachTimeout.String())
		if err != nil {
			if pctx.Err() != nil {
				return false, err // the replay's own cap ended this ask
			}
			t.Fatalf("plain seal replay: %v", err)
		}
		if code == 0 {
			var err error
			if g, err = sealedGen(stdout, stderr, e); err != nil {
				t.Fatalf("plain seal replay: %v", err)
			}
			t.Logf("plain seal replay: generation %d on try %d", g, try)
			return true, nil
		}
		var answer struct {
			Code      string `json:"code"`
			Reason    string `json:"reason"`
			Retryable bool   `json:"retryable"`
		}
		if code != 4 || json.Unmarshal([]byte(stdout), &answer) != nil || answer.Code != "cut_busy" || answer.Reason != "detach_in_progress" || !answer.Retryable {
			t.Fatalf("plain seal replay: exit %d\nstdout: %s\nstderr: %s", code, stdout, stderr)
		}
		return false, fmt.Errorf("still busy on try %d: %s", try, stdout)
	})
	if err != nil {
		t.Fatalf("plain seal replay: %v", err)
	}
	return g
}
