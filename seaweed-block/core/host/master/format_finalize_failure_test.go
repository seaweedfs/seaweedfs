package master

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

const finalizeSetupCheckpoint = "FINALIZE_SETUP_COMPLETE"
const finalizeFaultCheckpoint = "FINALIZE_POST_RENAME_FAULT"
const finalizeLogCheckpoint = "FINALIZE_LOG_ENTERED"
const finalizeWindowCheckpoint = "FINALIZE_INTENT_AND_GRANTS_CHECKED"

type blockedFinalizeLog struct{ check func() }

func (w blockedFinalizeLog) Write([]byte) (int, error) {
	fmt.Fprintln(os.Stderr, finalizeLogCheckpoint)
	w.check()
	fmt.Fprintln(os.Stderr, finalizeWindowCheckpoint)
	select {}
}

func qualifiedFinalizeFailure(out []byte, err, contextErr error, sink string) bool {
	var exit *exec.ExitError
	if contextErr != nil || !errors.As(err, &exit) || exit.ExitCode() != authority.ExitDurabilityUnknown {
		return false
	}
	for _, marker := range []string{finalizeSetupCheckpoint, finalizeFaultCheckpoint} {
		if strings.Count(string(out), marker) != 1 {
			return false
		}
	}
	if sink == "blocked" {
		return strings.Count(string(out), finalizeLogCheckpoint) == 1 && strings.Count(string(out), finalizeWindowCheckpoint) == 1
	}
	return strings.Contains(string(out), "ERROR") && strings.Contains(string(out), "supervisor restarts")
}

func TestFormatFinalizeUncertainWriteFailStops(t *testing.T) {
	for _, sink := range []string{"normal", "blocked", "setup-failure", "setup-durability-failure"} {
		t.Run(sink, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFormatFinalizeUncertainWriteChild$", "-test.count=1")
			cmd.Env = append(os.Environ(), "FINALIZE_FAILURE_CHILD="+sink)
			out, err := cmd.CombinedOutput()
			qualified := qualifiedFinalizeFailure(out, err, ctx.Err(), sink)
			if sink == "setup-failure" || sink == "setup-durability-failure" {
				expected := 1
				if sink == "setup-durability-failure" {
					expected = authority.ExitDurabilityUnknown
				}
				var exit *exec.ExitError
				if qualified || ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != expected || !strings.Contains(string(out), "injected setup") {
					t.Fatalf("setup failure was not distinguished: %v ctx=%v\n%s", err, ctx.Err(), out)
				}
				return
			}
			if !qualified {
				t.Fatalf("fault/checkpoints did not qualify exit %d: %v ctx=%v\n%s", authority.ExitDurabilityUnknown, err, ctx.Err(), out)
			}
		})
	}
}

func finalizeFailureRig(t *testing.T) *isolationRig {
	t.Helper()
	dir := upgradedStoreDir(t)
	disk, err := authority.NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Put(authority.DurableRecord{VolumeID: "v", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, WriteSeq: 1, DataAddr: hbPorts["node-b"][0], CtrlAddr: hbPorts["node-b"][1]}); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	r := newIsolationRig(t, false, dir, t.TempDir())
	r.createVolume(t, "v")
	r.place(t, "v", "node-b")
	if err := r.fgProcessHeartbeat("node-b", "capable-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ws.RenewWorkspaceLease(r.ctx, &control.WorkspaceIdentity{VolumeId: "v", ReplicaId: "r1", Epoch: 1, ServerId: "node-b"}); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestFormatFinalizeUncertainWriteChild(t *testing.T) {
	sink := os.Getenv("FINALIZE_FAILURE_CHILD")
	if sink == "" {
		t.Skip("bounded fault child")
	}
	if sink == "setup-durability-failure" {
		fmt.Fprintln(os.Stderr, "ERROR injected setup durability failure; supervisor restarts")
		os.Exit(authority.ExitDurabilityUnknown)
	}
	if sink == "setup-failure" {
		t.Fatal("injected setup failure before checkpoints")
	}
	r := finalizeFailureRig(t)
	fmt.Fprintln(os.Stderr, finalizeSetupCheckpoint)
	r.m.log = log.New(os.Stderr, "", 0)
	if sink == "blocked" {
		r.m.log = log.New(blockedFinalizeLog{check: func() {
			if !r.m.formatFinalizing.Load() || r.m.Publisher().FormatLevel() != 0 {
				t.Fatal("host intent lost or level raised before recovery")
			}
			// At level 0, refusal without a report observes the publisher's intent.
			if _, err := r.m.Publisher().RenewWorkspaceLease(r.ctx, "v", "r1", 1); err == nil {
				t.Fatal("publisher intent reopened an unreported serving deadline")
			}
			proof := r.m.formatReadProof("v", "r1", "node-b", 1)
			if _, err := r.m.Publisher().RenewWorkspaceLease(r.ctx, "v", "r1", 1, proof); err != nil {
				t.Fatalf("capable live renewal blanket-refused while logging blocked: %v", err)
			}
		}}, "", 0)
	}
	syncAttestationDir = func(string) error {
		onDisk, err := loadStoreAttestations(r.m.cfg.AuthorityStoreDir)
		if err != nil || onDisk.level() != 1 {
			t.Fatalf("fault did not follow the level-1 rename: %v", err)
		}
		fmt.Fprintln(os.Stderr, finalizeFaultCheckpoint)
		return errors.New("injected post-rename directory barrier failure")
	}
	_, _, _ = r.m.FinalizeFormat(1)
	os.Exit(42)
}
