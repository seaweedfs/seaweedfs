package master

import (
	"context"
	"errors"
	"log"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

type blockedFinalizeLog struct{}

func (blockedFinalizeLog) Write([]byte) (int, error) { select {} }

func TestFormatFinalizeUncertainWriteFailStops(t *testing.T) {
	for _, sink := range []string{"normal", "blocked"} {
		t.Run(sink, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFormatFinalizeUncertainWriteChild$", "-test.count=1")
			cmd.Env = append(os.Environ(), "FINALIZE_FAILURE_CHILD="+sink)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != authority.ExitDurabilityUnknown {
				t.Fatalf("uncertain finalize did not exit %d itself: %v ctx=%v\n%s", authority.ExitDurabilityUnknown, err, ctx.Err(), out)
			}
			if sink == "normal" && (!strings.Contains(string(out), "ERROR") || !strings.Contains(string(out), "supervisor restarts")) {
				t.Fatalf("missing persistence diagnostic: %s", out)
			}
		})
	}
}

func TestFormatFinalizeUncertainWriteChild(t *testing.T) {
	sink := os.Getenv("FINALIZE_FAILURE_CHILD")
	if sink == "" {
		t.Skip("bounded fault child")
	}
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	for _, server := range []string{"node-a", "node-b"} {
		if err := r.fgHeartbeat(server, 1); err != nil {
			t.Fatal(err)
		}
	}
	r.m.log = log.New(os.Stderr, "", 0)
	if sink == "blocked" {
		r.m.log = log.New(blockedFinalizeLog{}, "", 0)
	}
	syncAttestationDir = func(string) error { return errors.New("injected post-rename directory barrier failure") }
	_, _, _ = r.m.FinalizeFormat(1)
	os.Exit(42) // returning reopens grants after a possibly durable level raise
}
