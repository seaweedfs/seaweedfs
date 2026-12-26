//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A FORCED MOVE OF A VOLUME WITHOUT A NAME FROM A LIVE, PARTITIONED HOLDER, across binaries. The old holder runs
// LEASE_OLD_BIN and the target LEASE_NEW_BIN (absolute paths to blockvolume builds; unset: this run's own build).
// The old holder writes a block and it is CUT (the committed point). A probe writes through the old holder every
// 200 ms from before the partition until the target's outcome is known, each write judged on its own
// acknowledgement. The old holder's master link then drops every byte. From the partition on, the move is asked
// for (a dry run) once a second while the probe runs; the first admission is acted on at once, whether or not the
// old holder has exited, and the real grant is bracketed by the times just before the move command and just after
// its reply. The target is then started. Everything is judged afterwards, and the row's figures are printed first,
// red or green. The pass line:
//   - the probe succeeded after the partition, and attempted again after the grant's reply;
//   - the move was refused at least once while the old holder was alive, then admitted and issued;
//   - no old-holder write succeeded at or after the grant's lower bound;
//   - the old holder exited 75 with reason lease_expired;
//   - the target serves the cut block and new I/O.
func TestBlock12LeaseForcedMoveFromALivePartitionedHolder(t *testing.T) {
	env := startHandoffEnv(t, 2)
	// The first scheduled snapshot is due at the start; its cut would meet this row's own cut.
	env.volExtra = []string{"--chunk-snapshot-schedule", "off"}
	oldBin, newBin := env.h.volume, env.h.volume
	if b := os.Getenv("LEASE_OLD_BIN"); b != "" {
		oldBin = b
	}
	if b := os.Getenv("LEASE_NEW_BIN"); b != "" {
		newBin = b
	}
	t.Logf("old holder binary %s; target binary %s", oldBin, newBin)
	proxy, _, drop := holderMasterProxy(t, env.h.masterAddr)
	args := env.volArgs("s1")
	for i := range args {
		if args[i] == "--master" {
			args[i+1] = proxy
		}
	}
	old := env.h.start(t, "blockvolume-s1-old", oldBin, args...)
	e := env.adopt(t, old, "s1")
	cut := pattern("lease-row-cut-01")
	env.writeBlock(t, "s1", 0, cut)
	if out, errOut, code := env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "v1", "--status-addr", env.hosts["s1"].status, "--timeout", "120s"); code != 0 {
		t.Fatalf("the cut: exit %d: %s %s", code, out, errOut)
	}
	env.requireHeadHolder(t, e, "s1")

	type attempt struct {
		start, end time.Time
		ok         bool
	}
	var mu sync.Mutex
	var attempts []attempt
	probeCtx, stopProbe := context.WithCancel(context.Background())
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for i := 0; ; i++ {
			select {
			case <-probeCtx.Done():
				return
			case <-tick.C:
			}
			started := time.Now()
			ok := env.writeAcked(t, "s1", uint64(2+i%32), fmt.Sprintf("lease-row-%06d", i))
			mu.Lock()
			attempts = append(attempts, attempt{started, time.Now(), ok})
			mu.Unlock()
		}
	}()
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			stopProbe()
			<-probeDone
		}
	}
	defer stop()
	alive := func() bool {
		select {
		case <-old.done:
			return false
		default:
			return true
		}
	}

	drop()
	dropped := time.Now()
	move := []string{"ops", "workspace", "force-move", "--master", env.h.masterAddr, "--volume", "v1",
		"--target-host", env.hosts["s2"].id, "--target-data", env.hosts["s2"].data, "--target-ctrl", env.hosts["s2"].ctrl,
		"--request-id", "lease-row-move", "--confirm-forced", fmt.Sprintf("v1@%d", e)}
	refusedWhileAlive, admittedWhileAlive := false, false
	previewOther := 0 // preview replies that are neither an admission nor the lease barrier's refusal
	var admitted, grantFrom, grantTo time.Time
	var issued bool
	var e2 uint64
	var moveOut string
	actx, acancel := waits.Deadline(t, context.Background(), 150*time.Second)
	defer acancel()
	_ = waits.Poll(actx, "the forced move is admitted", time.Second, func(context.Context) (bool, error) {
		live := alive()
		out, _, code := env.h.run(t, append(append([]string{}, move...), "--dry-run")...)
		if code != 0 || !previewAdmitted(out) {
			// Only the lease barrier's own refusal counts as a refusal; an error is not one.
			if code == 0 && strings.Contains(out, "forced move not admitted:") && strings.Contains(out, "admissible at ") {
				if live {
					refusedWhileAlive = true
				}
			} else {
				previewOther++
			}
			return false, nil
		}
		admitted, admittedWhileAlive = time.Now(), live
		return true, nil
	})
	if !admitted.IsZero() {
		grantFrom = time.Now()
		out, errOut, code := env.h.run(t, move...)
		grantTo = time.Now()
		moveOut = strings.TrimSpace(out + " " + errOut)
		if code == 0 {
			if v, err := forcedEpoch(out, e, "s1", "s2"); err == nil {
				e2, issued = v, true
			}
		}
	}

	served, cutRead, newIO, liveRefused := false, false, false, false
	if issued {
		target := env.h.start(t, "blockvolume-s2-target", newBin, env.volArgs("s2")...)
		if served = env.readyWithin(t, "s2", 90*time.Second); served {
			if c, err := dialNVMeErr(env.hosts["s2"].nvme, plannedHandoffNQN); err == nil {
				b, rerr := c.tryRead(0, 4096)
				c.close()
				cutRead = rerr == nil && bytes.Equal(b, cut)
			}
			newIO = env.writeAcked(t, "s2", 40, "lease-row-target")
		} else {
			liveRefused = target.has("is never taken over")
			t.Logf("the target did not serve (its log names the Live refusal: %t); its log ends:\n%s", liveRefused, target.tail(15))
		}
	}
	outcomeAt := time.Now()
	// The probe keeps writing through the old holder: five attempts must START after the target's outcome.
	startsAfter := func(x time.Time) int {
		n := 0
		for _, a := range attempts {
			if a.start.After(x) {
				n++
			}
		}
		return n
	}
	tctx, tcancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer tcancel()
	_ = waits.Poll(tctx, "five probe attempts started after the target's outcome", 100*time.Millisecond, func(context.Context) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return startsAfter(outcomeAt) >= 5, nil
	})
	stop()

	exitErr := old.wait(60 * time.Second)
	exited75 := exitCode(exitErr) == 75 && old.has("reason=lease_expired")

	mu.Lock()
	var lastOK time.Time
	postDropOK, postGrantStarts, afterOutcomeStarts := 0, 0, startsAfter(outcomeAt)
	acksReachingBracket, acksInBracket, acksStartedAfterGrant := 0, 0, 0
	for _, a := range attempts {
		if a.ok {
			lastOK = a.end
			if a.start.After(dropped) {
				postDropOK++
			}
			if !grantFrom.IsZero() && !a.end.Before(grantFrom) {
				acksReachingBracket++ // the conservative cutoff: acknowledged at or after the grant's lower bound
				if a.start.After(grantTo) {
					acksStartedAfterGrant++ // started after the grant's reply, then acknowledged
				} else {
					acksInBracket++ // overlaps the bracket: not proven after the grant
				}
			}
		}
		if !grantTo.IsZero() && a.start.After(grantTo) {
			postGrantStarts++
		}
	}
	n := len(attempts)
	mu.Unlock()
	rel := func(x time.Time) string {
		if x.IsZero() {
			return "never"
		}
		return x.Sub(dropped).Round(time.Millisecond).String()
	}
	delta := "n/a"
	if !lastOK.IsZero() && !grantFrom.IsZero() {
		delta = grantFrom.Sub(lastOK).Round(time.Millisecond).String()
	}
	t.Logf("LEASE-ROW: %d probe attempts (%d started after the grant's reply, %d after the target's outcome); last old ACK %s after the drop; grant issued within [%s, %s] after the drop; grant lower bound minus last ACK %s; old ACKs reaching the bracket %d (inside it %d, started after its end %d); admission %s (old holder alive then: %t; barrier refusals while alive: %t; other preview replies %d); issued %t (epoch %d); target served %t, cut block %t, new I/O %t, Live refusal in its log %t; old exit %v (lease_expired: %t)",
		n, postGrantStarts, afterOutcomeStarts, rel(lastOK), rel(grantFrom), rel(grantTo), delta, acksReachingBracket, acksInBracket, acksStartedAfterGrant, rel(admitted), admittedWhileAlive, refusedWhileAlive, previewOther, issued, e2, served, cutRead, newIO, liveRefused, exitErr, old.has("reason=lease_expired"))
	switch {
	case liveRefused:
		t.Logf("LEASE-ROW-CLASS: the target refused the Live record: the move strands")
	case served && acksStartedAfterGrant > 0:
		t.Logf("LEASE-ROW-CLASS: an old write started after the grant's reply was acknowledged while the target serves")
	case served && acksReachingBracket == 0:
		t.Logf("LEASE-ROW-CLASS: green shape: no old ACK reaches the grant, the target serves")
	default:
		t.Logf("LEASE-ROW-CLASS: none of the named outcomes")
	}
	if moveOut != "" && !issued {
		t.Logf("the move's reply: %s", moveOut)
	}

	var bad []string
	if postDropOK == 0 {
		bad = append(bad, "no old-holder write succeeded after the partition")
	}
	if issued && postGrantStarts == 0 {
		bad = append(bad, "no probe attempt started after the grant's reply")
	}
	if afterOutcomeStarts < 5 {
		bad = append(bad, fmt.Sprintf("only %d probe attempts started after the target's outcome; want 5", afterOutcomeStarts))
	}
	if !refusedWhileAlive {
		bad = append(bad, "the move was never refused while the old holder was alive")
	}
	if admitted.IsZero() {
		bad = append(bad, "the move was never admitted")
	} else if !issued {
		bad = append(bad, "the move was admitted but not issued")
	}
	if acksReachingBracket != 0 {
		bad = append(bad, fmt.Sprintf("%d old-holder write(s) acknowledged at or after the grant's lower bound (%d started after its reply)", acksReachingBracket, acksStartedAfterGrant))
	}
	if !exited75 {
		bad = append(bad, "the old holder did not exit 75 with reason lease_expired")
	}
	if issued && !served {
		bad = append(bad, fmt.Sprintf("the target did not serve (Live refusal in its log: %t)", liveRefused))
	}
	if served && (!cutRead || !newIO) {
		bad = append(bad, fmt.Sprintf("the target served but cut block %t, new I/O %t", cutRead, newIO))
	}
	if len(bad) != 0 {
		t.Fatalf("the row is red: %s", strings.Join(bad, "; "))
	}
}
