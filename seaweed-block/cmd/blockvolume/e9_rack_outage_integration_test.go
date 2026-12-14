//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// A rack outage under a released SeaweedFS (no degraded volume growth): the
// chunk store asks for replication 020 (one copy in each of three racks) on
// three volume servers in rackA, rackB and rackC, and rackC's server is
// stopped. No 020 volume stays writable and none can be grown, so every
// chunk upload is refused while the guest keeps writing to its local WAL.
//
// Every outcome is the product's typed answer: guest I/O over NVMe/TCP, the
// holder's /chunk/cut, /chunk/snapshot (an operation read by its handle) and
// /chunk/detach HTTP status and answer code, the restore's answer as
// "ops chunk restore" prints it, HEAD as "ops chunk show" reads it, the
// snapshot list as "ops chunk snapshots" prints it, and orphans as
// "ops chunk verify --orphans" reports them. The master writes a restore
// target's objects, so it asks for 020 too.
//
// Order: a baseline cut and a snapshot with every rack up; guest load; the
// outage; guest load; then, during the outage, a cut, a snapshot, a restore
// of the pre-outage snapshot into a new volume, and a plain detach last.
// Then recovery: rackC's server restarts, and each interrupted request is
// repeated as it was asked: the snapshot resumed by its request id (before
// the plain detach, since a detached volume admits no snapshot), the plain
// detach, the restore.
//
// The outage is witnessed before anything is measured under it, on the
// assign alone (the filer's AssignVolume relaying the master's answer, no
// upload). With every rack up a 020 assign and a control assign (000: one
// copy, asked of rackA, a rack that stays up) are each granted, the
// control on rackA's server. After the stop the property is that no 020
// assign is served, not that it is refused: a released master answers a
// typed refusal, or holds the request while it retries the placement's
// growth until the caller's deadline. Within 90 s, up to three rounds of a
// 020 probe then a control probe, each scored against the deadline its
// call had (its own bound, clamped to the window): (1) no 020 probe is
// granted and each ends in a typed refusal or its own deadline (any other
// call with no answer, a deadline before its own included, fails); (2)
// every deadline is followed, before the next 020 probe, by a control
// granted in time whose location is a live rack's server, so no deadline
// can be a dead master or a broken probe passing as the outage. (3) After
// rackC restarts the same 020 probe is granted, and a 020 placement is
// written, within one 3 min deadline: the probe itself works. Each probe's
// outcome, timing, own deadline and, for a grant, rack is logged.
//
// Asserted (the model's answers): during the outage the cut, the snapshot,
// the restore and the plain detach each answer within the bound and none
// succeeds; the snapshot stops at its resumable "stalled" state and the
// CLI resuming it answers no_progress, retryable; the restore answers
// outcome_unknown, retryable, with its target listed as a dependent of the
// source snapshot; the plain detach answers 503 cut_stalled, retryable,
// "I/O stays stopped", and then settles as a stop-abort: with the filer
// answering, a guest write completes within 30 s and HEAD is live with the
// same holder, claim and epoch, its generation past the baseline's and its
// committed image unchanged; HEAD's committed image (current root and
// position) and the pre-outage snapshot's root are unchanged. After
// recovery the same requests complete: the snapshot succeeds and is
// listed; the plain detach answers 200 and HEAD is detached with the same
// holder, claim and epoch at a position no older than the newest LSN the
// holder reported written after the last outage-time guest write; the
// restore succeeds. Recorded, one grep-able "E9-OUTAGE step N"
// line per step: guest write and flush latency before and during the
// outage, each answer and the time to it, HEAD, the snapshot list and the
// orphan count.
//
// The cut and the detach run with a 90 s no-progress window (timeoutMs on
// the request, as "ops chunk cut --timeout 90s" sends it), not the 5 min
// default. A snapshot's timeoutMs bounds only its admission; the snapshot
// operation itself runs under the product's default cut window (5 min).
// Per-attempt upload timing (the 30 s CutRequestTimeout of each chunk
// upload) has no typed surface; only the final answer is observed.
//
// About 15-25 minutes, at most about 65: go test -timeout 75m.
const (
	e9Window      = 90 * time.Second
	e9IOBound     = 20 * time.Second // one guest command's answer bound
	e9AnswerBound = 8 * time.Minute  // a cut or detach must answer within this
	e9RepeatBound = 5 * time.Minute  // a client repeats a retryable answer for this long after the outage
)

func TestE9RackOutageOnAReleasedStore(t *testing.T) {
	racks := []string{"rackA", "rackB", "rackC"}
	var vols []weedtest.Volume
	for _, r := range racks {
		vols = append(vols, weedtest.Volume{DataCenter: "dc1", Rack: r, Max: 16})
	}
	cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, Volumes: vols})
	// The harness's readiness probe asks for the default placement; wait
	// until a 020 placement is writable too (every server registered).
	// One absolute deadline the caller hands (weedtest.BoundedPoll): each
	// put ends by it, and a put that succeeds after it does not count.
	await020 := func(by time.Time) (time.Duration, error) {
		start := time.Now()
		probe, err := chunkstore.DialSWFS(chunkstore.SWFSConfig{FilerGRPC: cluster.filerGRPC, Collection: "swblock", Replication: "020", AssignPath: "/swblock/vols/probe"})
		if err != nil {
			return 0, err
		}
		defer probe.Close()
		last := errors.New("no put finished")
		p := weedtest.BoundedPoll(by, time.Now, time.Sleep, func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			_, err := probe.Put(ctx, []byte("probe-020"))
			cancel()
			return time.Time{}, func() (bool, time.Duration) {
				last = err
				return err == nil, 500 * time.Millisecond
			}
		})
		if p.OK {
			return time.Since(start), nil
		}
		return time.Since(start), fmt.Errorf("%s: %w", p.Why, last)
	}
	if _, err := await020(time.Now().Add(60 * time.Second)); err != nil {
		t.Fatalf("no 020 placement writable within 60s of the cluster start: %v", err)
	}
	// No mutual TLS: the test speaks to the holder's chunk control over HTTP.
	env := startHandoffEnvOnCluster(t, 1, []string{"v2"}, nil, false, cluster, "--chunk-replication", "020")
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off", "--chunk-replication", "020"}
	holder := env.start(t, "blockvolume-e9", "s1")
	env.adopt(t, holder, "s1")
	status := env.hosts["s1"].status

	head := func() layoutHeadRecord {
		out, _ := env.h.command(t, env.chunkShow()...)
		hd, err := parseLayoutHead(out)
		if err != nil {
			t.Fatal(err)
		}
		return hd
	}
	image := func(h layoutHeadRecord) string { return fmt.Sprintf("%s@%d", h.Current, h.Position) }

	snapList := func() string {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		list, err := env.listSnapshots(ctx, "v1", "")
		if err != nil {
			return "unreadable: " + firstLine(err.Error())
		}
		var parts []string
		for _, s := range list {
			parts = append(parts, fmt.Sprintf("%s root=%s dependents=%v", s.Name, s.Root, s.Dependents))
		}
		return fmt.Sprintf("%d [%s]", len(list), strings.Join(parts, "; "))
	}
	const baseSnap = "e9-base"

	// 1. A volume with a committed image: baseline written, one cut, one
	// snapshot (the restore source).
	e9WriteBaseline(t, env, 'A', time.Now().Add(e9BaselineBound))
	snaps0 := snapList()
	baseCut := e9Handle(t, status, "/chunk/cut", map[string]any{"volumeID": "v1", "timeoutMs": e9Window.Milliseconds()})
	if baseCut.status != http.StatusOK {
		t.Fatalf("baseline cut with every rack up: HTTP %d %s: %s", baseCut.status, baseCut.code, baseCut.message)
	}
	baseSnapshot := e9Snapshot(t, status, baseSnap)
	if baseSnapshot.state != "succeeded" {
		t.Fatalf("baseline snapshot with every rack up: HTTP %d state %q %s: %s", baseSnapshot.status, baseSnapshot.state, baseSnapshot.code, baseSnapshot.message)
	}
	h1 := head()
	if h1.State != "" || len(h1.Current) == 0 || string(h1.Current) == "null" {
		t.Fatalf("baseline HEAD %+v: want a live HEAD with a committed image", h1)
	}
	baseRoot := e9SnapshotRoot(t, env, baseSnap)
	orphans1 := e9Orphans(env)
	t.Logf("E9-OUTAGE step 1 baseline cut HTTP %d in %s; snapshot %s HTTP %d in %s root=%s; HEAD gen=%d epoch=%d position=%d state=%q image=%s; orphans=%s; snapshots before=%s after=%s",
		baseCut.status, baseCut.at.Round(time.Millisecond), baseSnap, baseSnapshot.status, baseSnapshot.at.Round(time.Millisecond), baseRoot,
		h1.Gen, h1.Epoch, h1.Position, h1.State, image(h1), orphans1, snaps0, snapList())

	// 2. Guest write latency with every rack up.
	before := e9GuestLoad(t, env, 20*time.Second, 'B')
	t.Logf("E9-OUTAGE step 2 racks up %s", before)

	// 3. rackC's server stops; the outage is witnessed on the assign alone;
	// guest write latency during the outage.
	assignConn, err := grpc.NewClient(cluster.filerGRPC, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = assignConn.Close() })
	assignClient := filerpb.NewSeaweedFilerClient(assignConn)
	// Where a granted fid was placed: the rack of the volume server its
	// location names, from the servers' own start arguments.
	var volArgs [][]string
	for i := range racks {
		volArgs = append(volArgs, cluster.procs[w4VolumeProc(i)].args)
	}
	volRacks := e9VolumeRacks(volArgs...)
	if len(volRacks) != len(racks) {
		t.Fatalf("step 3 setup: volume servers by URL %v; want one in each of %v", volRacks, racks)
	}
	// Each probe's call ends by the deadline it is handed (its context's
	// deadline): the recorder hands it the earlier of the probe's own bound
	// and the time the step's deadline leaves, and scores it against that.
	assignAs := func(replication, dataCenter, rack string, own time.Duration) e9Prober {
		return e9Prober{own: own, call: func(deadline time.Time) e9ProbeAnswer {
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			defer cancel()
			ar, err := assignClient.AssignVolume(ctx, &filerpb.AssignVolumeRequest{
				Count: 1, Collection: "swblock", Replication: replication, Path: "/swblock/vols/probe", ExpectedDataSize: 8,
				DataCenter: dataCenter, Rack: rack,
			})
			return e9AnswerAt(ar, err, volRacks)
		}}
	}
	assign := assignAs("020", "", "", 30*time.Second)
	// The control asks for one copy (000) placed in a live rack (the
	// request's data center and rack), in the collection the cluster's
	// readiness probe already grew volumes for: a fid is reserved, nothing
	// is written, and no volume the later steps read is added. It counts
	// only when its location is a live rack's server: a grant placed on
	// the stopped rack shows no live rack answering.
	live := racks[:len(racks)-1]
	control := assignAs("000", vols[0].DataCenter, live[0], 10*time.Second)
	// With every rack up both probes are granted, the control on the rack
	// it asked for: a refusal after the stop is the outage's, not the
	// probe's, and the control works.
	if a := assign.call(time.Now().Add(assign.own)); a.r != e9AssignGranted {
		t.Fatalf("step 3: the assign probe with every rack up answered %v (%s); want a granted 020 assign", a.r, a.text)
	}
	if a := control.call(time.Now().Add(control.own)); a.r != e9AssignGranted || a.rack != live[0] {
		t.Fatalf("step 3: the control assign probe with every rack up answered %v on %q (%s); want a granted 000 assign on %s", a.r, a.rack, a.text, live[0])
	}
	// The witness starts only on a settled master (a leader, and a data
	// node listed in each rack still up): a deadline before then is setup.
	if why := weedtest.AwaitMasterSettled(cluster.master, racks, 60*time.Second); why != "" {
		t.Fatalf("step 3 setup: the weed master did not settle before the stop within 60s: %s", why)
	}
	cluster.stopProc(t, w4VolumeProc(len(racks)-1))
	downAt := time.Now()
	if why := weedtest.AwaitMasterSettled(cluster.master, live, 60*time.Second); why != "" {
		t.Fatalf("step 3 setup: the weed master did not settle after the stop within 60s: %s", why)
	}
	witnessAt := time.Now()
	outage := e9AwaitOutageAssigns(90*time.Second, 3, time.Now, time.Sleep, assign, control)
	shown, why := e9JudgeOutageAssigns(outage, live)
	t.Logf("E9-OUTAGE step 3 assign witness after the stop: pass=%v after %s (outage age %s): %s; probes %v; last answers %s",
		shown, time.Since(witnessAt).Round(time.Millisecond), time.Since(downAt).Round(time.Millisecond), why, outage, e9ProbeTexts(outage))
	if !shown {
		t.Fatalf("step 3: the outage is not shown on the assign within 90s: %s (probes %v; answers %s); a granted 020 assign means a store with degraded growth, so check the binary's ancestry", why, outage, e9ProbeTexts(outage))
	}
	during := e9GuestLoad(t, env, 60*time.Second, 'C')
	lsn3 := e9WrittenLSN(t, status)
	t.Logf("E9-OUTAGE step 3 rackC down %s; holder written LSN %s", during, lsn3)

	// 4. A cut during the outage.
	snaps4 := snapList()
	cut := e9Handle(t, status, "/chunk/cut", map[string]any{"volumeID": "v1", "timeoutMs": e9Window.Milliseconds()})
	t.Logf("E9-OUTAGE step 4 cut window=%s: HTTP %d code=%q retryable=%v after %s (outage age %s): %s; snapshots before=%s after=%s",
		e9Window, cut.status, cut.code, cut.retryable, cut.at.Round(time.Millisecond), time.Since(downAt).Round(time.Second), firstLine(cut.message), snaps4, snapList())
	switch {
	case cut.status == http.StatusOK:
		t.Errorf("step 4: a cut succeeded while no 020 placement can be written (HEAD gen %v)", cut.headGen)
	case cut.status == 0:
		t.Errorf("step 4: the cut gave no typed answer within %s", e9AnswerBound)
	case !e9IsStalledRefusal(cut.status, cut.code, cut.retryable):
		t.Errorf("step 4: the cut answered HTTP %d %q retryable %v %q; want 503 cut_stalled, retryable", cut.status, cut.code, cut.retryable, cut.message)
	}

	// 5. A snapshot during the outage: its operation stops at the
	// resumable "stalled" state; the CLI asked again with the same request
	// id answers no_progress, retryable.
	const outageSnap = "e9-outage"
	snaps5 := snapList()
	snap := e9Snapshot(t, status, outageSnap)
	snapCLIArgs := []string{"ops", "chunk", "snapshot", "--volume", "v1", "--status-addr", status, "--name", outageSnap, "--request-id", e9SnapshotRequestID(outageSnap)}
	snapCLI := e9CLI(t, env, snapCLIArgs...)
	t.Logf("E9-OUTAGE step 5 snapshot: HTTP %d code=%q state=%q after %s (outage age %s): %s; CLI same request id: exit %d code=%q retryable=%v after %s: %s; snapshots before=%s after=%s",
		snap.status, snap.code, snap.state, snap.at.Round(time.Millisecond), time.Since(downAt).Round(time.Second), firstLine(snap.message),
		snapCLI.exit, snapCLI.code, snapCLI.retryable, snapCLI.at.Round(time.Millisecond), firstLine(snapCLI.message), snaps5, snapList())
	if snap.state != "stalled" {
		t.Errorf("step 5: the snapshot answered HTTP %d state %q code %q within %s, not the resumable \"stalled\"", snap.status, snap.state, snap.code, e9AnswerBound)
	}
	if snapCLI.exit == 0 || snapCLI.code != "no_progress" || !snapCLI.retryable {
		t.Errorf("step 5: the CLI resuming the snapshot answered exit %d code %q retryable %v; want no_progress, retryable", snapCLI.exit, snapCLI.code, snapCLI.retryable)
	}

	// 6. A restore of the pre-outage snapshot into a new volume during the
	// outage (the product restores into a new volume, never in place).
	snaps6 := snapList()
	restoreArgs := []string{"ops", "chunk", "restore", "--master", env.h.masterAddr, "--source", "v1", "--snapshot", baseSnap, "--target", "v2",
		"--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath}
	restore := e9CLI(t, env, restoreArgs...)
	deps6 := e9SnapshotDependents(t, env, baseSnap)
	t.Logf("E9-OUTAGE step 6 restore %s -> v2: exit %d code=%q retryable=%v after %s (outage age %s): %s; %s dependents=%v; snapshots before=%s after=%s",
		baseSnap, restore.exit, restore.code, restore.retryable, restore.at.Round(time.Millisecond), time.Since(downAt).Round(time.Second), firstLine(restore.message), baseSnap, deps6, snaps6, snapList())
	switch {
	case restore.exit == 0:
		t.Errorf("step 6: a restore succeeded while no 020 placement can be written: %s", restore.message)
	case restore.exit < 0:
		t.Errorf("step 6: the restore gave no answer within %s: %s", e9AnswerBound, restore.message)
	case !e9IsRestoreUnknown(restore.exit, restore.code, restore.retryable):
		t.Errorf("step 6: the restore answered exit %d code %q retryable %v; want exit %d outcome_unknown, retryable", restore.exit, restore.code, restore.retryable, e9RestoreUnknownExit)
	}
	if !e9HasDependent(deps6, "v2") {
		t.Errorf("step 6: snapshot %s lists dependents %v; want the pending target v2", baseSnap, deps6)
	}

	// 7. A plain detach during the outage, last.
	hPre := head()
	snaps7 := snapList()
	detach := e9Handle(t, status, "/chunk/detach", map[string]any{"volumeID": "v1", "plain": true, "timeoutMs": e9Window.Milliseconds()})
	settleStart := time.Now() // the detach's answer: the 30 s settlement window starts here
	switch {
	case detach.status == http.StatusOK:
		t.Errorf("step 7: a plain detach succeeded while no 020 placement can be written (HEAD gen %v)", detach.headGen)
	case detach.status == 0:
		t.Errorf("step 7: the plain detach gave no typed answer within %s", e9AnswerBound)
	case !e9IsStalledRefusal(detach.status, detach.code, detach.retryable) || !strings.Contains(detach.message, "I/O stays stopped"):
		t.Errorf("step 7: the plain detach answered HTTP %d %q retryable %v %q; want 503 cut_stalled, retryable, \"I/O stays stopped\"", detach.status, detach.code, detach.retryable, detach.message)
	}
	// The detach settles as a stop-abort: I/O stays stopped only while the
	// stop is unsettled; with the filer answering, the holder writes a
	// stop-abort HEAD (nothing published) and serving resumes. A guest write
	// is tried every 2 s until one completes or 30 s pass.
	// One absolute deadline, 30 s on (weedtest.BoundedPoll): each probe ends
	// by the earlier of its own 10 s and that deadline, and a completion
	// observed after it is late, not a completion. The snapshot listing
	// for the step's log runs after the poll, outside the window.
	var probes []string
	settle := weedtest.BoundedPoll(settleStart.Add(30*time.Second), time.Now, time.Sleep, func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
		by := time.Now().Add(10 * time.Second)
		if deadline.Before(by) {
			by = deadline
		}
		r := e9WriteProbe(env, by)
		probes = append(probes, r)
		return time.Time{}, func() (bool, time.Duration) { return r == "completed", 2 * time.Second }
	})
	completed := settle.OK
	if !completed {
		probes = append(probes, settle.Why)
	}
	t.Logf("E9-OUTAGE step 7 plain detach window=%s: HTTP %d code=%q retryable=%v after %s: %s; snapshots before=%s after=%s",
		e9Window, detach.status, detach.code, detach.retryable, detach.at.Round(time.Millisecond), firstLine(detach.message), snaps7, snapList())
	lsn7 := e9WrittenLSN(t, status)
	h7 := head()
	t.Logf("E9-OUTAGE step 7 guest write after the detach: completed=%v after %s, %d tries %v; holder written LSN %s; HEAD gen=%d epoch=%d holder=%q claim=%q position=%d state=%q image=%s (before the detach gen=%d epoch=%d holder=%q claim=%q)",
		completed, time.Since(settleStart).Round(time.Millisecond), len(probes), probes, lsn7, h7.Gen, h7.Epoch, h7.Holder, h7.ClaimID, h7.Position, h7.State, image(h7),
		hPre.Gen, hPre.Epoch, hPre.Holder, hPre.ClaimID)
	if !completed {
		t.Errorf("step 7: no guest write completed within 30s of the detach's answer: %v", probes)
	}
	if h7.State != "" || h7.Holder != hPre.Holder || h7.ClaimID != hPre.ClaimID || h7.Epoch != hPre.Epoch || h7.Gen <= hPre.Gen || image(h7) != image(h1) {
		t.Errorf("step 7: HEAD after the detach is state %q holder %q claim %q epoch %d gen %d image %s; want the stop-abort settlement: live, holder %q claim %q epoch %d, gen past %d, image %s",
			h7.State, h7.Holder, h7.ClaimID, h7.Epoch, h7.Gen, image(h7), hPre.Holder, hPre.ClaimID, hPre.Epoch, hPre.Gen, image(h1))
	}

	// 8. HEAD's committed image is the baseline's and the pre-outage
	// snapshot names the same root; orphans recorded.
	h8 := head()
	root8 := e9SnapshotRoot(t, env, baseSnap)
	orphans8 := e9Orphans(env)
	t.Logf("E9-OUTAGE step 8 HEAD gen=%d epoch=%d position=%d state=%q image=%s (baseline gen=%d image=%s); snapshot %s root=%s (baseline %s); orphans=%s (baseline %s); snapshots=%s",
		h8.Gen, h8.Epoch, h8.Position, h8.State, image(h8), h1.Gen, image(h1), baseSnap, root8, baseRoot, orphans8, orphans1, snapList())
	if image(h8) != image(h1) {
		t.Errorf("step 8: HEAD's committed image moved during the outage: %s -> %s", image(h1), image(h8))
	}
	if root8 != baseRoot {
		t.Errorf("step 8: snapshot %s's root moved during the outage: %s -> %s", baseSnap, baseRoot, root8)
	}

	// 9. Recovery: rackC's server restarts (same data directory, port and
	// rack) and a 020 placement is writable again.
	// The witness's probe works: the same 020 assign is granted, and then
	// a 020 placement is written, both within 3 min of the restart: one
	// absolute deadline for the two (a grant or a put observed after it is
	// late, not a recovery), so the step's bound is 3 min, not 3 + 3.
	cluster.restartProc(t, w4VolumeProc(len(racks)-1))
	upAt := time.Now()
	recoverBy := upAt.Add(3 * time.Minute)
	recovered := e9AwaitAssignGranted(recoverBy, time.Now, time.Sleep, assign)
	granted, grantedWhy := e9JudgeRecoveryAssign(recovered)
	t.Logf("E9-OUTAGE step 9 rackC restarted after an outage of %s; 020 assign after the restart: pass=%v after %s: %s; probes %v; last answers %s",
		upAt.Sub(downAt).Round(time.Second), granted, time.Since(upAt).Round(time.Millisecond), grantedWhy, recovered, e9ProbeTexts(recovered))
	if !granted {
		t.Fatalf("step 9: no 020 assign granted within 3m of rackC's restart: %s (probes %v; answers %s): the witness's probe does not work, so step 3's answers are not the outage's", grantedWhy, recovered, e9ProbeTexts(recovered))
	}
	_, err = await020(recoverBy)
	t.Logf("E9-OUTAGE step 9 020 writable after %s of the restart (err %v)", time.Since(upAt).Round(time.Millisecond), err)
	if err != nil {
		t.Fatalf("step 9: no 020 placement writable within 3m of rackC's restart: %v", err)
	}

	// 10. The stalled snapshot resumed with its request id succeeds (before
	// the detach: a detached volume admits no snapshot, a resumed one
	// included).
	// A client repeats a retryable answer: every 5 s within 5 min. One
	// deadline bounds every try's dispatch, the wait between tries and each
	// request; a success answered after it is not a recovery.
	snaps10 := snapList()
	start10 := time.Now()
	rep10 := e9RepeatWithin(start10.Add(e9RepeatBound), 5*time.Second, time.Now, time.Sleep, func(deadline time.Time) e9Try {
		resumed := e9CLIBy(t, env, deadline, snapCLIArgs...)
		return e9Try{ok: resumed.exit == 0, retryable: resumed.retryable, answered: resumed.exit >= 0,
			summary: fmt.Sprintf("exit %d code=%q after %s: %s", resumed.exit, resumed.code, resumed.at.Round(time.Millisecond), firstLine(resumed.message))}
	})
	listed := e9SnapshotListed(t, env, outageSnap)
	t.Logf("E9-OUTAGE step 10 snapshot resumed with its request id: %d tries over %s, first %s; last %s; recovered=%v %s; late or unanswered %q; %s listed=%v; snapshots before=%s after=%s",
		rep10.tries, time.Since(start10).Round(time.Millisecond), rep10.first.summary, rep10.last.summary, rep10.ok, rep10.why, rep10.observations, outageSnap, listed, snaps10, snapList())
	if !rep10.ok || !listed {
		t.Errorf("step 10: the resumed snapshot did not succeed within %s (%d tries, last %s: %s; late or unanswered %q), listed %v; want success within the bound and %s listed",
			e9RepeatBound, rep10.tries, rep10.last.summary, rep10.why, rep10.observations, listed, outageSnap)
	}

	// 11. The same plain detach, repeated, completes: HEAD is detached with
	// the holder, claim and epoch it had, at a position no older than the
	// newest LSN written after the last outage-time guest write.
	snaps11 := snapList()
	start11 := time.Now()
	rep11 := e9RepeatWithin(start11.Add(e9RepeatBound), 5*time.Second, time.Now, time.Sleep, func(deadline time.Time) e9Try {
		detached := e9HandleBy(t, status, "/chunk/detach", map[string]any{"volumeID": "v1", "plain": true, "timeoutMs": e9Window.Milliseconds()}, deadline)
		return e9Try{ok: detached.status == http.StatusOK, retryable: detached.retryable, answered: detached.status != 0,
			summary: fmt.Sprintf("HTTP %d code=%q retryable=%v after %s: %s", detached.status, detached.code, detached.retryable, detached.at.Round(time.Millisecond), firstLine(detached.message))}
	})
	h11 := head()
	t.Logf("E9-OUTAGE step 11 plain detach repeated: %d tries over %s, first %s; last %s; recovered=%v %s; late or unanswered %q; HEAD gen=%d epoch=%d holder=%q claim=%q position=%d state=%q image=%s (written LSN after step 3 %s, after step 7 %s); snapshots before=%s after=%s",
		rep11.tries, time.Since(start11).Round(time.Millisecond), rep11.first.summary, rep11.last.summary, rep11.ok, rep11.why, rep11.observations,
		h11.Gen, h11.Epoch, h11.Holder, h11.ClaimID, h11.Position, h11.State, image(h11), lsn3, lsn7, snaps11, snapList())
	if !rep11.ok {
		t.Errorf("step 11: the repeated plain detach did not answer 200 within %s (%d tries, last %s: %s; late or unanswered %q)", e9RepeatBound, rep11.tries, rep11.last.summary, rep11.why, rep11.observations)
	}
	if h11.State != "detached" || h11.Holder != hPre.Holder || h11.ClaimID != hPre.ClaimID || h11.Epoch != hPre.Epoch {
		t.Errorf("step 11: HEAD after the detach is state %q holder %q claim %q epoch %d; want detached, holder %q claim %q epoch %d",
			h11.State, h11.Holder, h11.ClaimID, h11.Epoch, hPre.Holder, hPre.ClaimID, hPre.Epoch)
	}
	if !lsn7.known || h11.Position < lsn7.head {
		t.Errorf("step 11: HEAD position %d; want at least the holder's written LSN after the last outage-time guest write (%s)", h11.Position, lsn7)
	}

	// 12. The same restore, repeated, completes: v2 is store-ready. Like
	// steps 10 and 11 it repeats a retryable answer, every 5 s within
	// e9RepeatBound, with the same arguments (the same restore identity).
	snaps12 := snapList()
	start12 := time.Now()
	rep12 := e9RepeatWithin(start12.Add(e9RepeatBound), 5*time.Second, time.Now, time.Sleep, func(deadline time.Time) e9Try {
		restored := e9CLIBy(t, env, deadline, restoreArgs...)
		return e9Try{ok: restored.exit == 0, retryable: restored.retryable, answered: restored.exit != -1,
			summary: fmt.Sprintf("exit %d code=%q retryable=%v after %s: %s", restored.exit, restored.code, restored.retryable, restored.at.Round(time.Millisecond), firstLine(restored.message))}
	})
	t.Logf("E9-OUTAGE step 12 restore repeated %s -> v2: %d tries over %s, first %s; last %s; recovered=%v %s; late or unanswered %q; %s dependents=%v; snapshots before=%s after=%s",
		baseSnap, rep12.tries, time.Since(start12).Round(time.Millisecond), rep12.first.summary, rep12.last.summary, rep12.ok, rep12.why, rep12.observations,
		baseSnap, e9SnapshotDependents(t, env, baseSnap), snaps12, snapList())
	if !rep12.ok {
		t.Errorf("step 12: the repeated restore did not succeed within %s (%d tries, last %s: %s; late or unanswered %q)", e9RepeatBound, rep12.tries, rep12.last.summary, rep12.why, rep12.observations)
	}
}

// e9LSN is the holder's newest written LSN for v1 as /status/durable
// reports it (HeadLSN, valid when FrontierKnown).
type e9LSN struct {
	head        uint64
	known       bool
	operational bool
}

func (l e9LSN) String() string {
	return fmt.Sprintf("HeadLSN=%d frontierKnown=%v operational=%v", l.head, l.known, l.operational)
}

// e9WrittenLSN reads v1's HeadLSN (the newest LSN written) from the
// holder's /status/durable.
func e9WrittenLSN(t *testing.T, addr string) e9LSN {
	t.Helper()
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Get("http://" + addr + "/status/durable?volume=v1")
	if err != nil {
		t.Fatalf("durable status: %v", err)
	}
	defer resp.Body.Close()
	var st struct {
		Volumes []struct {
			VolumeID      string
			FrontierKnown bool
			HeadLSN       uint64
			Operational   bool
		}
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || resp.StatusCode != http.StatusOK || json.Unmarshal(b, &st) != nil {
		t.Fatalf("durable status: HTTP %d %v: %.200q", resp.StatusCode, err, b)
	}
	for _, v := range st.Volumes {
		if v.VolumeID == "v1" {
			return e9LSN{head: v.HeadLSN, known: v.FrontierKnown, operational: v.Operational}
		}
	}
	t.Fatalf("durable status lists no v1: %.200q", b)
	return e9LSN{}
}

// e9SnapshotListed reports whether "ops chunk snapshots" lists v1's
// snapshot name.
func e9SnapshotListed(t *testing.T, env *handoffEnv, name string) bool {
	t.Helper()
	for _, s := range env.snapshots(t, "v1", name) {
		if s.Name == name {
			return true
		}
	}
	return false
}

// e9SnapshotDependents is the dependents "ops chunk snapshots" lists for
// v1's snapshot name.
func e9SnapshotDependents(t *testing.T, env *handoffEnv, name string) []string {
	t.Helper()
	for _, s := range env.snapshots(t, "v1", name) {
		if s.Name == name {
			return s.Dependents
		}
	}
	t.Fatalf("snapshot %s is not listed for v1", name)
	return nil
}

// e9HasDependent reports whether deps names volume vol (its directory is
// the name, a dash and the layout id's prefix).
func e9HasDependent(deps []string, vol string) bool {
	for _, d := range deps {
		if strings.HasPrefix(d, vol+"-") {
			return true
		}
	}
	return false
}

// e9WriteProbe connects to the volume's NVMe/TCP target and writes one
// block within bound. It answers "completed", or how the write did not
// complete: the connect's error, the write's typed error, or no answer
// within bound.
func e9WriteProbe(env *handoffEnv, deadline time.Time) string {
	return e9WriteProbeAt(env.hosts["s1"].nvme, deadline)
}

// e9Now is the clock the E9 helpers judge a late answer by: an answer
// observed after its deadline is no answer. A var only so a control can
// make an answer late.
var e9Now = time.Now

// e9ProbeResult is the write probe's answer r as observed at e9Now: past
// deadline it is late, never a completion.
func e9ProbeResult(deadline time.Time, r string) string {
	if at := e9Now(); at.After(deadline) {
		return fmt.Sprintf("answered %s after the deadline: %s", at.Sub(deadline), r)
	}
	return r
}

// e9WriteProbeAt is e9WriteProbe against the NVMe/TCP listener at addr. It
// ends by deadline: the dial, the handshake and the write are bounded by
// it; at the deadline the probe closes what it opened and returns without
// waiting for its worker (a connection the worker opens later is closed as
// it opens); an answer observed after it is late.
func e9WriteProbeAt(addr string, deadline time.Time) string {
	done := make(chan string, 1)
	// Closed once the probe answers or gives up; a dial that completes
	// later is closed as it registers.
	var conns e9ConnSet
	go func() {
		c, err := e9DialNVMe(addr, plannedHandoffNQN, conns.add, deadline)
		if err != nil {
			done <- "connect: " + err.Error()
			return
		}
		if err := c.tryWrite(0, cutCrashBlock('D', 0)); err != nil {
			done <- "write: " + err.Error()
			return
		}
		done <- "completed"
	}()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	select {
	case r := <-done:
		conns.closeAll()
		return e9ProbeResult(deadline, r)
	case <-ctx.Done():
		conns.closeAll()
		return "no answer by the deadline"
	}
}

// e9DialNVMe is dialNVMe answering its error instead of failing the test:
// the admin and the I/O queue connected to subNQN. opened (the caller's
// connection set) sees each connection as it opens. Each dial and
// handshake ends by deadline. When a queue fails, every connection the
// dial opened is closed before the error returns (e9OpenQueues).
func e9DialNVMe(addr, subNQN string, opened func(net.Conn), deadline time.Time) (*nvmeInitiator, error) {
	c := &nvmeInitiator{}
	cd := nvme.ConnectData{HostID: [16]byte{0x5e, 0xa1}, SubNQN: subNQN, HostNQN: "nqn.2026-11.io.seaweedfs:handoff-test"}
	var cntlID uint16
	err := e9OpenQueues(2, opened, func(qid uint32, own func(net.Conn)) error {
		dctx, cancel := context.WithDeadline(context.Background(), deadline)
		conn, err := (&net.Dialer{}).DialContext(dctx, "tcp", addr)
		cancel()
		if err != nil {
			return err
		}
		own(conn)
		// Bounded by the probe's deadline even when the probe's close came
		// before this connection opened; the write's command keeps it too.
		_ = conn.SetDeadline(deadline)
		c.ioDeadline = deadline
		r, w := nvme.NewReader(conn), nvme.NewWriter(conn)
		if err := w.SendHeaderOnly(0x0, &nvme.ICRequest{PDUMaxR2T: 1}, 120); err != nil {
			return fmt.Errorf("ICReq: %w", err)
		}
		if ch, err := r.Dequeue(); err != nil || ch.Type != 0x1 {
			return fmt.Errorf("ICResp: type %v: %w", ch, err)
		}
		if err := r.Receive(&nvme.ICResponse{}); err != nil {
			return fmt.Errorf("ICResp body: %w", err)
		}
		cd.CNTLID = 0xFFFF
		if qid == 1 {
			cd.CNTLID = cntlID
		}
		buf := make([]byte, 1024)
		cd.Marshal(buf)
		c.cid++
		cmd := nvme.CapsuleCommand{OpCode: 0x7F, FCType: 0x01, CID: c.cid, D10: qid << 16}
		if err := w.SendWithData(0x4, 0, &cmd, 64, buf); err != nil {
			return fmt.Errorf("Connect qid %d: %w", qid, err)
		}
		ch, err := r.Dequeue()
		if err != nil || ch.Type != 0x5 {
			return fmt.Errorf("Connect qid %d response: type %v: %w", qid, ch, err)
		}
		var resp nvme.CapsuleResponse
		if err := r.Receive(&resp); err != nil {
			return fmt.Errorf("Connect qid %d response body: %w", qid, err)
		}
		if resp.Status != 0 {
			return fmt.Errorf("Connect qid %d status 0x%04x", qid, resp.Status)
		}
		if qid == 0 {
			c.admin, cntlID = conn, uint16(resp.DW0&0xFFFF)
		} else {
			c.io, c.r, c.w = conn, r, w
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c, nil
}

// e9SnapshotRoot is the root "ops chunk snapshots" lists for v1's snapshot
// name; the test fails when the list is unreadable or lacks it.
func e9SnapshotRoot(t *testing.T, env *handoffEnv, name string) string {
	t.Helper()
	for _, s := range env.snapshots(t, "v1", name) {
		if s.Name == name {
			return s.Root
		}
	}
	t.Fatalf("snapshot %s is not listed for v1", name)
	return ""
}

// e9SnapAnswer is a snapshot operation's answer: its state ("succeeded",
// "refused", the resumable "stalled", or how the admission or the handle
// read was refused) and status: 200 when it succeeded, else the refusal's
// HTTP status (the admission's, or the one the operation records), 0 when
// it stalled or none came within e9AnswerBound.
type e9SnapAnswer struct {
	status  int
	code    string
	state   string
	message string
	at      time.Duration
}

func e9SnapshotRequestID(name string) string { return "e9-" + name }

// e9Snapshot asks the holder for a snapshot of v1 as an operation
// (Prefer: respond-async) and reads its handle until it succeeds, is
// refused or stalls, as "ops chunk snapshot" does.
func e9Snapshot(t *testing.T, addr, name string) e9SnapAnswer {
	t.Helper()
	return e9SnapshotBy(t, addr, name, time.Now().Add(e9AnswerBound))
}

// e9SnapshotBy is e9Snapshot reading the final answer by deadline (at most
// e9AnswerBound from now): every request and the wait between handle
// reads end by it, and no final answer by then, or one read after it, is
// no_answer.
func e9SnapshotBy(t *testing.T, addr, name string, deadline time.Time) e9SnapAnswer {
	t.Helper()
	start := time.Now()
	if bound := start.Add(e9AnswerBound); bound.Before(deadline) {
		deadline = bound
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	noAnswer := func(state, why string) e9SnapAnswer {
		return e9SnapAnswer{code: "no_answer", state: state, message: why, at: time.Since(start)}
	}
	payload, err := json.Marshal(map[string]any{"volumeID": "v1", "name": name, "requestID": e9SnapshotRequestID(name), "timeoutMs": e9Window.Milliseconds()})
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{} // every request carries ctx's deadline
	type reply struct {
		Handle  string `json:"handle"`
		State   string `json:"state"`
		Code    string `json:"code"`
		Message string `json:"message"`
		Status  int    `json:"status"`
	}
	read := func(resp *http.Response) (reply, error) {
		defer resp.Body.Close()
		var r reply
		b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return r, err
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return r, fmt.Errorf("HTTP %d answer is not JSON: %q", resp.StatusCode, b)
		}
		return r, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/chunk/snapshot", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Prefer", "respond-async")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return noAnswer("admission", fmt.Sprintf("admission unanswered by the deadline: %v", err))
		}
		t.Fatalf("snapshot %s admission: %v", name, err)
	}
	httpStatus := resp.StatusCode
	location := resp.Header.Get("Location")
	r, err := read(resp)
	if err != nil {
		if ctx.Err() != nil {
			return noAnswer("admission", fmt.Sprintf("admission unanswered by the deadline: %v", err))
		}
		t.Fatalf("snapshot %s admission: %v", name, err)
	}
	if at := e9Now(); at.After(deadline) {
		return noAnswer("admission", fmt.Sprintf("the admission answer (HTTP %d) read %s after the deadline", httpStatus, at.Sub(deadline)))
	}
	if httpStatus != http.StatusAccepted && httpStatus != http.StatusOK {
		return e9SnapAnswer{status: httpStatus, code: r.Code, state: "admission refused", message: r.Message, at: time.Since(start)}
	}
	if location == "" {
		location = r.Handle
	}
	terminal := func(state string) bool { return state == "succeeded" || state == "refused" || state == "stalled" }
	if !terminal(r.State) {
		if location == "" {
			t.Fatalf("snapshot %s: state %q without a handle", name, r.State)
		}
		// The handle is read once a second under the same deadline; an
		// answer read after it is late and never taken.
		state, late := r.State, ""
		var out *e9SnapAnswer
		stop := func(a e9SnapAnswer) (time.Time, func() (bool, time.Duration)) {
			out = &a
			return time.Time{}, func() (bool, time.Duration) { return true, 0 }
		}
		p := weedtest.BoundedPoll(deadline, e9Now, time.Sleep, func(time.Time) (time.Time, func() (bool, time.Duration)) {
			get, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+location, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(get)
			if err != nil {
				if ctx.Err() != nil {
					return stop(noAnswer(state, fmt.Sprintf("still %s; handle read unanswered by the deadline: %v", state, err)))
				}
				t.Fatalf("snapshot %s: read handle: %v", name, err)
			}
			got := resp.StatusCode
			hr, err := read(resp)
			if err != nil {
				if ctx.Err() != nil {
					return stop(noAnswer(state, fmt.Sprintf("still %s; handle read unanswered by the deadline: %v", state, err)))
				}
				t.Fatalf("snapshot %s: read handle: %v", name, err)
			}
			at := e9Now()
			if at.After(deadline) {
				late = fmt.Sprintf("a handle answer (%s) read %s after the deadline", hr.State, at.Sub(deadline))
			}
			return at, func() (bool, time.Duration) {
				if got != http.StatusOK {
					out = &e9SnapAnswer{status: got, code: hr.Code, state: "handle refused", message: hr.Message, at: time.Since(start)}
					return true, 0
				}
				r, state = hr, hr.State
				return terminal(hr.State), time.Second
			}
		})
		switch {
		case out != nil:
			return *out
		case !p.OK && late != "":
			return noAnswer(state, late)
		case !p.OK:
			return noAnswer(state, "still "+state+" at the deadline")
		}
	}
	a := e9SnapAnswer{status: http.StatusOK, code: "ok", state: r.State, message: r.Message, at: time.Since(start)}
	if r.State == "stalled" {
		a.status, a.code = 0, r.Code
	}
	if r.State == "refused" {
		a.status, a.code = r.Status, r.Code
		if a.status == 0 {
			a.status = http.StatusConflict // a refusal recorded without its status is still not a success
		}
	}
	return a
}

// e9CLIAnswer is an ops command's answer: its exit status (-1: none within
// e9AnswerBound) and, on failure, the typed code it prints.
type e9CLIAnswer struct {
	exit      int
	code      string
	message   string
	retryable bool
	at        time.Duration
}

// e9CLI runs one ops command as an operator does ("ops chunk restore"
// through the master, "ops chunk snapshot" against the holder) and reads
// its answer within e9AnswerBound.
func e9CLI(t *testing.T, env *handoffEnv, args ...string) e9CLIAnswer {
	t.Helper()
	return e9CLIBy(t, env, time.Now().Add(e9AnswerBound), args...)
}

// e9CLIBy is e9CLI reading the answer by deadline (at most e9AnswerBound
// from now); no answer by then is exit -1, no_answer.
func e9CLIBy(t *testing.T, env *handoffEnv, deadline time.Time, args ...string) e9CLIAnswer {
	t.Helper()
	start := time.Now()
	if bound := start.Add(e9AnswerBound); bound.Before(deadline) {
		deadline = bound
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	out, errOut, rc, err := runCLI(ctx, env.h, args...)
	if ctx.Err() != nil || e9Now().After(deadline) {
		return e9CLIAnswer{exit: -1, code: "no_answer", message: fmt.Sprintf("%v %s", err, firstLine(strings.TrimSpace(errOut))), at: time.Since(start)}
	}
	if err != nil {
		t.Fatalf("%q: %v", args, err)
	}
	a := e9CLIAnswer{exit: rc, message: strings.TrimSpace(out), at: time.Since(start)}
	var body struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		Retryable bool   `json:"retryable"`
	}
	if rc != 0 {
		if json.Unmarshal([]byte(out), &body) == nil && body.Code != "" {
			a.code, a.message, a.retryable = body.Code, body.Message, body.Retryable
		} else {
			a.message = fmt.Sprintf("%s %s", strings.TrimSpace(out), firstLine(strings.TrimSpace(errOut)))
		}
	}
	return a
}

// e9Answer is the holder's final answer to one handle (a cut or a plain
// detach): its HTTP status (0: none within e9AnswerBound) and answer code
// ("ok" for a 200).
type e9Answer struct {
	status    int
	code      string
	message   string
	retryable bool
	headGen   *uint64
	at        time.Duration
}

// e9Handle starts a handle at route on the holder's status address and
// reads it by its id on /chunk/cut until it answers other than in_progress,
// as "ops chunk cut" and "ops chunk detach --plain" do, keeping the HTTP
// status the CLI does not print.
func e9Handle(t *testing.T, addr, route string, body map[string]any) e9Answer {
	t.Helper()
	return e9HandleBy(t, addr, route, body, time.Now().Add(e9AnswerBound))
}

// e9HandleBy is e9Handle reading the final answer by deadline (at most
// e9AnswerBound from now): every request and the wait between handle reads
// end by it, and no final answer by then is status 0, no_answer.
func e9HandleBy(t *testing.T, addr, route string, body map[string]any, deadline time.Time) e9Answer {
	t.Helper()
	start := time.Now()
	if bound := start.Add(e9AnswerBound); bound.Before(deadline) {
		deadline = bound
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	noAnswer := func(why string) e9Answer {
		return e9Answer{code: "no_answer", message: why, at: time.Since(start)}
	}
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{} // every request carries ctx's deadline
	type reply struct {
		Code      string  `json:"code"`
		Message   string  `json:"message"`
		CutID     string  `json:"cutID"`
		Retryable bool    `json:"retryable"`
		HeadGen   *uint64 `json:"headGen"`
	}
	read := func(resp *http.Response) (reply, error) {
		defer resp.Body.Close()
		var r reply
		b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return r, err
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return r, fmt.Errorf("HTTP %d answer is not JSON: %q", resp.StatusCode, b)
		}
		return r, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+route, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return noAnswer(fmt.Sprintf("admission unanswered by the deadline: %v", err))
		}
		t.Fatalf("%s admission: %v", route, err)
	}
	httpStatus := resp.StatusCode
	r, err := read(resp)
	if err != nil {
		if ctx.Err() != nil {
			return noAnswer(fmt.Sprintf("admission unanswered by the deadline: %v", err))
		}
		t.Fatalf("%s admission: %v", route, err)
	}
	if at := e9Now(); at.After(deadline) {
		return noAnswer(fmt.Sprintf("the admission answer (HTTP %d) read %s after the deadline", httpStatus, at.Sub(deadline)))
	}
	id := r.CutID
	inProgress := func(status int, code string) bool { return status == http.StatusAccepted && code == "in_progress" }
	if inProgress(httpStatus, r.Code) {
		if id == "" {
			t.Fatalf("%s: in_progress without a handle id", route)
		}
		// The handle is read once a second under the same deadline; an
		// answer read after it is late and never taken.
		late := ""
		var out *e9Answer
		stop := func(a e9Answer) (time.Time, func() (bool, time.Duration)) {
			out = &a
			return time.Time{}, func() (bool, time.Duration) { return true, 0 }
		}
		p := weedtest.BoundedPoll(deadline, e9Now, time.Sleep, func(time.Time) (time.Time, func() (bool, time.Duration)) {
			q := url.Values{"volumeID": {"v1"}, "cutID": {id}}
			get, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/chunk/cut?"+q.Encode(), nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(get)
			if err != nil {
				if ctx.Err() != nil {
					return stop(noAnswer(fmt.Sprintf("still in_progress; handle read unanswered by the deadline: %v", err)))
				}
				t.Fatalf("%s: read handle %s: %v", route, id, err)
			}
			got := resp.StatusCode
			hr, err := read(resp)
			if err != nil {
				if ctx.Err() != nil {
					return stop(noAnswer(fmt.Sprintf("still in_progress; handle read unanswered by the deadline: %v", err)))
				}
				t.Fatalf("%s: read handle %s: %v", route, id, err)
			}
			at := e9Now()
			if at.After(deadline) {
				late = fmt.Sprintf("a handle answer (HTTP %d) read %s after the deadline", got, at.Sub(deadline))
			}
			return at, func() (bool, time.Duration) {
				httpStatus, r = got, hr
				return !inProgress(got, hr.Code), time.Second
			}
		})
		switch {
		case out != nil:
			return *out
		case !p.OK && late != "":
			return noAnswer(late)
		case !p.OK:
			return noAnswer("still in_progress at the deadline")
		}
	}
	a := e9Answer{status: httpStatus, code: r.Code, message: r.Message, retryable: r.Retryable, headGen: r.HeadGen, at: time.Since(start)}
	if httpStatus == http.StatusOK {
		a.code = "ok"
	}
	return a
}

// e9GuestLoad writes 4 KiB blocks over NVMe/TCP for d, a flush after every
// 8 writes, and summarises each command's latency. One absolute deadline,
// d from the start, bounds all of it: the dial and the queues' handshake
// end by it, and each command by the earlier of its e9IOBound and it. A
// command that does not answer within e9IOBound ends the load (its
// connection is unusable); one the deadline ends is late.
func e9GuestLoad(t *testing.T, env *handoffEnv, d time.Duration, img byte) string {
	t.Helper()
	deadline := time.Now().Add(d)
	// The connection set owns every queue the dial opens: a failed dial
	// left none open, and the set closes them when the step ends.
	var conns e9ConnSet
	defer conns.closeAll()
	c, err := e9DialNVMe(env.hosts["s1"].nvme, plannedHandoffNQN, conns.add, deadline)
	if err != nil {
		t.Fatalf("guest load: connect by its deadline: %v", err)
	}
	defer c.close()
	e9LoadBound(c, deadline)
	write := func(n int) error {
		ch, i := (n/cutCrashPer)%cutCrashChunks, n%cutCrashPer
		lba := uint64(ch*ladderChunkBlocks + i)
		return c.tryWrite(lba, cutCrashBlock(img, lba))
	}
	r := e9RunLoad(deadline, time.Now, time.Sleep, write, c.tryFlush)
	return fmt.Sprintf("guest load %s: writes %s; flushes %s; errors %d (timeouts %d) first error %v; late or ended by the deadline %d",
		d, e9Latency(r.writes), e9Latency(r.flushes), r.errs, r.timeouts, r.firstErr, r.late)
}

// e9LoadBound sets the guest load's command bound on c: each command's
// socket deadline is the earlier of e9IOBound from the command (ioCmd, not
// the 60 s default) and the load's absolute deadline.
func e9LoadBound(c *nvmeInitiator, deadline time.Time) {
	c.ioBound = e9IOBound
	c.ioDeadline = deadline
}

// e9BaselineBound bounds the baseline write (setup): the dial, every
// write's tries and the flush end by one absolute deadline this far on.
// The shared writeCutCrashImage has no such end: two 5 s dials with a 60 s
// handshake deadline each, then 3072 writes and a flush, each retried up
// to nvmeHostMaxRetries (5) times on a retryable status with a fresh 60 s
// socket deadline per try: 2 x 65 s + 3073 x 6 x 60 s, about 307 h.
const e9BaselineBound = 5 * time.Minute

// e9WriteBaseline writes image img (the cut-crash image: 48 chunks of 64
// blocks) and flushes it, as writeCutCrashImage does (each command retried
// as the Linux host retries it), under one absolute deadline: every try's
// socket deadline is the earlier of its own 60 s and the deadline, so a
// try at or past it times out at once and fails the test as setup.
func e9WriteBaseline(t *testing.T, env *handoffEnv, img byte, deadline time.Time) {
	t.Helper()
	// The connection set owns every queue the dial opens: a failed dial
	// left none open, and the set closes them when the step ends.
	var conns e9ConnSet
	defer conns.closeAll()
	c, err := e9DialNVMe(env.hosts["s1"].nvme, plannedHandoffNQN, conns.add, deadline)
	if err != nil {
		t.Fatalf("baseline write: connect by its deadline: %v", err)
	}
	defer c.close()
	for ch := 0; ch < cutCrashChunks; ch++ {
		for i := 0; i < cutCrashPer; i++ {
			lba := uint64(ch*ladderChunkBlocks + i)
			c.write(t, lba, cutCrashBlock(img, lba))
		}
	}
	c.flush(t)
}

func e9Latency(ds []time.Duration) string {
	if len(ds) == 0 {
		return "n=0"
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	p := func(q int) time.Duration { return s[min(len(s)-1, len(s)*q/100)] }
	return fmt.Sprintf("n=%d p50=%s p99=%s max=%s", len(s), p(50).Round(time.Microsecond), p(99).Round(time.Microsecond), s[len(s)-1].Round(time.Microsecond))
}

// e9Orphans is "ops chunk verify --orphans" for v1, printed in a step's
// log only (e9ReadOrphans): the count of the volume's own names no
// reachable root names, or why the pass did not complete or did not answer
// within e9OrphanBound. It never fails the test.
func e9Orphans(env *handoffEnv) string {
	args := []string{"ops", "chunk", "verify", "--master", env.h.masterAddr, "--volume", "v1", "--chunk-filer", env.cluster.filerGRPC,
		"--chunk-path", env.chunkPath, "--depth", "bindings", "--orphans", "--timeout", "2m"}
	return e9ReadOrphans(time.Now().Add(e9OrphanBound), e9Now, func(ctx context.Context) (string, string, int, error) {
		return runCLI(ctx, env.h, args...)
	})
}

// e9OrphanBound bounds the orphan read: the CLI's own 2 min pass and 30 s
// more for its start and answer; then the CLI is killed (and up to 5 s
// WaitDelay for its pipes).
const e9OrphanBound = 150 * time.Second
