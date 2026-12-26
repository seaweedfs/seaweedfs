package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// volume backup and volume restore: whole-job commands composed of existing
// calls (the holder's snapshot; the master's restore create, workspace
// binding and placement; volume start's steps; ops chunk volume-delete for
// the way back). The commands keep no state: every request id is derived
// from the command's own arguments, every step checks before it acts, so a
// command interrupted anywhere (the host losing power included) is finished
// by running it again unchanged, or undone by restore --abort.

// derivedID is a stable request id: the same inputs, the same request.
func derivedID(prefix string, parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return prefix + "-" + hex.EncodeToString(sum[:16])
}

type backupOpts struct {
	Volume, Name string
	Timeout      time.Duration
	Deadline     time.Time // optional absolute bound on the snapshot (--deadline)
}

func parseVolumeBackup(args []string, stderr io.Writer) (backupOpts, error) {
	fs := flag.NewFlagSet("sw-block volume backup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o backupOpts
	fs.StringVar(&o.Name, "name", "", "snapshot name (required: the same --name resumes this backup)")
	fs.DurationVar(&o.Timeout, "timeout", 5*time.Minute, "bound on each request to the holder; the snapshot itself is bounded by its progress (a silent snapshot ends stalled and the same command resumes it)")
	deadline := fs.String("deadline", "", "optional absolute RFC3339 deadline: the only total bound on the wait")
	if err := fs.Parse(volumeArgsFirst(args)); err != nil {
		return o, err
	}
	if *deadline != "" {
		d, err := time.Parse(time.RFC3339Nano, *deadline)
		if err != nil || d.IsZero() {
			return o, errors.New("--deadline must be an absolute RFC3339 time")
		}
		o.Deadline = d
	}
	if fs.NArg() != 1 || !volumeNameRE.MatchString(fs.Arg(0)) {
		fmt.Fprintln(stderr, volumeHelp())
		return o, errors.New("one volume")
	}
	o.Volume = fs.Arg(0)
	if o.Name == "" {
		// No generated default: a name chosen by the command is lost with
		// its terminal, and the same command could not find that snapshot
		// again. The operator's name is what a re-run resumes.
		fmt.Fprintln(stderr, "sw-block volume backup: invalid_name: --name is required (the same command with the same --name resumes the backup)")
		return o, errors.New("--name is required")
	}
	return o, nil
}

// snapshotAnswer is the part of the holder's snapshot answer backup checks.
// Every fact backup prints must be present in the answer (zero is a valid
// value when present).
type snapshotAnswer struct {
	VolumeID  string            `json:"volumeID"`
	Name      string            `json:"name"`
	HeadGen   *uint64           `json:"headGen"`
	CutLSN    *uint64           `json:"cutLSN"`
	CreatedNs *int64            `json:"createdNs"`
	Labels    map[string]string `json:"labels"`
}

// backupLabel marks a snapshot taken by volume backup with its request:
// the holder keeps a snapshot's labels and answers an existing name with
// the snapshot it already has, so the label is how backup tells its own
// snapshot (a resumed run) from another one of the same name.
const backupLabel = "sw-block-backup"

func backupTag(requestID string) string { return strings.TrimPrefix(requestID, "backup-") }

// volumeBackup takes a named snapshot of a running walstore-chunk volume.
func volumeBackup(ctx context.Context, env verbEnv, o backupOpts, stdout, stderr io.Writer) int {
	if err := chunkstore.ValidateNewSnapshotName(o.Name); err != nil {
		fmt.Fprintf(stderr, "sw-block volume backup: invalid_name: %v\n", err)
		return ops.VolumeStatusExitInvalid
	}
	refuse := func(step, msg string) int {
		fmt.Fprintf(stderr, "sw-block volume backup: %s: %s\n", step, msg)
		return ops.VolumeStatusExitInvalid
	}
	e, err := readEnvFile(filepath.Join(env.EtcDir, o.Volume+".env"))
	if err != nil {
		return refuse("settings", fmt.Sprintf("%v (was %s started with sudo /usr/local/bin/sw-block volume start?)", err, o.Volume))
	}
	if e["SWB_DURABLE_IMPL"] != "walstore-chunk" {
		return refuse("settings", o.Volume+" is walstore: it has no object store, so no snapshot (start it with --chunk-filer)")
	}
	again := fmt.Sprintf("sudo /usr/local/bin/sw-block volume backup %s --name %s", o.Volume, shQuote(o.Name))
	id := derivedID("backup", o.Volume, o.Name)
	if err := env.step(stdout, "snapshot", fmt.Sprintf("snapshot %s as %s (request %s)", o.Volume, shQuote(o.Name), id)); err != nil {
		fmt.Fprintf(stderr, "sw-block volume backup: snapshot: %v; a fresh attempt after a failed cut can upload everything again, and a cut whose outcome is unknown may settle without uploading again (a cut has no total time limit, only its progress window); to finish, run the same command (it resumes the same request): %s\n", err, again)
		return 1
	}
	a, refusal, err := volumeSnapshot(ctx, env, e["SWB_STATUS_ADDR"], o.Volume, o.Name, id, o.Timeout, o.Deadline)
	if refusal != nil {
		text := refusal.Code + ": " + refusal.Message
		if refusal.Code == "snapshot_name_taken" {
			return refuse("snapshot", fmt.Sprintf("%s; choose a new snapshot name: sudo /usr/local/bin/sw-block volume backup %s --name <new-name>", text, o.Volume))
		}
		return refuse("snapshot", fmt.Sprintf("%s; a fresh attempt after a failed cut can upload everything again; after correcting the refusal, run the same command (it resumes the same request): %s", text, again))
	}
	if err != nil {
		policy, detail := operatorAnswer(err, answer.VolumeJob)
		fmt.Fprintf(stderr, "sw-block volume backup: snapshot: %v; a fresh attempt after a failed cut can upload everything again, and a cut whose outcome is unknown may settle without uploading again (a cut has no total time limit, only its progress window); to finish, run the same command (it resumes the same request): %s\n", detail, again)
		return policy.Exit
	}
	fmt.Fprintf(stdout, "sw-block volume backup: snapshot %s of %s: head generation %d, cut LSN %d, at %s\n",
		shQuote(a.Name), o.Volume, *a.HeadGen, *a.CutLSN, time.Unix(0, *a.CreatedNs).UTC().Format(time.RFC3339))
	fmt.Fprintf(stdout, "Restore it into a new volume: sudo /usr/local/bin/sw-block volume restore %s --snapshot %s --as <new> [flags]\n", o.Volume, shQuote(a.Name))
	return 0
}

type snapshotRefusal struct{ Code, Message string }

// volumeSnapshot is the holder's asynchronous snapshot operation with a
// fixed request id (F05): one POST with Prefer: respond-async, then the
// operation handle is read until it ends; timeout bounds each request and
// deadline, when set, is the only total bound. The holder bounds a silent
// snapshot cut by its progress window (the operation then ends stalled, and
// the same command resumes it). Only a complete answer naming this volume and name is the snapshot; a
// refusal returns its code and message; anything else is an unknown outcome
// that the same request resolves (a snapshot is one conditional HEAD write:
// it exists or it does not, and a replay finds it).
func volumeSnapshot(ctx context.Context, env verbEnv, status, volume, name, requestID string, timeout time.Duration, deadline time.Time) (snapshotAnswer, *snapshotRefusal, error) {
	if err := chunkstore.ValidateNewSnapshotName(name); err != nil {
		return snapshotAnswer{}, &snapshotRefusal{Code: chunkstore.CodeInvalidName, Message: err.Error()}, nil
	}
	if !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	body, _ := json.Marshal(map[string]any{"volumeID": volume, "name": name, "requestID": requestID, "consistency": "crash", "labels": map[string]string{backupLabel: backupTag(requestID)}})
	client := *env.HTTP
	client.Timeout = timeout + 5*time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	unknown := func(why string, causes ...error) (snapshotAnswer, *snapshotRefusal, error) {
		cause := error(errors.New(why))
		if len(causes) == 1 {
			cause = fmt.Errorf("%s: %w", why, causes[0])
		}
		_, detail := operatorAnswer(cause, answer.VolumeJob)
		return snapshotAnswer{}, nil, detail
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, "http://"+status+"/chunk/snapshot", bytes.NewReader(body))
	if err != nil {
		cancel()
		return snapshotAnswer{}, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Prefer", "respond-async")
	resp, err := answer.DoHTTP(&client, req, answer.Unsent)
	if err != nil {
		cancel()
		return unknown("snapshot admission answer not received", err)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	cancel()
	if err != nil {
		return unknown("snapshot answer unreadable", err)
	}
	if resp.StatusCode == http.StatusAccepted {
		var adm snapshotOperationIdentity
		if json.Unmarshal(b, &adm) != nil || adm.ID != requestID || adm.Target == "" || adm.Handle == "" || adm.Handle != resp.Header.Get("Location") {
			return unknown("the admission answer does not identify this backup's operation")
		}
		if b, err = observeSnapshotOperation(ctx, env, client, status, adm, timeout); err != nil {
			return unknown("snapshot observation failed", err)
		}
		var op struct {
			State   string          `json:"state"`
			Result  json.RawMessage `json:"result"`
			Code    string          `json:"code"`
			Message string          `json:"message"`
		}
		if json.Unmarshal(b, &op) != nil {
			return unknown("operation answer unreadable")
		}
		switch op.State {
		case "succeeded":
			b = op.Result
		case "refused":
			return snapshotAnswer{}, &snapshotRefusal{Code: op.Code, Message: op.Message}, nil
		default:
			return unknown("the snapshot operation " + op.State + "; run the same command to resume it")
		}
	} else if resp.StatusCode == http.StatusOK {
		// A holder without snapshot operations predates this release: the
		// asynchronous operation replaced its synchronous answer.
		return unknown("the holder answered without a snapshot operation; upgrade it to this release, then run the same command")
	} else {
		var eb struct{ Code, Message string }
		if json.Unmarshal(b, &eb) != nil || eb.Code == "" || eb.Code == "outcome_unknown" {
			return unknown(fmt.Sprintf("http %d %s %s", resp.StatusCode, eb.Code, strings.TrimSpace(eb.Message)))
		}
		return snapshotAnswer{}, &snapshotRefusal{Code: eb.Code, Message: eb.Message}, nil
	}
	var a snapshotAnswer
	if err := json.Unmarshal(b, &a); err != nil || a.VolumeID != volume || a.Name != name {
		return unknown("the answer is not this snapshot")
	}
	if a.HeadGen == nil || a.CutLSN == nil || a.CreatedNs == nil {
		return unknown("the answer lacks the snapshot's head generation, cut LSN or time")
	}
	if got := a.Labels[backupLabel]; got != backupTag(requestID) {
		return snapshotAnswer{}, &snapshotRefusal{Code: "snapshot_name_taken", Message: fmt.Sprintf("%s already has a snapshot %s that this command did not take (its %s label is %q); choose another --name", volume, shQuote(name), backupLabel, got)}, nil
	}
	return a, nil, nil
}

// snapshotOperationIdentity names one admitted snapshot operation: its
// request id, target incarnation and handle.
type snapshotOperationIdentity struct {
	ID     string `json:"operation_id"`
	Target string `json:"target"`
	Handle string `json:"handle"`
}

// matches reports whether a status answer is the admitted operation's: the
// same request id, target and handle (which names its incarnation).
func (o snapshotOperationIdentity) matches(adm snapshotOperationIdentity) bool {
	return o.ID == adm.ID && o.Target == adm.Target && o.Handle == adm.Handle
}

// observeSnapshotOperation reads the snapshot operation at location until
// it ends (succeeded, refused or stalled), each read bounded by timeout,
// and returns its last answer. Interruption or the context's deadline ends
// the wait with an error: the operation runs on, and the same command
// resumes it.
func observeSnapshotOperation(ctx context.Context, env verbEnv, client http.Client, status string, adm snapshotOperationIdentity, timeout time.Duration) ([]byte, error) {
	location := adm.Handle
	if !strings.HasPrefix(location, "/") {
		return nil, fmt.Errorf("the holder named no operation handle")
	}
	// Unreadable answers end the wait once none was read for this long; a
	// progressing operation has no total bound.
	silence := timeout + volumeCutSlack
	lastRead := time.Now()
	for {
		if time.Since(lastRead) > silence {
			return nil, fmt.Errorf("the snapshot operation could not be read for %s", silence)
		}
		rctx, cancel := context.WithTimeout(ctx, timeout)
		req, err := http.NewRequestWithContext(rctx, http.MethodGet, "http://"+status+location, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		resp, err := answer.DoHTTP(&client, req, answer.PossiblyAdmitted)
		var b []byte
		if err == nil {
			b, err = io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			resp.Body.Close()
			if err == nil && resp.StatusCode != http.StatusOK {
				var eb struct{ Code string }
				if resp.StatusCode == http.StatusNotFound && json.Unmarshal(b, &eb) == nil && eb.Code == "operation_not_found" {
					cancel()
					return nil, fmt.Errorf("the holder no longer knows the snapshot operation")
				}
				err = fmt.Errorf("operation status http %d", resp.StatusCode)
			}
		}
		cancel()
		if ctx.Err() != nil {
			return nil, fmt.Errorf("the wait for the snapshot operation ended: %w", ctx.Err())
		}
		if err == nil {
			var op struct {
				snapshotOperationIdentity
				State string `json:"state"`
			}
			if json.Unmarshal(b, &op) == nil {
				lastRead = time.Now()
				if !op.matches(adm) {
					return nil, fmt.Errorf("the holder answered for another operation (%s)", op.ID)
				}
				if op.State != "accepted" && op.State != "running" {
					return b, nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("the wait for the snapshot operation ended: %w", ctx.Err())
		case <-time.After(env.Poll):
		}
	}
}

type restoreOpts struct {
	Source, Snapshot string
	New              volumeSpec // the new volume: its name and its own endpoints (from the flags)
	Start            startOpts
	Timeout          time.Duration
	Abort            bool
}

func parseVolumeRestore(args []string, stderr io.Writer) (restoreOpts, error) {
	fs := flag.NewFlagSet("sw-block volume restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o restoreOpts
	v := &o.New
	fs.StringVar(&o.Snapshot, "snapshot", "", "the source's snapshot to restore (required)")
	fs.StringVar(&v.VolumeID, "as", "", "the new volume's name (required; never an existing one)")
	fs.BoolVar(&o.Abort, "abort", false, "undo this restore: stop and delete the new volume, release the source snapshot, remove its settings")
	fs.StringVar(&v.ReplicaID, "replica-id", "", "the new volume's replica id on this host (required)")
	fs.StringVar(&v.DataAddr, "data-addr", "", "the new volume's replication data address (required)")
	fs.StringVar(&v.CtrlAddr, "ctrl-addr", "", "the new volume's replication control address (required)")
	fs.StringVar(&v.StatusAddr, "status-addr", "", "the new volume's status address, loopback (required)")
	fs.StringVar(&v.NVMeListen, "nvme-listen", "", "the new volume's NVMe/TCP listen address (required)")
	fs.StringVar(&v.NQN, "nqn", "", "the new volume's NVMe subsystem NQN (default nqn.2026-05.io.seaweedfs:<new>)")
	fs.StringVar(&v.DurableRoot, "durable-root", "", "the new volume's local data directory (default /var/lib/sw-block-volume/<new>)")
	fs.StringVar(&v.ISCSIListen, "iscsi-listen", "", "iSCSI listen address (optional)")
	fs.StringVar(&v.IQN, "iqn", "", "iSCSI target IQN (with --iscsi-listen)")
	fs.DurationVar(&o.Start.Wait, "wait", 2*time.Minute, "how long to wait until the new volume serves")
	fs.DurationVar(&o.Timeout, "timeout", 6*time.Minute, "bound on the restore create and on the abort's delete")
	if err := fs.Parse(volumeArgsFirst(args)); err != nil {
		return o, err
	}
	bad := func(msg string) (restoreOpts, error) {
		fmt.Fprintf(stderr, "sw-block volume restore: %s\n", msg)
		return o, errors.New(msg)
	}
	if fs.NArg() != 1 || !volumeNameRE.MatchString(fs.Arg(0)) {
		fmt.Fprintln(stderr, volumeHelp())
		return o, errors.New("one source volume")
	}
	o.Source = fs.Arg(0)
	if !volumeNameRE.MatchString(v.VolumeID) || v.VolumeID == o.Source {
		return bad(fmt.Sprintf("--as %q: a new volume name, not the source", v.VolumeID))
	}
	if o.Snapshot == "" {
		return bad("--snapshot is required")
	}
	if o.Abort {
		return o, nil // the way back needs only the source, the snapshot and the new name
	}
	for _, r := range []struct{ name, val string }{{"--replica-id", v.ReplicaID}, {"--data-addr", v.DataAddr},
		{"--ctrl-addr", v.CtrlAddr}, {"--status-addr", v.StatusAddr}, {"--nvme-listen", v.NVMeListen}} {
		if r.val == "" {
			return bad(r.name + " is required")
		}
	}
	if (v.ISCSIListen == "") != (v.IQN == "") {
		return bad("--iscsi-listen and --iqn go together")
	}
	if v.DurableRoot == "" {
		v.DurableRoot = "/var/lib/sw-block-volume/" + v.VolumeID
	}
	if v.NQN == "" {
		v.NQN = "nqn.2026-05.io.seaweedfs:" + v.VolumeID
	}
	return o, nil
}

// restoreCommands are the two ways on after a failure, as exact commands.
func restoreCommands(o restoreOpts, args []string) (again, abort string) {
	abort = fmt.Sprintf("sudo /usr/local/bin/sw-block volume restore %s --snapshot %s --as %s --abort", o.Source, shQuote(o.Snapshot), o.New.VolumeID)
	q := make([]string, len(args))
	for i, a := range args {
		q[i] = shQuote(a)
	}
	return "sudo /usr/local/bin/sw-block volume restore " + strings.Join(q, " "), abort
}

// volumeRestore restores a snapshot of a running volume into a new volume
// and starts it on this host: the master's restore create (a journaled
// operation: a replay of the same request completes it), the new volume's
// binding and placement, then volume start's steps. The source is never
// touched; the new name must be new.
func volumeRestore(ctx context.Context, env verbEnv, o restoreOpts, args []string, stdout, stderr io.Writer) int {
	again, abort := restoreCommands(o, args)
	ways := fmt.Sprintf("to finish, run the same command: %s; to undo it: %s", again, abort)
	refuse := func(step, msg string) int {
		fmt.Fprintf(stderr, "sw-block volume restore: %s: %s\n", step, msg)
		return ops.VolumeStatusExitInvalid
	}
	unknown := func(step string, err error) int {
		policy, detail := operatorAnswer(err, answer.VolumeJob)
		fmt.Fprintf(stderr, "sw-block volume restore: %s: %v; %s\n", step, detail, ways)
		return policy.Exit
	}
	src, err := readEnvFile(filepath.Join(env.EtcDir, o.Source+".env"))
	if err != nil {
		return refuse("settings", fmt.Sprintf("%v (was %s started with sudo /usr/local/bin/sw-block volume start?)", err, o.Source))
	}
	if src["SWB_DURABLE_IMPL"] != "walstore-chunk" {
		return refuse("settings", o.Source+" is walstore: it has no snapshots to restore")
	}
	master := src["SWB_MASTER_ADDR"]
	v := o.New
	v.Master, v.ServerID = master, src["SWB_SERVER_ID"] // the same host and master as the source
	v.Chunk, v.BlockSize, v.ChunkFiler, v.ChunkPath = true, 4096, src["SWB_CHUNK_FILER"], src["SWB_CHUNK_PATH"]
	v.ChunkTLS = settingsChunkTLS(src)
	if err := v.ChunkTLS.Check(); err != nil { // before anything is created
		return refuse("settings", fmt.Sprintf("%s's SeaweedFS TLS files: %v", o.Source, err))
	}

	id := derivedID("restore", v.VolumeID, o.Source, o.Snapshot) // ops chunk restore's own default derivation
	if err := env.step(stdout, "restore", fmt.Sprintf("restore %s's snapshot %s as %s at %s (request %s)", o.Source, shQuote(o.Snapshot), v.VolumeID, master, id)); err != nil {
		return unknown("restore", err)
	}
	rctx, cancel := context.WithTimeout(ctx, o.Timeout)
	resp, err := restoreCreateRPC(rctx, master, &control.CreateVolumeRequest{VolumeId: v.VolumeID, SourceVolume: o.Source, SourceSnapshot: o.Snapshot, CreateRequestId: id})
	cancel()
	if err != nil {
		if policy, detail := operatorAnswer(err, answer.VolumeJob); !policy.Retryable {
			fmt.Fprintf(stderr, "sw-block volume restore: restore: %v\n", detail)
			return policy.Exit
		}
		return unknown("restore", err)
	}
	if resp.GetVolumeId() != v.VolumeID || !resp.GetStoreReady() {
		return unknown("restore", errors.New("the master did not confirm the new volume store-ready"))
	}
	if _, err := layout.ParseVolumeID(resp.GetLayoutId()); err != nil || resp.GetSizeBytes() == 0 || resp.GetSizeBytes()%4096 != 0 {
		return unknown("restore", errors.New("the master's answer has no valid layout id or size"))
	}
	v.Blocks = resp.GetSizeBytes() / 4096

	if err := env.step(stdout, "place", fmt.Sprintf("bind and place %s on server %s (replica %s)", v.VolumeID, v.ServerID, v.ReplicaID)); err != nil {
		return unknown("place", err)
	}
	binding := &control.WorkspaceBinding{VolumeId: v.VolumeID, ServerId: v.ServerID, DataAddr: v.DataAddr, CtrlAddr: v.CtrlAddr}
	// Once the volume's authority line is published (the holder started),
	// the master refuses any placement as already assigned, an identical one
	// included. So check first: a line for this replica with this binding is
	// this restore's placement, done; a line for anything else refuses.
	placed, why, err := restorePlaced(ctx, master, binding, v.ReplicaID)
	switch {
	case err != nil:
		return unknown("place", fmt.Errorf("read %s's placement at the master: %w", v.VolumeID, err))
	case why != "":
		fmt.Fprintf(stderr, "sw-block volume restore: place: refused: %s; to undo it: %s\n", why, abort)
		return ops.VolumeStatusExitInvalid
	case placed:
		fmt.Fprintln(stdout, "  already placed (an earlier run of this command)")
	default:
		if step, err := workspaceBindPlace(ctx, master, binding, v.ReplicaID); err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				// The line may have been published between the read and the
				// placement: this exact placement counts as done; anything
				// else keeps the refusal.
				again, why2, qerr := restorePlaced(ctx, master, binding, v.ReplicaID)
				switch {
				case qerr != nil:
					// The line may well be published: unknown, not "not placed".
					return unknown("place", fmt.Errorf("the placement was refused (%v) and the re-read failed (%v): its outcome is unknown", err, qerr))
				case again:
					fmt.Fprintln(stdout, "  placed (published while placing)")
				case why2 != "":
					fmt.Fprintf(stderr, "sw-block volume restore: place: refused: %s; to undo it: %s\n", why2, abort)
					return ops.VolumeStatusExitInvalid
				}
				if again {
					break
				}
			}
			policy, detail := operatorAnswer(err, answer.VolumePlacement)
			// Only blockmaster's own refusal settles that the volume stays
			// unplaced. An interrupted step (Ctrl-C) or one that failed here
			// before an answer (a credential or connection error) leaves both
			// ways open: the same command finishes the restore.
			if restoreStepAnswered(ctx, err) && policy.Retry == answer.Never && !policy.Retryable {
				fmt.Fprintf(stderr, "sw-block volume restore: %s: refused: %v; the new volume exists but is not placed; to undo it: %s\n", step, detail, abort)
				return policy.Exit
			}
			return unknown(step, err)
		}
	}
	fmt.Fprintf(stdout, "sw-block volume restore: %s holds %s's snapshot %s; starting it\n", v.VolumeID, o.Source, shQuote(o.Snapshot))
	if code := volumeStart(ctx, env, v, o.Start, stdout, stderr); code != 0 {
		fmt.Fprintf(stderr, "sw-block volume restore: %s\n", ways)
		return code
	}
	return 0
}

// volumeRestoreAbort is the one way back: it stops and disables the new
// volume's unit, removes its settings, then deletes it (an abort is a
// delete: the name is tombstoned, never created again) and releases the
// source snapshot's dependent. Every step checks first, so an abort
// interrupted anywhere is finished by running it again.
func volumeRestoreAbort(ctx context.Context, env verbEnv, o restoreOpts, stdout, stderr io.Writer) int {
	t := o.New.VolumeID
	unit := volumeUnit(t)
	again := fmt.Sprintf("sudo /usr/local/bin/sw-block volume restore %s --snapshot %s --as %s --abort", o.Source, shQuote(o.Snapshot), t)
	fail := func(step string, err error) int {
		fmt.Fprintf(stderr, "sw-block volume restore --abort: %s: %v; run it again: %s\n", step, err, again)
		return 1
	}
	src, err := readEnvFile(filepath.Join(env.EtcDir, o.Source+".env"))
	if err != nil {
		return fail("settings", fmt.Errorf("the source's settings: %w (the abort needs its master and chunk filer)", err))
	}
	// The source's SeaweedFS TLS files, not the caller's environment (sudo
	// drops it): the abort reaches the store as the source's unit does.
	tls := settingsChunkTLS(src)
	master, filer := src["SWB_MASTER_ADDR"], []string{"--chunk-filer", src["SWB_CHUNK_FILER"], "--chunk-path", src["SWB_CHUNK_PATH"],
		"--chunk-tls-cert", tls.Cert, "--chunk-tls-key", tls.Key, "--chunk-ca", tls.CA, "--timeout", o.Timeout.String()}
	// Before anything changes: T must be this restore's target, by the
	// master's durable record of it (source, snapshot and request id). Any
	// other answer stops the abort with nothing done.
	if err := env.step(stdout, "verify", fmt.Sprintf("check at %s that %s is the target of this restore", master, t)); err != nil {
		return fail("verify", err)
	}
	rctx, cancel := context.WithTimeout(ctx, o.Timeout)
	rec, rerr := restoreTargetRecord(rctx, master, t)
	cancel()
	switch {
	case status.Code(rerr) == codes.NotFound:
		// The master has no record of T: the restore was refused before it
		// wrote anything (the master undid it). Nothing to undo.
		fmt.Fprintf(stdout, "sw-block volume restore --abort: the master has no record of %s: nothing to undo\n", t)
		return 0
	case rerr != nil:
		return fail("verify", fmt.Errorf("read %s's record at the master: %w (nothing was changed)", t, rerr))
	case rec.GetSourceVolume() == "" && rec.GetSourceSnapshot() == "" && rec.GetCreateRequestId() == "":
		// Unknown, never a match: a blockmaster before v1.0.1 does not
		// report the tuple, and a plain volume has none.
		fmt.Fprintf(stderr, "sw-block volume restore --abort: verify: refused: the master's record of %s carries no restore tuple, so it cannot be confirmed as the target of this restore (a blockmaster before v1.0.1 does not report it; or %s is not a restore target); nothing was changed\n", t, t)
		return ops.VolumeStatusExitInvalid
	case rec.GetVolumeId() != t || rec.GetSourceVolume() != o.Source || rec.GetSourceSnapshot() != o.Snapshot || rec.GetCreateRequestId() != derivedID("restore", t, o.Source, o.Snapshot):
		fmt.Fprintf(stderr, "sw-block volume restore --abort: verify: refused: %s is not the target of this restore (the master records source %q, snapshot %q, request %q); nothing was changed\n",
			t, rec.GetSourceVolume(), rec.GetSourceSnapshot(), rec.GetCreateRequestId())
		return ops.VolumeStatusExitInvalid
	}
	// And this host's T must be that target: its settings name this volume,
	// this master and the record's layout id. Settings that name anything
	// else are another installation; a running unit without settings cannot
	// be confirmed. Either refuses with nothing changed. No settings and a
	// stopped unit is an abort already past its settings step.
	envPath := filepath.Join(env.EtcDir, t+".env")
	if local, lerr := readEnvFile(envPath); lerr == nil {
		// The unit passes SWB_VOLUME_EXTRA_ARGS after its own flags, so a
		// flag there overrides the nominal settings: only the exact words
		// volume start writes (--layout-id <id>, and the TLS files they
		// name) are accepted; anything more (another layout id after it, a
		// --master or --volume-id override) fails closed.
		own := volumeSpec{LayoutID: rec.GetLayoutId(), ChunkTLS: settingsChunkTLS(local)}.extraArgs()
		if local["SWB_VOLUME_ID"] != t || local["SWB_MASTER_ADDR"] != master || strings.Join(strings.Fields(local["SWB_VOLUME_EXTRA_ARGS"]), " ") != own {
			fmt.Fprintf(stderr, "sw-block volume restore --abort: verify: refused: %s on this host is another installation (settings name volume %q, master %q, %q; the target is layout %s at %s); nothing was changed\n",
				envPath, local["SWB_VOLUME_ID"], local["SWB_MASTER_ADDR"], local["SWB_VOLUME_EXTRA_ARGS"], rec.GetLayoutId(), master)
			return ops.VolumeStatusExitInvalid
		}
	} else if !errors.Is(lerr, os.ErrNotExist) {
		return fail("verify", fmt.Errorf("read %s: %w (nothing was changed)", envPath, lerr))
	} else if st, serr := unitState(ctx, env, unit); serr != nil {
		return fail("verify", fmt.Errorf("%s's state: %w (nothing was changed)", unit, serr))
	} else if !unitStopped(st) {
		fmt.Fprintf(stderr, "sw-block volume restore --abort: verify: refused: %s is %s but has no settings, so it cannot be confirmed as this restore's target; nothing was changed\n", unit, st)
		return ops.VolumeStatusExitInvalid
	}
	if err := env.step(stdout, "unit", "stop and disable "+unit); err != nil {
		return fail("unit", err)
	}
	if st, serr := unitState(ctx, env, unit); serr != nil {
		return fail("unit", serr)
	} else if !unitStopped(st) {
		if out, err := env.Systemctl(ctx, "disable", "--now", unit); err != nil {
			return fail("unit", fmt.Errorf("%v: %s", err, out))
		}
	} else if out, err := env.Systemctl(ctx, "disable", unit); err != nil && !strings.Contains(out, "not loaded") {
		return fail("unit", fmt.Errorf("%v: %s", err, out))
	}
	if err := env.step(stdout, "settings", "remove "+filepath.Join(env.EtcDir, t+".env")); err != nil {
		return fail("settings", err)
	}
	if err := os.Remove(filepath.Join(env.EtcDir, t+".env")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fail("settings", err)
	}
	if err := env.step(stdout, "delete", fmt.Sprintf("delete %s (then release %s's snapshot %s)", t, o.Source, shQuote(o.Snapshot))); err != nil {
		return fail("delete", err)
	}
	// T with its first HEAD: volume-delete (the master marks it deleting,
	// then the dependent is released). T without HEAD (the restore never
	// finished): release, which tombstones T first, then releases. Either
	// way the dependent goes only after T can no longer serve, and the name
	// is never created again.
	//
	// volume_not_found names both "the master does not know T" and "T has
	// no HEAD". The master answered for T at the verify step (its NotFound
	// ended the abort there), so a volume_not_found from the delete is the layout's:
	// no HEAD. Should the master forget T in between, the release's own
	// resolve fails and the abort says to run it again.
	code, ecode, msg := runChunkStep(runOpsVolumeDelete, append([]string{"--volume", t, "--master", master, "--request-id", derivedID("abort", t, o.Source, o.Snapshot)}, filer...))
	released := false
	if code != 0 && ecode == "volume_not_found" {
		code, ecode, msg = runChunkStep(runOpsRelease, append([]string{"--source", o.Source, "--target", t, "--master", master}, filer...))
		released = true
	}
	if code != 0 {
		return fail("delete", fmt.Errorf("exit %d: %s %s", code, ecode, msg))
	}
	fmt.Fprintf(stdout, "sw-block volume restore --abort: %s is deleted (its name is not reused); %s's snapshot %s is released\n", t, o.Source, shQuote(o.Snapshot))
	if released {
		// The release path changes only the layout: the master keeps the
		// restore's not-ready record, so the name stays taken there too.
		fmt.Fprintf(stdout, "sw-block volume restore --abort: %s never got its first HEAD: it is tombstoned; the master keeps its not-ready restore record (never placed or served; the name stays taken)\n", t)
	}
	return 0
}

// runChunkStep runs one ops chunk command in-process and returns its exit
// code, its JSON error code and its log line.
func runChunkStep(cmd func(args []string, stdout, stderr io.Writer) int, args []string) (int, string, string) {
	var out, errb bytes.Buffer
	code := cmd(args, &out, &errb)
	var e chunkErrBody
	if code != 0 {
		_ = json.Unmarshal(bytes.TrimSpace(out.Bytes()), &e)
	}
	return code, e.Code, strings.TrimSpace(errb.String())
}

// runOpsVolumeDelete and runOpsRelease are ops chunk volume-delete and ops
// chunk release, run in-process (variables so tests can stand in for them).
var (
	runOpsVolumeDelete = chunkVolumeDelete
	runOpsRelease      = chunkRelease
)

// restorePlaced reads the volume's published authority line at the master
// (QueryVolumeStatus: the publisher's line itself, which exists before any
// lease is granted on it) and its bindings (QueryWorkspace): placed when
// the line is this replica's and a live binding names this server and
// these addresses; why is set when a line exists for anything else;
// neither when no line is published yet (an identical placement is then
// accepted again).
func restorePlaced(ctx context.Context, master string, b *control.WorkspaceBinding, replica string) (placed bool, why string, err error) {
	line, err := volumeStatusQuery(ctx, master, b.VolumeId)
	if err != nil {
		return false, "", err
	}
	if line.GetReplicaId() == "" || line.GetEpoch() == 0 {
		return false, "", nil
	}
	if line.GetReplicaId() != replica {
		return false, fmt.Sprintf("%s's authority line is replica %q, not %q", b.VolumeId, line.GetReplicaId(), replica), nil
	}
	st, err := workspaceQuery(ctx, master, b.VolumeId)
	if err != nil {
		return false, "", err
	}
	for _, have := range st.GetBindings() {
		if have.GetServerId() == b.ServerId && have.GetDataAddr() == b.DataAddr && have.GetCtrlAddr() == b.CtrlAddr && !have.GetRetired() {
			return true, "", nil
		}
	}
	return false, fmt.Sprintf("%s's authority line has no live binding for server %s at %s/%s", b.VolumeId, b.ServerId, b.DataAddr, b.CtrlAddr), nil
}

// volumeStatusQuery is the master's QueryVolumeStatus: the publisher's
// current authority line for the volume.
var volumeStatusQuery = func(ctx context.Context, master, volume string) (*control.StatusResponse, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return control.NewEvidenceServiceClient(conn).QueryVolumeStatus(ctx, &control.StatusRequest{VolumeId: volume})
}

// workspaceQuery is the master's QueryWorkspace.
var workspaceQuery = func(ctx context.Context, master, volume string) (*control.WorkspaceStatus, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return control.NewWorkspaceServiceClient(conn).QueryWorkspace(ctx, &control.WorkspaceVolume{VolumeId: volume})
}

// restoreTargetRecord is the master's GetVolume for a restore target: its
// durable record, with the restore tuple it was created for.
var restoreTargetRecord = func(ctx context.Context, master, name string) (*control.CreateVolumeResponse, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return control.NewLifecycleServiceClient(conn).GetVolume(ctx, &control.GetLifecycleVolumeRequest{VolumeId: name})
}

// workspaceBindPlace dials the master and records the new volume's binding
// and placement (bindAndPlace, the calls ops volume create makes).
var workspaceBindPlace = func(ctx context.Context, master string, b *control.WorkspaceBinding, replica string) (string, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return "connect", err
	}
	defer conn.Close()
	return bindAndPlace(ctx, control.NewWorkspaceServiceClient(conn), b, replica)
}

// restoreStepAnswered says whether err is blockmaster's own answer to a
// restore step, not an interruption or a failure on this side before an
// answer (cancellation, a deadline, no connection, refused credentials).
func restoreStepAnswered(ctx context.Context, err error) bool {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.Unknown, codes.Unauthenticated:
		return false
	}
	return true
}
