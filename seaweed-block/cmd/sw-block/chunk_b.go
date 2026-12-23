package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// restoreCreateRPC is the one master transition for a restore. Tests replace
// it with an in-process master; the CLI never creates a target in the filer.
var restoreCreateRPC = func(ctx context.Context, master string, req *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return control.NewLifecycleServiceClient(conn).CreateVolume(ctx, req)
}

// bCatalog dials the filer and opens the volume catalog; a command that
// writes first passes the single-filer start check, then runs the chunk
// condition probe; each runs within timeout. It returns exit -1 on success,
// else the exit code after reporting.
func bCatalog(name, filer string, tls link.TLSFiles, base string, writes, requireStoreSync bool, timeout time.Duration, stdout, stderr io.Writer) (*chunkstore.BCatalog, func() error, int) {
	if filer == "" {
		return nil, nil, chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--chunk-filer is required", false)
	}
	f, closeFn, err := dialChunkFiler(filer, tls)
	if err != nil {
		if knownChunkFailure(err) && status.Code(err) != codes.NotFound {
			return nil, nil, chunkResult(name, nil, err, stdout, stderr)
		}
		return nil, nil, chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	fail := func(msg string) (*chunkstore.BCatalog, func() error, int) {
		_ = closeFn()
		return nil, nil, chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, msg, false)
	}
	// The objects a command writes (a started volume's segments and root, a
	// delete's intent page) assign under the volumes' path, so the filer's
	// rules for it (collection, replication, sync) govern them, as they do
	// the holder's.
	if p, ok := f.(interface{ SetAssignPath(string) }); ok {
		p.SetAssignPath(base)
	}
	// A named volume's objects (a started volume's segments and root)
	// refuse a rule that does not fsync (store_not_synced).
	if p, ok := f.(interface{ SetRequireStoreSync(bool) }); ok && requireStoreSync {
		p.SetRequireStoreSync(true)
	}
	if writes {
		if exit := refuseUnlessSingleFiler(name, f, timeout, stdout, stderr); exit >= 0 {
			_ = closeFn()
			return nil, nil, exit
		}
	}
	blobs, ok := f.(chunkstore.Blobs)
	if !ok {
		return fail("the filer client does not reach the volume servers")
	}
	cat, err := chunkstore.NewBCatalog(f, blobs, base)
	if err == nil {
		cat.RefuseLiveWritesOfOthers() // Block 1.2: the CLI is never a holder
	}
	if err != nil {
		return fail(err.Error())
	}
	if writes {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		cat.ProbeChunkGuard(ctx)
		cancel()
	}
	return cat, closeFn, -1
}

// volumeFlags name a volume; its layout id is resolved through the
// master's volume record (never minted, never read from the filer).
type volumeFlags struct {
	name string
	cmd  *bCommand
}

// resolveVolumeID resolves a volume name to its layout id at the master.
// Tests replace it.
var resolveVolumeID = func(ctx context.Context, master, name string) (layout.VolumeID, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return layout.VolumeID{}, err
	}
	defer conn.Close()
	return lifecycleclient.ResolveVolume(ctx, control.NewLifecycleServiceClient(conn), name)
}

func (c *bCommand) bindVolume(v *volumeFlags, flagName, what string) {
	v.cmd = c
	c.fs.StringVar(&v.name, flagName, "", what+" name")
}

func (v volumeFlags) ref(flagName string) (chunkstore.VolumeRef, error) {
	if v.name == "" {
		return chunkstore.VolumeRef{}, errors.New("--" + flagName + " is required")
	}
	if v.cmd.master == "" {
		return chunkstore.VolumeRef{}, errors.New("--master is required (it resolves the volume's layout id)")
	}
	ctx, cancel := context.WithTimeout(v.cmd.operationContext(), v.cmd.timeout)
	defer cancel()
	id, err := resolveVolumeID(ctx, v.cmd.master, v.name)
	if err != nil {
		return chunkstore.VolumeRef{}, fmt.Errorf("resolve --%s %q at the master: %w", flagName, v.name, err)
	}
	return chunkstore.VolumeRef{Name: v.name, ID: id}, nil
}

// bCommand parses a catalog command's flags (with --chunk-filer,
// --chunk-path, the SeaweedFS TLS identity and --timeout) and opens the
// catalog.
type bCommand struct {
	parent              context.Context
	growing             bool // volume-delete bounds each sweep, not the whole growing operation
	fs                  *flag.FlagSet
	filer, base, master string
	tls                 link.TLSFiles
	timeout             time.Duration
	stdout, stderr      io.Writer
	// requireStoreSync: the command writes a named volume's objects, which
	// refuse a store rule that does not fsync.
	requireStoreSync bool
}

func newBCommand(name string, timeout time.Duration, stdout, stderr io.Writer) *bCommand {
	c := &bCommand{fs: chunkFlagSet(name, stderr), stdout: stdout, stderr: stderr}
	c.fs.StringVar(&c.filer, "chunk-filer", "", "SeaweedFS filer gRPC address host:port")
	c.fs.StringVar(&c.base, "chunk-path", defaultChunkPathCLI, "filer directory holding one directory per volume")
	chunkTLSFlags(c.fs, &c.tls)
	c.fs.DurationVar(&c.timeout, "timeout", timeout, "filer timeout")
	c.fs.StringVar(&c.master, "master", "", "blockmaster gRPC address (resolves each volume's layout id)")
	return c
}

// operationContext preserves the standalone commands' background context while
// allowing a composite read-only command to share its caller's deadline.
func (c *bCommand) operationContext() context.Context {
	if c.parent != nil {
		return c.parent
	}
	return context.Background()
}

// run parses args, resolves the refs, opens the catalog and calls do.
func (c *bCommand) run(args []string, writes bool, refs func() error, do func(context.Context, *chunkstore.BCatalog) (any, error)) int {
	name := chunkName(c.fs)
	if err := c.fs.Parse(args); err != nil {
		return chunkFail(name, c.stdout, c.stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	if err := refs(); err != nil {
		if knownChunkFailure(err) && status.Code(err) != codes.NotFound {
			return chunkResult(name, nil, err, c.stdout, c.stderr)
		}
		if status.Code(err) == codes.NotFound { // the master does not know the volume
			return chunkFail(name, c.stdout, c.stderr, chunkExitFailed, "volume_not_found", err.Error(), false)
		}
		return chunkFail(name, c.stdout, c.stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	cat, closeFn, exit := bCatalog(name, c.filer, c.tls, c.base, writes, c.requireStoreSync, c.timeout, c.stdout, c.stderr)
	if exit >= 0 {
		return exit
	}
	defer closeFn()
	ctx, cancel := context.WithCancel(c.operationContext())
	if !c.growing {
		cancel()
		ctx, cancel = context.WithTimeout(c.operationContext(), c.timeout)
	}
	defer cancel()
	v, err := do(ctx, cat)
	return chunkResult(name, v, err, c.stdout, c.stderr)
}

// SnapshotEntry is one named snapshot of a volume's HEAD.
type SnapshotEntry struct {
	Name       string   `json:"name"`
	Root       string   `json:"root"`
	Dependents []string `json:"dependents,omitempty"`
	// Gen is a named volume's snapshot's own publishing generation, the one
	// a delete by name and generation names; absent for an unnamed volume.
	Gen uint64 `json:"gen,omitempty"`
}

// chunkSnapshots lists a volume's named snapshots, in name order.
func chunkSnapshots(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("snapshots", 30*time.Second, stdout, stderr)
	var vol volumeFlags
	var prefix string
	c.bindVolume(&vol, "volume", "volume")
	c.fs.StringVar(&prefix, "prefix", "", "only names with this prefix")
	var ref chunkstore.VolumeRef
	return c.run(args, false, func() (err error) { ref, err = vol.ref("volume"); return err }, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		h, found, err := cat.ReadHead(ctx, ref)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, layout.ErrHeadAbsent
		}
		out := []SnapshotEntry{}
		for n, s := range h.Snapshots {
			if !strings.HasPrefix(n, prefix) {
				continue
			}
			e := SnapshotEntry{Name: n, Root: s.Root.String()}
			if ref.IsNamed() { // this command resolves unnamed volumes only
				e.Gen = s.Gen
			}
			for _, d := range s.Dependents {
				e.Dependents = append(e.Dependents, layout.VolumeDir(d.Target, d.TargetID))
			}
			out = append(out, e)
		}
		sort.Slice(out, func(a, b int) bool { return out[a].Name < out[b].Name })
		return out, nil
	})
}

// readClusterFormatLevel reads the cluster's format level from the master
// (a test replaces it).
var readClusterFormatLevel = clusterFormatLevel

// snapshotDeleteFormatLevel is the cluster format level a snapshot delete
// runs at: the master's answer, or 0 (v1.0 semantics, fail closed) without a
// master or when it cannot be read.
func snapshotDeleteFormatLevel(ctx context.Context, master string, stderr io.Writer) uint8 {
	if master == "" {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	level, err := readClusterFormatLevel(ctx, master)
	if err != nil {
		fmt.Fprintf(stderr, "snapshot-delete: cluster format level unavailable (%v); running at level 0\n", err)
		return 0
	}
	if level > 1 {
		level = 1
	}
	return uint8(level)
}

// newSnapshotDeleteRequestID is a fresh operation id, made once per
// invocation of snapshot-delete without --request-id.
func newSnapshotDeleteRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "cli-" + hex.EncodeToString(b[:]), nil
}

// bindSnapshotDelete binds the flags of snapshot-delete's catalog route.
func bindSnapshotDelete(c *bCommand, vol *volumeFlags, name, requestID *string, pin *uint64, noWait *bool) {
	c.bindVolume(vol, "volume", "volume")
	c.fs.StringVar(name, "name", "", "snapshot name")
	c.fs.StringVar(requestID, "request-id", "", "operation id for snapshot deletion; reuse on retry (made once per invocation when omitted)")
	c.fs.Uint64Var(pin, "gen", 0, "delete only this incarnation of the name (its publishing generation, shown as name@gen); refused if the name holds another")
	c.fs.BoolVar(noWait, "no-wait", false, "persist the delete operation without executing it; requires --request-id")
}

// snapshotDeleteAtHolder reports whether args give --status-addr, read by
// parsing them with every flag of both routes (so its spelling, one dash or
// two, with or without '=', does not matter). A parse error leaves the
// catalog route, which reports it.
func snapshotDeleteAtHolder(args []string) bool {
	c := newBCommand("snapshot-delete", 30*time.Second, io.Discard, io.Discard)
	var vol volumeFlags
	var name, requestID string
	var pin uint64
	var noWait bool
	bindSnapshotDelete(c, &vol, &name, &requestID, &pin, &noWait)
	c.fs.String("status-addr", "", "")
	c.fs.String("at", "", "")
	c.fs.SetOutput(io.Discard)
	_ = c.fs.Parse(args)
	given := false
	c.fs.Visit(func(fl *flag.Flag) { given = given || fl.Name == "status-addr" })
	return given
}

// chunkSnapshotDelete removes a named snapshot; refused while a restore
// target depends on it. The route follows the HEAD's version at any format
// level: on a version-0 HEAD it is v1.0's name-only delete, chosen before
// any operation record is written (and as retry-unsafe as in v1.0). On a
// version-1 HEAD it is an operation delete: under --request-id, or else
// under an id made once
// for this invocation and printed for resume, with the incarnation it
// captured (name@gen); --gen pins that incarnation and always takes the
// operation route. Retries inside one invocation keep its id and its
// incarnation; a new invocation resolves the name again. Every HEAD write
// runs at the cluster's level (layout.WithFormatLevel).
func chunkSnapshotDelete(args []string, stdout, stderr io.Writer) int {
	if snapshotDeleteAtHolder(args) {
		return chunkSnapshotDeleteAtHolder(args, stdout, stderr)
	}
	c := newBCommand("snapshot-delete", 30*time.Second, stdout, stderr)
	var vol volumeFlags
	var name, requestID, autoID string
	var noWait bool
	var pin uint64
	bindSnapshotDelete(c, &vol, &name, &requestID, &pin, &noWait)
	var ref chunkstore.VolumeRef
	return c.run(args, true, func() (err error) {
		// Flags after a word that is not one (or after --) are not read:
		// the request they describe is not this one. Refused before any
		// resolution or dial.
		if c.fs.NArg() != 0 {
			return fmt.Errorf("unexpected arguments %q: every flag must come before them", c.fs.Args())
		}
		if name == "" {
			return errors.New("--name is required")
		}
		if noWait && requestID == "" {
			return errors.New("--no-wait requires --request-id")
		}
		// An explicit --gen names one incarnation: 0 names none, and is
		// refused here, before any read or write (it is not "no pin").
		explicitGen := false
		c.fs.Visit(func(f *flag.Flag) { explicitGen = explicitGen || f.Name == "gen" })
		if explicitGen && pin == 0 {
			return errors.New("--gen must name a publishing generation (name@gen, >= 1)")
		}
		if requestID == "" {
			if autoID, err = newSnapshotDeleteRequestID(); err != nil {
				return err
			}
		}
		ref, err = vol.ref("volume")
		return err
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		level := snapshotDeleteFormatLevel(ctx, c.master, stderr)
		ctx = layout.WithFormatLevel(ctx, level)
		id := requestID
		if id == "" && pin == 0 {
			st, err := cat.Store(ref)
			if err != nil {
				return nil, err
			}
			h, found, err := st.ReadHead(ctx)
			if err != nil {
				return nil, err
			}
			if chunkstore.SnapshotDeleteByNameIsV10(h, found) {
				if _, err := cat.DeleteSnapshot(ctx, ref, name); err != nil {
					return nil, err
				}
				return map[string]string{"volume": ref.Dir(), "name": name, "state": "absent"}, nil
			}
		}
		if id == "" {
			id = autoID
		}
		return chunkAdmitCatalogSnapshotDelete(ctx, cat, ref, id, name, pin, noWait, stderr)
	})
}

// chunkSnapshotDeleteAtHolder sends a named volume's snapshot delete, by name
// AND generation, to the volume's holder (its status address): the entry an
// operator's request for a served named volume takes (Block 1.2).
func chunkSnapshotDeleteAtHolder(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("snapshot-delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	volume := fs.String("volume", "", "volume name")
	name := fs.String("name", "", "snapshot name")
	gen := fs.Uint64("gen", 0, "the snapshot's publishing generation (required)")
	at := fs.String("at", "", "a named volume only: the incarnation the request is aimed at, <id>,<epoch> as its process's start line prints it (\"incarnation ...\"); the holder refuses any other")
	addr := fs.String("status-addr", "", "the holder's status address")
	timeout := fs.Duration("timeout", 30*time.Second, "bound for the request")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *volume == "" || *name == "" || *addr == "" || *gen == 0 || *timeout <= 0 {
		return chunkFail("snapshot-delete", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume, --name, --gen (>= 1) and --status-addr are required", false)
	}
	// A plain POST: the route takes exactly volumeID, name and gen (the
	// shared POST helper adds timeoutMs, which this route refuses).
	data, err := json.Marshal(namedTarget(map[string]any{"volumeID": *volume, "name": *name, "gen": *gen}, *at))
	if err != nil {
		return chunkFail("snapshot-delete", stdout, stderr, chunkExitFailed, codeInternalCLI, err.Error(), false)
	}
	base := *addr
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+"/chunk/snapshot/delete", bytes.NewReader(data))
	if err != nil {
		return chunkFail("snapshot-delete", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := answer.DoHTTP(chunkHTTPClient, req, answer.Unsent)
	if err != nil {
		return chunkResult("snapshot-delete", nil, err, stdout, stderr)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode/100 != 2 {
		fmt.Fprintf(stderr, "sw-block ops chunk snapshot-delete: HTTP %d: %s\n", resp.StatusCode, strings.TrimSpace(string(out)))
		return chunkExitFailed
	}
	stdout.Write(out)
	return 0
}

// chunkShow prints a volume's VOLUME record and HEAD.
func chunkShow(args []string, stdout, stderr io.Writer) int {
	return chunkShowContext(context.Background(), args, stdout, stderr)
}

func chunkShowContext(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	c := newBCommand("show", 30*time.Second, stdout, stderr)
	c.parent = ctx
	var vol volumeFlags
	c.bindVolume(&vol, "volume", "volume")
	var ref chunkstore.VolumeRef
	return c.run(args, false, func() (err error) { ref, err = vol.ref("volume"); return err }, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		s, err := cat.Store(ref)
		if err != nil {
			return nil, err
		}
		body := struct {
			Volume *layout.Volume `json:"volume"`
			Head   *layout.Head   `json:"head"`
		}{}
		if v, ok, err := s.ReadVolumeRecord(ctx); err != nil {
			return nil, err
		} else if ok {
			body.Volume = &v
		}
		if h, ok, err := s.ReadHead(ctx); err != nil {
			return nil, err
		} else if ok {
			body.Head = &h
		}
		return body, nil
	})
}

// chunkUsage prints a volume's snapshots, dependents and the chunks its
// current image names.
func chunkUsage(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("usage", 60*time.Second, stdout, stderr)
	var vol volumeFlags
	c.bindVolume(&vol, "volume", "volume")
	var ref chunkstore.VolumeRef
	return c.run(args, false, func() (err error) { ref, err = vol.ref("volume"); return err }, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		u, err := cat.Usage(ctx, ref)
		u.MetadataGuard = ""
		return u, err
	})
}

// chunkRestore creates a restore target from a source snapshot: the
// target reads the snapshot's chunks from the source's pool until its own
// writes replace them; the snapshot cannot be deleted while it depends on
// it. The target's layout id comes from its master record.
func chunkRestore(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("restore", 6*time.Minute, stdout, stderr)
	var source, target, snapshot, requestID string
	c.fs.StringVar(&source, "source", "", "source volume name")
	c.fs.StringVar(&target, "target", "", "new volume name")
	c.fs.StringVar(&snapshot, "snapshot", "", "source snapshot name")
	c.fs.StringVar(&requestID, "request-id", "", "stable identity for retries of this restore")
	if err := c.fs.Parse(args); err != nil {
		return chunkFail("restore", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	if source == "" || target == "" || snapshot == "" || c.master == "" || source == target {
		return chunkFail("restore", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--source, --target, --snapshot and --master are required; source and target must differ", false)
	}
	if requestID == "" {
		sum := sha256.Sum256([]byte(target + "\x00" + source + "\x00" + snapshot))
		requestID = "restore-" + hex.EncodeToString(sum[:16])
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	resp, err := restoreCreateRPC(ctx, c.master, &control.CreateVolumeRequest{
		VolumeId: target, SourceVolume: source, SourceSnapshot: snapshot, CreateRequestId: requestID,
	})
	if err != nil {
		if policy, check := answer.PolicyOf(answer.EnsureEvidence(answer.PossiblyAdmitted, err), answer.Restore); check == nil {
			return chunkWriteFailureWithReason("restore", stdout, stderr, policy.Exit, policy.Code, err.Error()+"; "+policy.Cure, policy.Retryable, lifecycleclient.Reason(err))
		}
		return chunkResult("restore", nil, err, stdout, stderr)
	}
	if resp.GetVolumeId() != target || !resp.GetStoreReady() {
		return chunkFail("restore", stdout, stderr, chunkExitFailed, codeUnavailableCLI, "master did not confirm the restored target is store-ready", true)
	}
	id, err := layout.ParseVolumeID(resp.GetLayoutId())
	if err != nil {
		return chunkResult("restore", nil, err, stdout, stderr)
	}
	return chunkResult("restore", map[string]string{"source": source, "snapshot": snapshot, "target": (chunkstore.VolumeRef{Name: target, ID: id}).Dir(), "request_id": requestID}, nil, stdout, stderr)
}

// chunkRelease removes a restore target from its source snapshot's
// dependents once the target is deleted or no longer names the source's
// chunks; a target without HEAD (a restore that never finished) is
// tombstoned first so it can never be created later.
func chunkRelease(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("release", 30*time.Second, stdout, stderr)
	var src, tgt volumeFlags
	c.bindVolume(&src, "source", "source volume")
	c.bindVolume(&tgt, "target", "restore target")
	var sref, tref chunkstore.VolumeRef
	return c.run(args, true, func() (err error) {
		if sref, err = src.ref("source"); err != nil {
			return err
		}
		tref, err = tgt.ref("target")
		return err
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		if _, err := cat.ReleaseTarget(ctx, sref, tref); err != nil {
			return nil, err
		}
		return map[string]string{"source": sref.Dir(), "target": tref.Dir(), "state": "released"}, nil
	})
}

// layoutCode is the error code of a layout kernel refusal ("" for any
// other error); a lost conditional update is the one retryable code.
func layoutCode(err error) string {
	for _, c := range []struct {
		err  error
		code string
	}{
		{layout.ErrQueueFull, chunkstore.CodeQueueFull},
		{layout.ErrBusy, "layout_busy"},
		{layout.ErrNoSnapshot, "snapshot_not_found"},
		{layout.ErrSnapshotDeleteNeedsOperation, "snapshot_delete_requires_operation"},
		{layout.ErrHasDependents, "snapshot_has_dependents"},
		{layout.ErrForeignSource, "restore_source_not_own"},
		{chunkstore.ErrNamedVolume, "named_volume_unsupported"},
		{layout.ErrHeadAbsent, "volume_not_found"},
		{layout.ErrExists, "target_exists"},
		{layout.ErrVolumeDeleting, "volume_deleting"},
		{layout.ErrHolderActive, "not_admitted"},
		{layout.ErrNotAtVersion, "not_admitted"}, // a named command aimed at a version the record is not at: final
		{chunkstore.ErrNotAdmitted, "not_admitted"},
		{layout.ErrTargetLive, "target_live"},
		{layout.ErrIdentity, "identity_mismatch"},
		{layout.ErrGeometryMismatch, "geometry_mismatch"},
		{layout.ErrPrecondition, "conflict"},
		{retain.ErrInvalidPolicy, "invalid_policy"},
	} {
		if errors.Is(err, c.err) {
			return c.code
		}
	}
	return ""
}

// chunkRetain: sw-block ops chunk retain --volume v --master m
// --chunk-filer host:port [--dry-run] applies the volume's retention policy:
// it deletes the expired snapshots by the automatic snapshot delete, which
// refuses a pinned snapshot or one a restore target depends on. With
// --set-policy it stores the policy given by the --keep-* flags in the
// volume's RETENTION entry instead; a policy change applies from the next
// pass.
func chunkRetain(args []string, stdout, stderr io.Writer) int {
	c := newBCommand("retain", 5*time.Minute, stdout, stderr)
	var vol volumeFlags
	var keepYounger time.Duration
	var dryRun, setPolicy bool
	var keepNewest, keepHourly, keepDaily, keepWeekly int
	c.bindVolume(&vol, "volume", "volume")
	c.fs.BoolVar(&dryRun, "dry-run", false, "list what would be deleted; write nothing")
	c.fs.BoolVar(&setPolicy, "set-policy", false, "store the --keep-* policy on the volume instead of applying it")
	c.fs.IntVar(&keepNewest, "keep-newest", retain.DefaultKeepNewest, "with --set-policy: keep the newest N unpinned snapshots")
	c.fs.DurationVar(&keepYounger, "keep-younger", retain.DefaultKeepYounger, "with --set-policy: keep every snapshot younger than this")
	c.fs.IntVar(&keepHourly, "keep-hourly", 0, "with --set-policy: keep the newest snapshot of each of the last N hours")
	c.fs.IntVar(&keepDaily, "keep-daily", 0, "with --set-policy: keep the newest snapshot of each of the last N days")
	c.fs.IntVar(&keepWeekly, "keep-weekly", 0, "with --set-policy: keep the newest snapshot of each of the last N weeks")
	var ref chunkstore.VolumeRef
	// The start check runs only for a pass that writes.
	writes := true
	for _, a := range args {
		if a == "--dry-run" || a == "-dry-run" || a == "--dry-run=true" {
			writes = false
		}
	}
	return c.run(args, writes, func() (err error) {
		if setPolicy && dryRun {
			return errors.New("--set-policy and --dry-run do not combine")
		}
		ref, err = vol.ref("volume")
		return err
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		if setPolicy {
			p := retain.Policy{KeepNewest: keepNewest, KeepYoungerNs: int64(keepYounger), KeepHourly: keepHourly, KeepDaily: keepDaily, KeepWeekly: keepWeekly}
			if err := cat.SetRetention(ctx, ref, p); err != nil {
				return nil, err
			}
			return map[string]any{"volume": ref.Dir(), "policy": p, "policySet": true}, nil
		}
		return cat.Retain(ctx, ref, chunkRetainNow(), dryRun)
	})
}

// chunkRetainNow is the wall clock retention decides by. Tests replace it.
var chunkRetainNow = time.Now
