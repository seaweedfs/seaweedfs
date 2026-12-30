package main

// sw-block ops chunk: the walstore-chunk control plane (B9 W2 §0.1, §3).
// cut, snapshot and detach call a blockvolume's /chunk/* routes
// (--status-addr). snapshots, snapshot-delete and fork read and write the
// filer directly (--chunk-filer, --chunk-path), so they work while the
// volume is offline. Each prints the operation's JSON body on stdout. A
// failure prints the routes' error body {code,message,retryable} on stdout
// and a log line on stderr, and exits non-zero (2 for usage errors).

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

const (
	chunkExitFailed = 1
	// chunkExitFindings: the command completed and found problems (verify).
	chunkExitFindings   = 3
	defaultChunkPathCLI = "/swblock/chunks"
	chunkResponseLimit  = 64 << 20
)

// The environment variables that default the direct commands' SeaweedFS
// TLS identity (--chunk-tls-cert, --chunk-tls-key, --chunk-ca) for a
// cluster whose gRPC has TLS on: a certificate the cluster's CA signed, its
// key, and that CA. All three, or none (plaintext).
const (
	envChunkTLSCert = "SW_BLOCK_CHUNK_TLS_CERT"
	envChunkTLSKey  = "SW_BLOCK_CHUNK_TLS_KEY"
	envChunkTLSCA   = "SW_BLOCK_CHUNK_TLS_CA"
)

// chunkTLSFromEnv is the SeaweedFS TLS identity the environment names.
func chunkTLSFromEnv() link.TLSFiles {
	return link.TLSFiles{Cert: os.Getenv(envChunkTLSCert), Key: os.Getenv(envChunkTLSKey), CA: os.Getenv(envChunkTLSCA)}
}

// chunkTLSFlags registers a direct command's SeaweedFS TLS identity, by
// default the environment's.
func chunkTLSFlags(fs *flag.FlagSet, tls *link.TLSFiles) {
	*tls = chunkTLSFromEnv()
	fs.StringVar(&tls.Cert, "chunk-tls-cert", tls.Cert, "certificate (PEM) for a SeaweedFS cluster whose gRPC has TLS on (default $SW_BLOCK_CHUNK_TLS_CERT); with --chunk-tls-key and --chunk-ca")
	fs.StringVar(&tls.Key, "chunk-tls-key", tls.Key, "the key of --chunk-tls-cert (PEM; default $SW_BLOCK_CHUNK_TLS_KEY)")
	fs.StringVar(&tls.CA, "chunk-ca", tls.CA, "CA (PEM) the SeaweedFS servers' certificates must verify against (default $SW_BLOCK_CHUNK_TLS_CA)")
}

// dialChunkFiler opens the filer for the direct commands, over TLS when tls
// names files; tests replace it.
var dialChunkFiler = func(addr string, tls link.TLSFiles) (chunkstore.Filer, func() error, error) {
	if err := tls.Check(); err != nil {
		return nil, nil, fmt.Errorf("--chunk-tls-cert/--chunk-tls-key/--chunk-ca (or %s/%s/%s): %w", envChunkTLSCert, envChunkTLSKey, envChunkTLSCA, err)
	}
	c, err := chunkstore.DialSWFS(chunkstore.SWFSConfig{FilerGRPC: addr, TLS: tls})
	if err != nil {
		return nil, nil, err
	}
	return c, c.Close, nil
}

// checkSingleFiler is the start check of a command that writes chunk
// metadata: block metadata goes through exactly one filer, the
// same rule blockvolume enforces at start. Tests replace it.
var checkSingleFiler = func(ctx context.Context, f chunkstore.Filer) error {
	if s, ok := f.(*chunkstore.SWFS); ok && s != nil {
		return s.CheckSingleFiler(ctx)
	}
	return fmt.Errorf("%w: single-filer census requires a live SWFS client, got %T", chunkstore.ErrNotSingleFiler, f)
}

// refuseUnlessSingleFiler runs the start check within the command's own
// timeout (a stalled filer or master cannot hold the command longer); exit
// >= 0 means refused.
func refuseUnlessSingleFiler(name string, f chunkstore.Filer, timeout time.Duration, stdout, stderr io.Writer) int {
	return refuseUnlessSingleFilerWithin(context.Background(), name, f, timeout, stdout, stderr)
}

// refuseUnlessSingleFilerWithin is refuseUnlessSingleFiler bounded by parent
// too (a caller's whole-pass deadline or cancellation); a refusal names the
// parent's cancellation cause.
func refuseUnlessSingleFilerWithin(parent context.Context, name string, f chunkstore.Filer, timeout time.Duration, stdout, stderr io.Writer) int {
	ctx, cancel := context.WithTimeoutCause(parent, timeout, chunkstore.ErrSingleFilerWindowExpired)
	defer cancel()
	if cause := context.Cause(ctx); cause != nil {
		// No census call was started. Preserve the caller's own completion.
		// The pass's silence sentinel and the historical explicit deadline
		// signal keep their owned mappings; opaque caller causes need Err too.
		if !errors.Is(cause, errVerifyStalled) && !errors.Is(cause, context.DeadlineExceeded) {
			cause = answer.RecordContext(ctx, answer.Unsent, errors.Join(ctx.Err(), cause))
		}
		return chunkResult(name, nil, cause, stdout, stderr)
	}
	err := checkSingleFiler(ctx, f)
	if err != nil && !errors.Is(err, chunkstore.ErrSingleFilerWindowExpired) && parent.Err() != nil {
		if c := context.Cause(parent); c != nil && !errors.Is(err, c) {
			err = fmt.Errorf("%w (%w)", err, c)
		}
	}
	switch {
	case err == nil:
		return -1
	case knownChunkFailure(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errVerifyStalled):
		return chunkResult(name, nil, err, stdout, stderr)
	case errors.Is(err, chunkstore.ErrNotSingleFiler):
		return chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	default:
		return chunkFail(name, stdout, stderr, chunkExitFailed, codeUnavailableCLI, "single-filer start check: "+err.Error(), true)
	}
}

func runOpsChunk(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		return chunkFail("", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "expected cut|snapshot|snapshots|snapshot-delete|detach|attach|attach-show|show|usage|verify|volume-delete|restore|release|retain", false)
	}
	switch args[0] {
	case "cut":
		return chunkCut(args[1:], stdout, stderr)
	case "snapshot":
		return chunkSnapshot(args[1:], stdout, stderr)
	case "detach":
		return chunkDetach(args[1:], stdout, stderr)
	case "attach":
		return chunkAttach(args[1:], stdout, stderr)
	case "attach-show":
		return chunkAttachShow(args[1:], stdout, stderr)
	case "snapshots":
		return chunkSnapshots(args[1:], stdout, stderr)
	case "snapshot-delete":
		return chunkSnapshotDelete(args[1:], stdout, stderr)
	case "show":
		return chunkShow(args[1:], stdout, stderr)
	case "usage":
		return chunkUsage(args[1:], stdout, stderr)
	case "release":
		return chunkRelease(args[1:], stdout, stderr)
	case "retain":
		return chunkRetain(args[1:], stdout, stderr)
	case "verify":
		return chunkVerify(args[1:], stdout, stderr)
	case "volume-delete":
		return chunkVolumeDelete(args[1:], stdout, stderr)
	case "named-create":
		return chunkNamedCreate(args[1:], stdout, stderr)
	case "named-delete":
		return chunkNamedDelete(args[1:], stdout, stderr)
	case "named-publish":
		return chunkNamedPublish(args[1:], stdout, stderr)
	case "named-start-from":
		return chunkNamedStartFrom(args[1:], stdout, stderr)
	case "named-list":
		return chunkNamedList(args[1:], stdout, stderr)
	case "recover-plan":
		return chunkRecoverPlan(args[1:], stdout, stderr)
	case "named-images":
		return chunkNamedImages(args[1:], stdout, stderr)
	case "named-restore-show":
		return chunkNamedRestoreShow(args[1:], stdout, stderr)
	case "restore":
		return chunkRestore(args[1:], stdout, stderr)
	default:
		return chunkFail("", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, fmt.Sprintf("unknown subcommand %q", args[0]), false)
	}
}

// labelFlags collects repeated --label k=v.
type labelFlags map[string]string

func (l labelFlags) String() string { return "" }

func (l labelFlags) Set(v string) error {
	k, val, ok := strings.Cut(v, "=")
	if !ok || k == "" {
		return fmt.Errorf("label %q: want key=value", v)
	}
	l[k] = val
	return nil
}

func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func chunkFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("sw-block ops chunk "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// chunkRequestBound is the server's bound on one /chunk/* request
// (chunkstore.DefaultOpDeadline). A var only so tests can shorten it.
var chunkRequestBound = chunkstore.DefaultOpDeadline

// chunkPost sends one /chunk/* request and relays the outcome. The server
// bounds the operation by timeoutMs; the client waits a little longer.
func chunkPost(name, statusAddr, route string, timeout time.Duration, body map[string]any, stdout, stderr io.Writer, admission ...*snapshotCLIAdmission) int {
	return chunkPostUntil(name, statusAddr, route, timeout, time.Now().Add(timeout+5*time.Second), body, stdout, stderr, admission...)
}

// chunkPostUntil is chunkPost with the client's wait for the answer ending at
// waitUntil (chunkPostLoop keeps it inside the command's own --timeout).
func chunkPostUntil(name, statusAddr, route string, timeout time.Duration, waitUntil time.Time, body map[string]any, stdout, stderr io.Writer, admission ...*snapshotCLIAdmission) int {
	base := statusAddr
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	body["timeoutMs"] = timeout.Milliseconds()
	data, err := json.Marshal(body)
	if err != nil {
		return chunkFail(name, stdout, stderr, chunkExitFailed, codeInternalCLI, err.Error(), false)
	}
	ctx, cancel := context.WithDeadline(context.Background(), waitUntil)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+route, bytes.NewReader(data))
	if err != nil {
		return chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	req.Header.Set("Content-Type", "application/json")
	if len(admission) == 1 && admission[0] != nil {
		req.Header.Set("Prefer", "respond-async")
	}
	resp, err := answer.DoHTTP(chunkHTTPClient, req, answer.Unsent)
	if err != nil {
		return chunkResult(name, nil, err, stdout, stderr)
	}
	defer resp.Body.Close()
	responseFailure := func(cause error) int {
		// A 409 body can describe work after admission; status alone cannot
		// settle the original operation or authorize a new request identity.
		if resp.StatusCode == http.StatusConflict {
			if id, ok := body["requestID"].(string); ok && id != "" {
				cause = fmt.Errorf("HTTP 409 body is unusable; recover original request %s: %w", id, cause)
			} else {
				cause = fmt.Errorf("HTTP 409 body is unusable: %w", cause)
			}
		}
		if resp.StatusCode >= http.StatusBadRequest && resp.StatusCode != http.StatusConflict {
			cause = answer.HTTPStatusFailure(resp.StatusCode, cause)
		} else {
			cause = answer.Rekind(answer.Record(answer.PossiblyAdmitted, cause), answer.Connection)
		}
		return chunkResult(name, nil, cause, stdout, stderr)
	}
	out, err := io.ReadAll(io.LimitReader(resp.Body, chunkResponseLimit+1))
	if err != nil {
		return responseFailure(err)
	}
	if int64(len(out)) > chunkResponseLimit {
		// Refuse rather than relay a truncated body; the operation may have
		// happened, and its result is what would be lost.
		return responseFailure(fmt.Errorf("HTTP %d response exceeds %d bytes; not relaying a truncated body", resp.StatusCode, chunkResponseLimit))
	}
	if resp.StatusCode == http.StatusAccepted && len(admission) == 1 && admission[0] != nil {
		a := admission[0]
		if err := json.Unmarshal(out, &a.Answer); err != nil || a.Answer.ID != body["requestID"] || resp.Header.Get("Location") == "" {
			return responseFailure(fmt.Errorf("snapshot request %v: invalid operation admission; retry with the same --request-id against the original status address", body["requestID"]))
		}
		a.Raw = append([]byte(nil), out...)
		a.Location = resp.Header.Get("Location")
		a.Accepted = true
		return 0
	}
	if resp.StatusCode == http.StatusOK && len(admission) == 1 && admission[0] != nil {
		// A holder without snapshot operations predates this release: the
		// asynchronous operation replaced its synchronous answer.
		return chunkFail(name, stdout, stderr, chunkExitUnknown, "outcome_unknown", "the holder answered without a snapshot operation; upgrade it to this release, then repeat the command", false)
	}
	if resp.StatusCode == http.StatusOK {
		if err := writeAll(stdout, out); err != nil {
			fmt.Fprintf(stderr, "sw-block ops chunk %s: write the result: %v\n", name, err)
			return chunkExitFailed
		}
		return ops.VolumeStatusExitOK
	}
	var e chunkErrBody
	if json.Unmarshal(out, &e) != nil || e.Code == "" {
		return responseFailure(fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out))))
	}
	// The route's error body is already the CLI's error body: relay it.
	policy, check := answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(answer.Chunk, answer.Domain(e.Code, e.Retryable, e.Message)))
	if check != nil {
		policy, _ = answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(answer.Chunk, answer.Guard("unsupported_error_code")))
		return chunkWriteFailure(name, stdout, stderr, policy.Exit, policy.Code, check.Error()+"; "+policy.Cure, false)
	}
	fmt.Fprintf(stderr, "sw-block ops chunk %s: %s: %s\n", name, e.Code, policy.Cure)
	if err := writeAll(stdout, out); err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk %s: write the error: %v\n", name, err)
		return chunkExitFailed
	}
	return policy.Exit
}

func chunkCut(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("cut", stderr)
	var (
		volumeID, statusAddr, deadlineText string
		minLSN                             uint64
		timeout                            time.Duration
	)
	fs.StringVar(&volumeID, "volume", "", "volume id")
	fs.StringVar(&statusAddr, "status-addr", "", "blockvolume status address or URL (with --chunk-control-endpoint)")
	fs.Uint64Var(&minLSN, "min-lsn", 0, "fail unless the cut reaches this LSN")
	at := fs.String("at", "", "a named volume only: the incarnation the request is aimed at, <id>,<epoch> as its process's start line prints it (\"incarnation ...\"); the holder refuses any other")
	fs.DurationVar(&timeout, "timeout", 60*time.Second, "no-progress window for this cut; answered polls alone do not renew it")
	fs.StringVar(&deadlineText, "deadline", "", "optional absolute RFC3339 deadline")
	if err := parseChunkFlags(fs, args); err != nil {
		return chunkFail(chunkName(fs), stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	if volumeID == "" || statusAddr == "" {
		return chunkFail("cut", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume and --status-addr are required", false)
	}
	var deadline time.Time
	if deadlineText != "" {
		var err error
		deadline, err = time.Parse(time.RFC3339Nano, deadlineText)
		if err != nil || deadline.IsZero() || !time.Unix(0, deadline.UnixNano()).Equal(deadline) {
			return chunkFail("cut", stdout, stderr, 2, codeBadRequestCLI, "--deadline must be a nonzero absolute RFC3339 time representable as Unix nanoseconds", false)
		}
	}
	return chunkObserveCut(statusAddr, timeout, deadline, namedTarget(map[string]any{"volumeID": volumeID, "minLSN": minLSN}, *at), stdout, stderr)
}

func chunkSnapshot(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("snapshot", stderr)
	var (
		volumeID, statusAddr, name, requestID, consistency, class string
		expiresAtNs                                               int64
		timeout, expires                                          time.Duration
		pin                                                       bool
		noWait                                                    bool
	)
	labels := labelFlags{}
	fs.StringVar(&volumeID, "volume", "", "volume id")
	fs.StringVar(&statusAddr, "status-addr", "", "blockvolume status address or URL (with --chunk-control-endpoint)")
	fs.StringVar(&name, "name", "", "snapshot name")
	fs.StringVar(&requestID, "request-id", "", "idempotency id; generated and printed when empty (reuse it to retry)")
	at := fs.String("at", "", "a named volume only: the incarnation the request is aimed at, <id>,<epoch> as its process's start line prints it (\"incarnation ...\"); the holder refuses any other")
	fs.StringVar(&consistency, "consistency", "crash", "crash, or app when the guest was frozen by the caller")
	fs.Int64Var(&expiresAtNs, "expires-at-ns", 0, "pins the snapshot until this time (unix ns); retention expires it afterwards")
	fs.DurationVar(&expires, "expires", 0, "pins the snapshot for this long from now (sets --expires-at-ns)")
	fs.StringVar(&class, "class", "", "retention class: semantic (an automatic checkpoint, expired by the policy) or pinned (kept until deleted)")
	fs.BoolVar(&pin, "pin", false, "shorthand for --class pinned")
	fs.BoolVar(&noWait, "no-wait", false, "return the durable snapshot operation handle without observing completion")
	fs.Var(labels, "label", "key=value label (repeatable)")
	fs.DurationVar(&timeout, "timeout", 60*time.Second, "admission and individual observation request bound; asynchronous observation has no overall deadline; interrupt or --no-wait preserves the operation ID for resume")
	if err := parseChunkFlags(fs, args); err != nil {
		return chunkFail(chunkName(fs), stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	if volumeID == "" || statusAddr == "" {
		return chunkFail("snapshot", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume and --status-addr are required", false)
	}
	if err := chunkstore.ValidateNewSnapshotName(name); err != nil {
		return chunkFail("snapshot", stdout, stderr, ops.VolumeStatusExitInvalid, chunkstore.CodeInvalidName, err.Error(), false)
	}
	if pin {
		if class != "" && class != layout.ClassPinned {
			return chunkFail("snapshot", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--pin conflicts with --class "+class, false)
		}
		class = layout.ClassPinned
	}
	if expires < 0 || expires > 0 && expiresAtNs != 0 {
		return chunkFail("snapshot", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--expires must be positive and does not combine with --expires-at-ns", false)
	}
	if expires > 0 {
		expiresAtNs = time.Now().Add(expires).UnixNano()
	}
	if requestID == "" {
		requestID = newRequestID()
		fmt.Fprintf(stderr, "sw-block ops chunk snapshot: request id %s (reuse it to retry)\n", requestID)
	}
	if expires > 0 {
		// Fixed once here; a replay passes it with --expires-at-ns.
		fmt.Fprintf(stderr, "sw-block ops chunk snapshot: request id %s: this attempt's absolute expiry is %d (if this attempt's outcome is unknown, retry it with --request-id %s --expires-at-ns %d)\n", requestID, expiresAtNs, requestID, expiresAtNs)
	}
	body := map[string]any{"volumeID": volumeID, "name": name,
		"requestID": requestID, "labels": map[string]string(labels), "consistency": consistency, "expiresAtNs": expiresAtNs}
	if class != "" {
		body["class"] = class // only when set: the request otherwise keeps its spec fields
	}
	namedTarget(body, *at)
	if expires == 0 {
		return chunkObserveSnapshot(statusAddr, timeout, body, noWait, stdout, stderr)
	}
	var answer bytes.Buffer
	code := chunkObserveSnapshot(statusAddr, timeout, body, noWait, io.MultiWriter(stdout, &answer), stderr)
	snapshotRelativeConflictLine(code, answer.Bytes(), statusAddr, volumeID, name, requestID, stderr)
	return code
}

func chunkDetach(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("detach", stderr)
	var (
		volumeID, statusAddr, deadlineText string
		timeout                            time.Duration
		plain, frozen, allowOverBudget     bool
		freezeStartedAtNs                  int64
	)
	fs.StringVar(&volumeID, "volume", "", "volume id")
	fs.StringVar(&statusAddr, "status-addr", "", "blockvolume status address or URL (with --chunk-control-endpoint)")
	fs.DurationVar(&timeout, "timeout", 120*time.Second, chunkDetachTimeoutHelp)
	fs.BoolVar(&plain, "plain", false, "seal an idle volume without pre-copy; prints JSON headGen as sealed HEAD generation on stderr")
	fs.BoolVar(&frozen, "frozen", false, "not supported in this release: the server refuses a frozen detach (frozen_detach_unsupported)")
	fs.Int64Var(&freezeStartedAtNs, "freeze-started-at-ns", 0, "not supported in this release; only valid with --frozen")
	fs.BoolVar(&allowOverBudget, "allow-over-budget", false, "not supported in this release; only valid with --frozen")
	fs.StringVar(&deadlineText, "deadline", "", "with --plain: optional absolute RFC3339 deadline, the only total bound on the observed detach")
	at := fs.String("at", "", "a named volume only: the incarnation the request is aimed at, <id>,<epoch> as its process's start line prints it (\"incarnation ...\"); the holder refuses any other")
	var named namedDetachFlags
	named.register(fs)
	if err := parseChunkFlags(fs, args); err != nil {
		return chunkFail(chunkName(fs), stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	var deadline time.Time
	if deadlineText != "" {
		var err error
		deadline, err = time.Parse(time.RFC3339Nano, deadlineText)
		if err != nil || deadline.IsZero() || !time.Unix(0, deadline.UnixNano()).Equal(deadline) || !plain {
			return chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--deadline needs --plain and a nonzero absolute RFC3339 time representable as Unix nanoseconds", false)
		}
	}
	if volumeID == "" || statusAddr == "" {
		return chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume and --status-addr are required", false)
	}
	// M5 PlainStop -> Quiesce, INV-CUT-PLAIN-DETACH-001: an idle seal has
	// its own finite caller bound and cannot encode frozen policy fields.
	if plain && (timeout <= 0 || frozen || freezeStartedAtNs != 0 || allowOverBudget) {
		return chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--plain requires positive --timeout and no frozen options", false)
	}
	if (frozen && freezeStartedAtNs <= 0) || (!frozen && (freezeStartedAtNs != 0 || allowOverBudget)) {
		return chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--frozen requires --freeze-started-at-ns; --allow-over-budget requires --frozen", false)
	}
	if named.name != "" {
		if named.name != volumeID { // a named holder serves the volume by its name
			return chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume must be the --named-volume name "+named.name, false)
		}
		if frozen { // the holder refuses a frozen detach; its record is not read for one
			const msg = "frozen detach is not supported in this release; stop the guest and send a plain detach"
			policy, _ := answer.Lookup(answer.Unsent, answer.ForContract(answer.Chunk, answer.Domain("frozen_detach_unsupported", false, msg)))
			return chunkWriteFailure("detach", stdout, stderr, policy.Exit, "frozen_detach_unsupported", msg, false)
		}
		if ask, exit := namedDetachFirst(named, *at, volumeID, timeout, stdout, stderr); !ask {
			return exit
		}
	}
	body := namedTarget(map[string]any{"volumeID": volumeID}, *at)
	if plain {
		body["plain"] = true
		return chunkPlainDetachPost(statusAddr, volumeID, timeout, deadline, body, stdout, stderr)
	}
	if frozen {
		body["frozen"] = true
		body["freezeStartedAtNs"] = freezeStartedAtNs
		if allowOverBudget {
			body["allowOverBudget"] = true
		}
	}
	return chunkPostLoop("detach", statusAddr, "/chunk/detach", timeout, body, stdout, stderr)
}

// parseChunkFlags parses a chunk command's flags and refuses a word left
// after them: the parser stops at the first word that is not a flag, so the
// flags after it would be dropped in silence and the command would act on
// what was not asked (a later --chunk-path or --frozen, say). It runs before
// anything is resolved, read or sent.
func parseChunkFlags(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments %q: every flag must come before them", fs.Args())
	}
	return nil
}

// chunkResult prints v as JSON, or err as "<code>: <message>".
func chunkResult(name string, v any, err error, stdout, stderr io.Writer) int {
	if err != nil {
		contract := answer.Chunk
		if name == "verify" {
			contract = answer.ChunkVerify
		}
		policy, detail := chunkAnswerFor(err, contract)
		return chunkWriteFailure(name, stdout, stderr, policy.Exit, policy.Code, detail, policy.Retryable)
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(v); err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk %s: %v\n", name, err)
		return chunkExitFailed
	}
	if err := writeAll(stdout, buf.Bytes()); err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk %s: write the result: %v\n", name, err)
		return chunkExitFailed
	}
	return ops.VolumeStatusExitOK
}

// CLI-side error codes, the same as the routes' (B9 §2.2 and the rulings
// of 2026-11-15).
const (
	codeCanceledCLI    = "canceled"
	codeBadRequestCLI  = "bad_request"
	codeInternalCLI    = "internal"
	codeUnavailableCLI = "remote_unavailable"
	// codeDetachAbortedCLI: the holder proved the detach published nothing
	// and the volume serves again.
	codeDetachAbortedCLI = "detach_aborted"
)

type chunkErrBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
	// Reason is the master's typed refusal reason, when it gave one (for
	// example VOLUME_ID_RESERVED from a restore's create).
	Reason string `json:"reason,omitempty"`
}

// chunkFail reports a failure (B9 W2 appendix): the error body
// {code,message,retryable} on stdout, as the routes answer it, a log line on
// stderr, and the exit code. The message does not repeat the code.
func chunkFail(name string, stdout, stderr io.Writer, exit int, code, message string, retryable bool) int {
	exit = chunkErrorExit(exit, code, retryable)
	message = chunkErrorAdvice(code, retryable, message)
	return chunkWriteFailure(name, stdout, stderr, exit, code, message, retryable)
}

// chunkWriteFailure only renders an already-decided policy or server answer.
func chunkWriteFailure(name string, stdout, stderr io.Writer, exit int, code, message string, retryable bool) int {
	return chunkWriteFailureWithReason(name, stdout, stderr, exit, code, message, retryable, "")
}

// chunkWriteFailureWithReason is chunkWriteFailure with the master's typed
// reason in the body ("" leaves it out).
func chunkWriteFailureWithReason(name string, stdout, stderr io.Writer, exit int, code, message string, retryable bool, reason string) int {
	prefix := "sw-block ops chunk"
	if name != "" {
		prefix += " " + name
	}
	fmt.Fprintf(stderr, "%s: %s: %s\n", prefix, code, message)
	body, _ := json.Marshal(chunkErrBody{Code: code, Message: message, Retryable: retryable, Reason: reason})
	if err := writeAll(stdout, append(body, '\n')); err != nil {
		fmt.Fprintf(stderr, "%s: write the error: %v\n", prefix, err)
	}
	return exit
}

func chunkName(fs *flag.FlagSet) string { return strings.TrimPrefix(fs.Name(), "sw-block ops chunk ") }

// writeAll writes p and fails on a failed or short write: a lost result
// must not exit 0.
func writeAll(w io.Writer, p []byte) error {
	n, err := w.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return err
}

// CLI temporary remote failures use EX_TEMPFAIL consistently across commands.
func chunkErrorExit(exit int, code string, retryable bool) int {
	if code == codeUnavailableCLI && retryable {
		policy, _ := answer.Lookup(answer.Unsent, answer.ForContract(answer.Chunk, answer.Domain(code, retryable, "")))
		return policy.Exit
	}
	return exit
}
func chunkErrorAdvice(code string, retryable bool, message string) string {
	if code == codeUnavailableCLI && retryable {
		policy, _ := answer.Lookup(answer.Unsent, answer.ForContract(answer.Chunk, answer.Domain(code, retryable, message)))
		return policy.Cure
	}
	return message
}

// namedTarget adds a named volume's incarnation token to a request that
// changes the volume (--at; Block 1.2): only when given, so an unnamed
// volume's request is as it always was.
func namedTarget(body map[string]any, at string) map[string]any {
	if at != "" {
		body["at"] = at
	}
	return body
}
