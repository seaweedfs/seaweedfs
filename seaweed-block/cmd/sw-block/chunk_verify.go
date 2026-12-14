package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// chunkVerify: sw-block ops chunk verify --master master:9180 --volume v --chunk-filer host:port
// checks the volume's store read-only: VOLUME, HEAD, every root HEAD names
// (the current image and every snapshot), their segments and chunks
// (chunkstore.VerifyLayout). --orphans also reports the volume's own names
// that no reachable root names (it never deletes them). Exit 0: clean; 3:
// the pass completed with findings. Incomplete failures retain their typed
// class and partial result: unknown/operational 1, arguments 2, integrity 4,
// auth 5, unsent/retryable remote 75, local configuration 78; never findings 3.
func chunkVerify(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("verify", stderr)
	var (
		volumeID, master, filer, base, snapshot, depth string
		allSnapshots, orphans                          bool
		concurrency                                    int
		bytesPerSec                                    int64
		timeout, deadline                              time.Duration
	)
	fs.StringVar(&volumeID, "volume", "", "volume name with --master, or an explicit <name>-<id8> store directory")
	fs.StringVar(&master, "master", "", "blockmaster gRPC address (resolves --volume name to its full layout identity)")
	fs.StringVar(&filer, "chunk-filer", "", "SeaweedFS filer gRPC address host:port")
	fs.StringVar(&base, "chunk-path", defaultChunkPathCLI, "filer directory holding one directory per volume")
	var tls link.TLSFiles
	chunkTLSFlags(fs, &tls)
	fs.StringVar(&snapshot, "snapshot", "", "unsupported: every snapshot HEAD names is always checked")
	fs.BoolVar(&allSnapshots, "all-snapshots", false, "unsupported: every snapshot HEAD names is always checked")
	fs.StringVar(&depth, "depth", "bindings", "meta or bindings: named filer entries, sizes and needle HEAD; data: and every chunk's bytes hash to its name")
	fs.BoolVar(&orphans, "orphans", false, "also report the volume's own names no reachable root names (report only)")
	fs.IntVar(&concurrency, "concurrency", 1, "unsupported: chunks are read one at a time")
	fs.Int64Var(&bytesPerSec, "bytes-per-sec", 0, "unsupported: chunk reads are not paced")
	fs.DurationVar(&timeout, "timeout", 10*time.Minute, "no-progress window: the pass fails only after this long without completing an object read; required with --depth data")
	fs.DurationVar(&deadline, "deadline", 0, "optional bound for the whole pass (0: none)")
	if err := fs.Parse(args); err != nil {
		return chunkFail(chunkName(fs), stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	timeoutSet := false
	unsupported := ""
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "snapshot", "all-snapshots", "concurrency", "bytes-per-sec":
			if unsupported == "" {
				unsupported = f.Name
			}
		}
		if f.Name == "timeout" {
			timeoutSet = true
		}
	})
	usage := func(msg string) int {
		return chunkFail("verify", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, msg, false)
	}
	d := map[string]string{"meta": layout.DepthNames, "bindings": layout.DepthNames, "data": layout.DepthFull}[depth]
	switch {
	case unsupported != "":
		return usage("--" + unsupported + " is unsupported; verify checks every named snapshot sequentially without pacing")
	case fs.NArg() != 0:
		return usage("unexpected arguments")
	case volumeID == "":
		return usage("--volume is required")
	case filer == "":
		return usage("--chunk-filer is required")
	case d == "":
		return usage(fmt.Sprintf("--depth %q: meta, bindings or data", depth))
	case d == layout.DepthFull && !timeoutSet:
		return usage("--depth data reads every chunk: give an explicit --timeout for the pass")
	case timeout <= 0:
		return usage("--timeout must be positive")
	case deadline < 0:
		return usage("--deadline must not be negative")
	}
	// The pass is bounded by progress, not by its length: it ends only when
	// no object read has completed for --timeout (each one renews the
	// window), or at the optional --deadline. Verify writes nothing, but
	// against a split filer view it would report false findings, so it runs
	// the single-filer start check, bounded by --timeout.
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	if deadline > 0 {
		var stopDeadline context.CancelFunc
		ctx, stopDeadline = context.WithTimeoutCause(ctx, deadline, fmt.Errorf("verify: --deadline %s reached: %w", deadline, context.DeadlineExceeded))
		defer stopDeadline()
	}
	progress := watchVerifyProgress(ctx, timeout, cancel)
	dir := volumeID
	opts := layout.VerifyOptions{Depth: d, Orphans: orphans, Progress: progress}
	withCause := func(err error) error {
		if ctx.Err() != nil {
			if c := context.Cause(ctx); c != nil && !errors.Is(err, c) {
				return fmt.Errorf("%w (%w)", err, c)
			}
		}
		return err
	}
	if master != "" {
		id, err := resolveVolumeID(ctx, master, volumeID)
		if err != nil {
			return verifyIncomplete(layout.VerifyResult{}, withCause(err), stdout, stderr)
		}
		dir, opts.ExpectedID = layout.VolumeDir(volumeID, id), id
	}
	f, closeFn, err := dialChunkFiler(filer, tls)
	if err != nil {
		if knownChunkFailure(err) {
			return verifyIncomplete(layout.VerifyResult{}, err, stdout, stderr)
		}
		return usage(err.Error())
	}
	defer closeFn()
	if exit := refuseUnlessSingleFilerWithin(ctx, "verify", f, timeout, stdout, stderr); exit >= 0 {
		return exit
	}
	res, err := chunkstore.VerifyLayout(ctx, f, base, dir, opts)
	if err != nil {
		return verifyIncomplete(res, withCause(err), stdout, stderr)
	}
	if !res.Complete && ctx.Err() != nil {
		// A pass ended inside a step that reports incomplete rather than an
		// error (the final HEAD confirmations): keep why it was ended.
		if c := context.Cause(ctx); c != nil {
			res.Incomplete += " (" + c.Error() + ")"
		}
	}
	if master == "" && res.Incomplete == "no VOLUME" {
		return usage("no VOLUME in the supplied directory: give --master to resolve a name, or the <name>-<id8> store directory")
	}
	out, err := verifyJSON(res)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk verify: %v\n", err)
		return chunkExitFailed
	}

	if !res.Complete {
		failure := cliJSONGuard("readout_unproven", res.Incomplete, answer.ChunkVerify, chunkExitFailed)
		if res.ConfirmationError != nil {
			selected, detail := chunkAnswerFor(withCause(res.ConfirmationError), answer.ChunkVerify)
			failure = newCLIJSONError(selected, detail, chunkExitFailed)
		}
		out, err = appendCLIJSONError(out, failure)
		if err != nil {
			fmt.Fprintf(stderr, "sw-block ops chunk verify: %v\n", err)
			return chunkExitFailed
		}
	}
	if err := writeAll(stdout, out); err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk verify: write the result: %v\n", err)
		return chunkExitFailed
	}
	if !res.Complete {
		fmt.Fprintf(stderr, "sw-block ops chunk verify: %s: incomplete: %s\n", volumeID, res.Incomplete)
		return chunkExitFailed
	}
	if len(res.Findings) != 0 {
		fmt.Fprintf(stderr, "sw-block ops chunk verify: %s: %d findings\n", volumeID, len(res.Findings))
		return chunkExitFindings
	}
	return ops.VolumeStatusExitOK
}

// errVerifyStalled is the cause of a verify pass ended by its no-progress
// window: a transient failure, answered like a deadline.
type verifyStallError struct{}

func (verifyStallError) Error() string {
	return "verify: no object read completed within the --timeout no-progress window"
}

// During startup this is an internal window, not a caller deadline.
func (verifyStallError) Is(target error) bool {
	return target == chunkstore.ErrSingleFilerWindowExpired
}

var errVerifyStalled error = verifyStallError{}

// verifyWatch is a pass's no-progress window. Renewal and expiry are decided
// under one lock on the clock's (monotonic) time: whichever of a read's
// renewal or the ticker's check comes first after the window elapsed expires
// it, so an elapsed window is never renewed.
type verifyWatch struct {
	mu      sync.Mutex
	window  time.Duration
	now     func() time.Time
	last    time.Time
	expired bool
	cancel  context.CancelCauseFunc
}

func newVerifyWatch(window time.Duration, now func() time.Time, cancel context.CancelCauseFunc) *verifyWatch {
	return &verifyWatch{window: window, now: now, last: now(), cancel: cancel}
}

// expireLocked expires the window once it has elapsed; it reports whether
// the window is expired.
func (w *verifyWatch) expireLocked() bool {
	if !w.expired && w.now().Sub(w.last) >= w.window {
		w.expired = true
	}
	return w.expired
}

// renew records a completed read, unless the window has already elapsed.
func (w *verifyWatch) renew() {
	w.mu.Lock()
	expired := w.expireLocked()
	if !expired {
		w.last = w.now()
	}
	w.mu.Unlock()
	if expired {
		w.fire()
	}
}

// check expires an elapsed window; it reports whether the window expired.
func (w *verifyWatch) check() bool {
	w.mu.Lock()
	expired := w.expireLocked()
	w.mu.Unlock()
	if expired {
		w.fire()
	}
	return expired
}

func (w *verifyWatch) fire() {
	w.cancel(fmt.Errorf("%w (%s)", errVerifyStalled, w.window))
}

// watchVerifyProgress returns the progress callback of a verify pass and
// cancels ctx (cause errVerifyStalled) once its window elapses without a
// call; the pass start counts as progress. It stops when ctx ends.
func watchVerifyProgress(ctx context.Context, window time.Duration, cancel context.CancelCauseFunc) func() {
	w := newVerifyWatch(window, time.Now, cancel)
	every := min(max(window/4, time.Millisecond), time.Second)
	go func() {
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			if w.check() {
				return
			}
		}
	}()
	return w.renew
}

// verifyJSON is the result as one JSON object whose findings array holds
// one finding per line.
func verifyJSON(res layout.VerifyResult) ([]byte, error) {
	findings := res.Findings
	res.Findings = nil
	head, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	const tail = `"Findings":null}`
	if !bytes.HasSuffix(head, []byte(tail)) {
		return nil, errors.New("verify result: unexpected field order")
	}
	var buf bytes.Buffer
	buf.Write(head[:len(head)-len(tail)])
	buf.WriteString(`"Findings":[`)
	for i, f := range findings {
		line, err := json.Marshal(f)
		if err != nil {
			return nil, err
		}
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
		buf.Write(line)
	}
	if len(findings) > 0 {
		buf.WriteByte('\n')
	}
	buf.WriteString("]}\n")
	return buf.Bytes(), nil
}

// verifyIncomplete prints the error body with the partial result under
// "verify", and fails.
func verifyIncomplete(res layout.VerifyResult, err error, stdout, stderr io.Writer) int {
	body := struct {
		chunkErrBody
		Verify layout.VerifyResult `json:"verify"`
	}{Verify: res}
	policy, detail := chunkAnswerFor(err, answer.ChunkVerify)
	body.Code, body.Message, body.Retryable = policy.Code, detail, policy.Retryable
	body.Error = newCLIJSONError(policy, detail, policy.Exit)
	fmt.Fprintf(stderr, "sw-block ops chunk verify: %s: %s (incomplete)\n", body.Code, body.Message)
	chunkResult("verify", body, nil, stdout, stderr)
	return policy.Exit
}
