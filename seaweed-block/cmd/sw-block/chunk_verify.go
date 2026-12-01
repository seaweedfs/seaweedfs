package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

// chunkVerify: sw-block ops chunk verify --master master:9180 --volume v --chunk-filer host:port
// checks the volume's store read-only: VOLUME, HEAD, every root HEAD names
// (the current image and every snapshot), their segments and chunks
// (chunkstore.VerifyLayout). --orphans also reports the volume's own names
// that no reachable root names (it never deletes them). Exit 0: clean; 3:
// the pass completed with findings; 1: it could not complete (the partial
// result is printed with the reason); 2: usage.
func chunkVerify(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("verify", stderr)
	var (
		volumeID, master, filer, base, snapshot, depth string
		allSnapshots, orphans                          bool
		concurrency                                    int
		bytesPerSec                                    int64
		timeout                                        time.Duration
	)
	fs.StringVar(&volumeID, "volume", "", "volume name with --master, or an explicit <name>-<id8> store directory")
	fs.StringVar(&master, "master", "", "blockmaster gRPC address (resolves --volume name to its full layout identity)")
	fs.StringVar(&filer, "chunk-filer", "", "SeaweedFS filer gRPC address host:port")
	fs.StringVar(&base, "chunk-path", defaultChunkPathCLI, "filer directory holding one directory per volume")
	fs.StringVar(&snapshot, "snapshot", "", "unsupported: every snapshot HEAD names is always checked")
	fs.BoolVar(&allSnapshots, "all-snapshots", false, "unsupported: every snapshot HEAD names is always checked")
	fs.StringVar(&depth, "depth", "bindings", "meta or bindings: named filer entries, sizes and needle HEAD; data: and every chunk's bytes hash to its name")
	fs.BoolVar(&orphans, "orphans", false, "also report the volume's own names no reachable root names (report only)")
	fs.IntVar(&concurrency, "concurrency", 1, "unsupported: chunks are read one at a time")
	fs.Int64Var(&bytesPerSec, "bytes-per-sec", 0, "unsupported: chunk reads are not paced")
	fs.DurationVar(&timeout, "timeout", 10*time.Minute, "bound for the whole pass; required with --depth data")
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
	}
	// One bound for the whole pass, the single-filer start check included.
	// Verify writes nothing, but against a split filer view it would report
	// false findings, so it runs the check.
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	dir := volumeID
	opts := layout.VerifyOptions{Depth: d, Orphans: orphans}
	if master != "" {
		id, err := resolveVolumeID(ctx, master, volumeID)
		if err != nil {
			return verifyIncomplete(layout.VerifyResult{}, err, stdout, stderr)
		}
		dir, opts.ExpectedID = layout.VolumeDir(volumeID, id), id
	}
	f, closeFn, err := dialChunkFiler(filer)
	if err != nil {
		return usage(err.Error())
	}
	defer closeFn()
	if exit := refuseUnlessSingleFiler("verify", f, timeout, stdout, stderr); exit >= 0 {
		return exit
	}
	res, err := chunkstore.VerifyLayout(ctx, f, base, dir, opts)
	if err != nil {
		return verifyIncomplete(res, err, stdout, stderr)
	}
	if master == "" && res.Incomplete == "no VOLUME" {
		return usage("no VOLUME in the supplied directory: give --master to resolve a name, or the <name>-<id8> store directory")
	}
	out, err := verifyJSON(res)
	if err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk verify: %v\n", err)
		return chunkExitFailed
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
	body.Code, body.Message = codeInternalCLI, err.Error()
	if errors.Is(err, context.DeadlineExceeded) {
		body.Code, body.Retryable = chunkstore.CodeDeadlineExceeded, true
	}
	fmt.Fprintf(stderr, "sw-block ops chunk verify: %s: %s (incomplete)\n", body.Code, body.Message)
	chunkResult("verify", body, nil, stdout, stderr)
	return chunkExitFailed
}
