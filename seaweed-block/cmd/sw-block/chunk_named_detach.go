package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// namedDetachFlags: a named volume's detach names the record it reads
// before it asks a process.
type namedDetachFlags struct {
	name, filer, base string
	tls               link.TLSFiles
}

func (n *namedDetachFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&n.name, "named-volume", "", "a named volume only: its name; with --at and --chunk-filer. The record is read first: Detached at the --at incarnation answers that seal again, with nothing written and no process asked")
	fs.StringVar(&n.filer, "chunk-filer", "", "with --named-volume: SeaweedFS filer gRPC address host:port")
	fs.StringVar(&n.base, "chunk-path", defaultChunkPathCLI, "with --named-volume: filer directory holding one directory per volume")
	chunkTLSFlags(fs, &n.tls)
}

// namedDetachAnswer is a repeated detach's answer: the seal the record
// already shows for this incarnation.
type namedDetachAnswer struct {
	VolumeID string `json:"volumeID"`
	Outcome  string `json:"outcome"` // ALREADY_DETACHED
	Sealed   string `json:"sealed"`
	HeadGen  uint64 `json:"headGen"`
	Epoch    uint64 `json:"headEpoch"`
}

// parseNamedEpochToken parses --at "<id>,<epoch>" as the process's start
// line prints it.
func parseNamedEpochToken(s string) (layout.VolumeID, uint64, error) {
	idText, epochText, ok := strings.Cut(s, ",")
	if !ok {
		return layout.VolumeID{}, 0, errors.New("want <id>,<epoch>")
	}
	id, err := layout.ParseVolumeID(idText)
	if err != nil {
		return layout.VolumeID{}, 0, err
	}
	epoch, err := strconv.ParseUint(epochText, 10, 64)
	if err != nil || epoch == 0 || strconv.FormatUint(epoch, 10) != epochText {
		return layout.VolumeID{}, 0, fmt.Errorf("epoch %q is not a positive number", epochText)
	}
	return id, epoch, nil
}

// namedDetachFirst reads a named volume's record before a detach asks any
// process. It writes nothing. The holder exits after its own
// detach, so a repeat finds no process; the record answers it:
//   - Detached at the token's id AND EPOCH (a detach keeps the epoch, a new
//     claim raises it): that holder's seal; done again, exit 0. A later
//     incarnation's Detached record is never reported as this token's.
//   - Live at the token's id and epoch: a running holder; ask it (ask true).
//   - anything else: a final refusal showing the record.
func namedDetachFirst(n namedDetachFlags, at, volumeID string, timeout time.Duration, stdout, stderr io.Writer) (ask bool, exit int) {
	if at == "" {
		return false, chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--named-volume needs --at <id>,<epoch>", false)
	}
	id, epoch, err := parseNamedEpochToken(at)
	if err != nil {
		return false, chunkFail("detach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--at: "+err.Error(), false)
	}
	cat, closeFn, exit := bCatalog("detach", n.filer, n.tls, n.base, false, false, timeout, stdout, stderr)
	if exit >= 0 {
		return false, exit
	}
	defer closeFn()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, h, err := cat.OpenNamed(ctx, n.name)
	if err != nil {
		return false, chunkResult("detach", nil, err, stdout, stderr)
	}
	shown := fmt.Sprintf("the record of %s shows id %s, epoch %d, generation %d, state %s", n.name, h.VolumeID, h.Epoch, h.Gen, h.State)
	if h.VolumeID == id && h.Epoch == epoch {
		switch h.State {
		case layout.StateDetached:
			return false, chunkResult("detach", namedDetachAnswer{VolumeID: volumeID, Outcome: "ALREADY_DETACHED", Sealed: id.String() + "," + strconv.FormatUint(h.Gen, 10), HeadGen: h.Gen, Epoch: h.Epoch}, nil, stdout, stderr)
		case layout.StateLive:
			return true, -1
		}
	}
	return false, chunkFail("detach", stdout, stderr, chunkExitFailed, "named_incarnation_mismatch", "refused, nothing written: --at "+at+" is not this record's incarnation, or the record is past a detach; "+shown, false)
}
