package vmpair

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// The readers turn what the product prints into the decision's input. Each
// either returns a WHOLE, decoded value or an error; none returns a partly
// filled value. A caller sets the matching Read flag of Observed only when
// its reader returned no error.

// ErrNotRead is the class of every reader's refusal.
var ErrNotRead = errors.New("vmpair: not read")

// Record is the part of a named volume's record the decision reads.
type Record struct {
	ID       string
	Gen      uint64
	History  uint64
	Holder   string
	Copy     string
	Position uint64
	Root     string
}

// RecordFromShow decodes the answer of `sw-block ops chunk named-restore-show`
// for a LIVE record: the OBSERVATION before guest access, and the label of a
// restart in place (a polite stop leaves the record live). The numbers must be PRESENT in the
// answer (a missing number is not zero); id, holder, copy id and root must be
// present and not empty. Any other outcome or state is refused.
func RecordFromShow(answer []byte) (Record, error) { return recordFromShow(answer, "live") }

// SealedRecordFromShow decodes the same answer for a SEALED (detached) record:
// the label of a claim on a fresh root is read from it, after the detach confirmed. It is a
// different read from the observation, which is of a live record only.
func SealedRecordFromShow(answer []byte) (Record, error) { return recordFromShow(answer, "detached") }

func recordFromShow(answer []byte, state string) (Record, error) {
	var a struct {
		Outcome  *string `json:"outcome"`
		ID       *string `json:"id"`
		State    *string `json:"state"`
		Gen      *uint64 `json:"gen"`
		History  *uint64 `json:"history"`
		Holder   *string `json:"holder"`
		CopyID   *string `json:"copy_id"`
		Position *uint64 `json:"position"`
		Root     *string `json:"root"`
	}
	// Unmarshal takes ONE value and nothing after it: a trailing byte refuses.
	if err := json.Unmarshal(answer, &a); err != nil {
		return Record{}, fmt.Errorf("%w: the show's answer does not decode: %v", ErrNotRead, err)
	}
	if a.Outcome == nil || *a.Outcome != "SHOWN" {
		return Record{}, fmt.Errorf("%w: the show's outcome is %s, not SHOWN", ErrNotRead, quoted(a.Outcome))
	}
	if a.State == nil || *a.State != state {
		return Record{}, fmt.Errorf("%w: the record's state is %s, not %s", ErrNotRead, quoted(a.State), state)
	}
	for name, p := range map[string]*uint64{"gen": a.Gen, "history": a.History, "position": a.Position} {
		if p == nil {
			return Record{}, fmt.Errorf("%w: the show's answer has no %q", ErrNotRead, name)
		}
	}
	for name, p := range map[string]*string{"id": a.ID, "holder": a.Holder, "copy_id": a.CopyID, "root": a.Root} {
		if p == nil || *p == "" {
			return Record{}, fmt.Errorf("%w: the show's answer has no %q", ErrNotRead, name)
		}
	}
	return Record{ID: *a.ID, Gen: *a.Gen, History: *a.History, Holder: *a.Holder, Copy: *a.CopyID, Position: *a.Position, Root: *a.Root}, nil
}

// Status is the part of a volume's status the decision reads.
type Status struct {
	Attached       bool
	Fenced         bool
	FrontierKnown  bool
	HeadPosition   uint64
	RemotePosition uint64
}

// StatusOf decodes the answer of GET /status/durable?volume=<name> and returns
// the part of the ONE volume it reports. The answer must be THE REQUESTED
// VOLUME's: its outer and its inner volume name both equal name, its count is
// one and it has one entry. A clean status of another volume says nothing
// about this one. Every field the decision reads must be PRESENT in the
// answer (a missing flag is not false, a missing number is not zero).
func StatusOf(answer []byte, name string) (Status, error) {
	if name == "" {
		return Status{}, fmt.Errorf("%w: no volume name was asked for", ErrNotRead)
	}
	var a struct {
		VolumeID    *string `json:"VolumeID"`
		VolumeCount *int    `json:"VolumeCount"`
		Volumes     []struct {
			VolumeID      *string `json:"VolumeID"`
			FrontierKnown *bool   `json:"FrontierKnown"`
			HeadLSN       *uint64 `json:"HeadLSN"`
			Chunk         *struct {
				Attached  *bool   `json:"Attached"`
				Fenced    *bool   `json:"Fenced"`
				RemoteLSN *uint64 `json:"RemoteLSN"`
			} `json:"Chunk"`
		} `json:"Volumes"`
	}
	if err := json.Unmarshal(answer, &a); err != nil {
		return Status{}, fmt.Errorf("%w: the status does not decode: %v", ErrNotRead, err)
	}
	if a.VolumeID == nil || *a.VolumeID != name {
		return Status{}, fmt.Errorf("%w: the status is of volume %s, not of %q", ErrNotRead, quoted(a.VolumeID), name)
	}
	if a.VolumeCount == nil || *a.VolumeCount != 1 || len(a.Volumes) != 1 {
		return Status{}, fmt.Errorf("%w: the status counts %s volumes and lists %d, want exactly one of each", ErrNotRead, counted(a.VolumeCount), len(a.Volumes))
	}
	v := a.Volumes[0]
	switch {
	case v.VolumeID == nil || *v.VolumeID != name:
		return Status{}, fmt.Errorf("%w: the status's one entry is of volume %s, not of %q", ErrNotRead, quoted(v.VolumeID), name)
	case v.FrontierKnown == nil:
		return Status{}, fmt.Errorf("%w: the status has no FrontierKnown", ErrNotRead)
	case v.HeadLSN == nil:
		return Status{}, fmt.Errorf("%w: the status has no HeadLSN", ErrNotRead)
	case v.Chunk == nil:
		return Status{}, fmt.Errorf("%w: the status has no Chunk", ErrNotRead)
	case v.Chunk.Attached == nil:
		return Status{}, fmt.Errorf("%w: the status has no Chunk.Attached", ErrNotRead)
	case v.Chunk.Fenced == nil:
		return Status{}, fmt.Errorf("%w: the status has no Chunk.Fenced", ErrNotRead)
	case v.Chunk.RemoteLSN == nil:
		return Status{}, fmt.Errorf("%w: the status has no Chunk.RemoteLSN", ErrNotRead)
	}
	return Status{Attached: *v.Chunk.Attached, Fenced: *v.Chunk.Fenced, FrontierKnown: *v.FrontierKnown, HeadPosition: *v.HeadLSN, RemotePosition: *v.Chunk.RemoteLSN}, nil
}

// headWrite matches one ACKNOWLEDGED record write in a volume process's log
// (the product logs a write only once it was acknowledged).
var headWrite = regexp.MustCompile(`layout: HEAD write level=INFO volume="[^"]*" volume_id=(\S+) gen=(\d+)->(\d+) head_write=(\S+) session="[^"]*" epoch=\d+ holder="([^"]*)" claim="([^"]*)" `)

// ClaimFromLog finds, in the claiming process's own log, its acknowledged
// CLAIM of the volume id from the sealed generation: exactly one write with
// cause claim, of that id, from that generation to the next, by the intended
// holder. It returns the copy id that claim took. No such line, more than
// one, another holder, or an empty copy id: refused. This is where a claim's
// expectation comes from (Claimed); the record observed later is not.
func ClaimFromLog(log, id string, sealedGen uint64, holder string) (string, error) {
	var copies []string
	for line := range strings.SplitSeq(log, "\n") {
		m := headWrite.FindStringSubmatch(line)
		if m == nil || m[4] != "claim" || m[1] != id {
			continue
		}
		from, err1 := strconv.ParseUint(m[2], 10, 64)
		to, err2 := strconv.ParseUint(m[3], 10, 64)
		if err1 != nil || err2 != nil || from != sealedGen || to <= from || to-from != 1 {
			continue
		}
		if m[5] != holder {
			return "", fmt.Errorf("%w: the claim of %s from generation %d was made by %q, not by the intended holder %q", ErrNotRead, id, sealedGen, m[5], holder)
		}
		copies = append(copies, m[6])
	}
	switch {
	case len(copies) == 0:
		return "", fmt.Errorf("%w: the log holds no acknowledged claim of %s from generation %d", ErrNotRead, id, sealedGen)
	case len(copies) > 1:
		return "", fmt.Errorf("%w: the log holds %d acknowledged claims of %s from generation %d", ErrNotRead, len(copies), id, sealedGen)
	case copies[0] == "":
		return "", fmt.Errorf("%w: the claim of %s from generation %d names no copy", ErrNotRead, id, sealedGen)
	}
	return copies[0], nil
}

func quoted(p *string) string {
	if p == nil {
		return "absent"
	}
	return strconv.Quote(*p)
}

func counted(p *int) string {
	if p == nil {
		return "(no count)"
	}
	return strconv.Itoa(*p)
}
