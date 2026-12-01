package chunkstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strconv"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

var (
	ErrSnapshotOperationIntent   = errors.New("chunkstore: snapshot operation intent conflict")
	ErrSnapshotOperationOwner    = errors.New("chunkstore: snapshot operation owner or revision changed")
	ErrSnapshotOperationTerminal = errors.New("chunkstore: snapshot operation outcome is terminal")
)

// SnapshotOperation is a durable receipt, scoped to the immutable volume.
// Owner is an executor incarnation token, never a client credential. The
// transport must project the public answer rather than marshal this record.
type SnapshotOperation struct {
	Version      int             `json:"version"`
	Revision     uint64          `json:"revision"`
	VolumeID     layout.VolumeID `json:"volume_id"`
	ID           string          `json:"id"`
	Verb         string          `json:"verb"`
	Name         string          `json:"name"`
	Fingerprint  string          `json:"fingerprint"`
	Instance     string          `json:"instance"`
	Owner        string          `json:"owner"`
	State        string          `json:"state"`
	Result       json.RawMessage `json:"result,omitempty"`
	ErrorStatus  int             `json:"error_status,omitempty"`
	ErrorMessage string          `json:"error_message,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
}

const (
	snapshotOperationRevision = "swb.snapshot-operation.revision"
	snapshotOperationOwner    = "swb.snapshot-operation.owner"
	maxSnapshotOperationBytes = 8192
)

func snapshotOperationName(id, verb string) (string, error) {
	if len(id) == 0 || len(id) > 128 || (verb != "create" && verb != "delete") {
		return "", fmt.Errorf("%w: invalid operation id or verb", ErrSnapshotOperationIntent)
	}
	sum := sha256.Sum256([]byte(verb + "\x00" + id))
	return hex.EncodeToString(sum[:]), nil
}

func (op SnapshotOperation) validate() error {
	if _, err := snapshotOperationName(op.ID, op.Verb); err != nil {
		return err
	}
	fingerprint, err := hex.DecodeString(op.Fingerprint)
	if err != nil || len(fingerprint) != sha256.Size {
		return fmt.Errorf("%w: invalid fingerprint", ErrSnapshotOperationIntent)
	}
	instance, err := layout.ParseVolumeID(op.Instance)
	if err != nil || instance.IsZero() {
		return fmt.Errorf("%w: invalid operation instance", layout.ErrCorrupt)
	}
	owner, err := layout.ParseVolumeID(op.Owner)
	if err != nil || owner.IsZero() || op.VolumeID.IsZero() || op.Revision == 0 || op.Version != 1 {
		return fmt.Errorf("%w: invalid operation identity", layout.ErrCorrupt)
	}
	if err := layout.CheckSnapshot(op.Name, layout.SnapshotMeta{}); err != nil {
		return err
	}
	if len(op.Result) > 4096 || len(op.ErrorCode) > 128 || len(op.ErrorMessage) > 512 {
		return fmt.Errorf("%w: operation outcome exceeds bound", layout.ErrCorrupt)
	}
	switch op.State {
	case "accepted", "running", "stalled":
		if len(op.Result) != 0 || op.ErrorCode != "" || op.ErrorStatus != 0 || op.ErrorMessage != "" {
			return fmt.Errorf("%w: pending operation carries terminal outcome", layout.ErrCorrupt)
		}
	case "succeeded":
		if len(op.Result) == 0 || !json.Valid(op.Result) || bytes.Equal(op.Result, []byte("null")) || op.ErrorCode != "" || op.ErrorStatus != 0 || op.ErrorMessage != "" {
			return fmt.Errorf("%w: invalid success outcome", layout.ErrCorrupt)
		}
	case "refused":
		if op.ErrorCode == "" || len(op.Result) != 0 || op.ErrorStatus < 400 || op.ErrorStatus > 599 {
			return fmt.Errorf("%w: invalid refusal", layout.ErrCorrupt)
		}
	default:
		return fmt.Errorf("%w: unknown operation state", layout.ErrCorrupt)
	}
	return nil
}

func (s *LayoutStore) operationEntry(op SnapshotOperation) (*filerpb.Entry, error) {
	if op.VolumeID != s.id {
		return nil, layout.ErrIdentity
	}
	if err := op.validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxSnapshotOperationBytes {
		return nil, fmt.Errorf("%w: operation record exceeds bound", layout.ErrCorrupt)
	}
	name, err := snapshotOperationName(op.ID, op.Verb)
	if err != nil {
		return nil, err
	}
	e := layoutEntry(name, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("snapshot-operation"), layoutVolume: []byte(s.id.String()), snapshotOperationRevision: []byte(strconv.FormatUint(op.Revision, 10)), snapshotOperationOwner: []byte(op.Owner)}
	return e, nil
}

// CreateSnapshotOperation writes intent before the caller may do snapshot work.
// An exclusive create losing to the same intent returns that durable record;
// it never resets a running worker or an original terminal answer.
func (s *LayoutStore) CreateSnapshotOperation(ctx context.Context, id, verb, name, fingerprint string) (SnapshotOperation, bool, error) {
	owner, err := newSnapshotOperationToken()
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	op := SnapshotOperation{Version: 1, Revision: 1, VolumeID: s.id, ID: id, Verb: verb, Name: name, Fingerprint: fingerprint, Owner: owner, Instance: owner, State: "accepted"}
	e, err := s.operationEntry(op)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	err = s.f.CreateEntry(ctx, path.Join(s.root, "operations"), e, true)
	if err == nil {
		return op, true, nil
	}
	if !errors.Is(err, ErrExists) {
		return SnapshotOperation{}, false, remoteErr(err,"snapshot operation metadata")
	}
	old, found, err := s.ReadSnapshotOperation(ctx, id, verb)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	if !found {
		return SnapshotOperation{}, false, ErrSnapshotOperationOwner
	}
	if old.Fingerprint != fingerprint || old.Name != name {
		return SnapshotOperation{}, false, ErrSnapshotOperationIntent
	}
	return old, false, nil
}

func (s *LayoutStore) ReadSnapshotOperation(ctx context.Context, id, verb string) (SnapshotOperation, bool, error) {
	name, err := snapshotOperationName(id, verb)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	e, err := s.f.LookupEntry(ctx, path.Join(s.root, "operations"), name)
	if errors.Is(err, ErrNotFound) {
		return SnapshotOperation{}, false, nil
	}
	if err != nil {
		return SnapshotOperation{}, false, remoteErr(err,"snapshot operation metadata")
	}
	if e == nil || e.IsDirectory || len(e.Chunks) != 0 || len(e.Content) > maxSnapshotOperationBytes || string(e.Extended[layoutKind]) != "snapshot-operation" || string(e.Extended[layoutVolume]) != s.id.String() {
		return SnapshotOperation{}, false, layout.ErrCorrupt
	}
	var op SnapshotOperation
	decoder := json.NewDecoder(bytes.NewReader(e.Content))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&op); err != nil {
		return SnapshotOperation{}, false, fmt.Errorf("%w: operation decode: %v", layout.ErrCorrupt, err)
	}
	if err := op.validate(); err != nil {
		return SnapshotOperation{}, false, err
	}
	raw, err := json.Marshal(op)
	if err != nil || !bytes.Equal(raw, e.Content) || op.ID != id || op.Verb != verb || op.VolumeID != s.id || string(e.Extended[snapshotOperationRevision]) != strconv.FormatUint(op.Revision, 10) || string(e.Extended[snapshotOperationOwner]) != op.Owner {
		return SnapshotOperation{}, false, layout.ErrCorrupt
	}
	return op, true, nil
}

// AdvanceSnapshotOperation is one conditional write. A stale incarnation or
// revision cannot settle or stall a newer one. Re-admitting a stalled request
// mints a new owner; only succeeded/refused are terminal. This does not grant
// HEAD authority: the executor must still check the binding and its lease.
func (s *LayoutStore) AdvanceSnapshotOperation(ctx context.Context, expected SnapshotOperation, state string, result json.RawMessage, code string, failure ...SnapshotOperationFailure) (SnapshotOperation, error) {
	current, found, err := s.ReadSnapshotOperation(ctx, expected.ID, expected.Verb)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !found || expected.VolumeID != s.id || current.Instance != expected.Instance || current.Revision != expected.Revision || current.Owner != expected.Owner || current.Fingerprint != expected.Fingerprint {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if current.State == "succeeded" || current.State == "refused" {
		return current, ErrSnapshotOperationTerminal
	}
	if current.Revision == ^uint64(0) {
		return SnapshotOperation{}, errors.New("chunkstore: operation revision exhausted")
	}
	allowed := state == "succeeded" || state == "refused" || state == "stalled" && current.State == "running" || state == "running" && (current.State == "accepted" || current.State == "stalled" || current.State == "running")
	if !allowed {
		return SnapshotOperation{}, fmt.Errorf("chunkstore: invalid operation transition %s -> %s", current.State, state)
	}
	next := current
	next.State, next.Result, next.ErrorCode = state, append(json.RawMessage(nil), result...), code
	next.ErrorStatus, next.ErrorMessage = 0, ""
	if state == "refused" {
		next.ErrorStatus, next.ErrorMessage = 409, "snapshot operation refused"
		if len(failure) > 0 {
			next.ErrorStatus, next.ErrorMessage = failure[0].Status, failure[0].Message
		}
	}
	next.Revision++
	if (current.State == "stalled" || current.State == "running") && state == "running" {
		owner, err := newSnapshotOperationToken()
		if err != nil {
			return SnapshotOperation{}, err
		}
		next.Owner = owner
	}
	e, err := s.operationEntry(next)
	if err != nil {
		return SnapshotOperation{}, err
	}
	err = s.f.UpdateEntry(ctx, path.Join(s.root, "operations"), e, map[string][]byte{layoutVolume: []byte(s.id.String()), snapshotOperationRevision: []byte(strconv.FormatUint(current.Revision, 10)), snapshotOperationOwner: []byte(current.Owner)})
	if errors.Is(err, ErrPrecondition) || errors.Is(err, ErrNotFound) {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if err != nil {
		return SnapshotOperation{}, remoteErr(err,"snapshot operation metadata")
	}
	return next, nil
}

func newSnapshotOperationToken() (string, error) {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(token[:]), nil
}

type SnapshotOperationFailure struct {
	Status  int
	Message string
}
