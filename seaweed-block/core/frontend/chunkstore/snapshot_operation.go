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
	"strconv"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

var (
	ErrSnapshotOperationIntent     = errors.New("chunkstore: snapshot operation intent conflict")
	ErrSnapshotOperationOwner      = errors.New("chunkstore: snapshot operation owner or revision changed")
	ErrSnapshotOperationTerminal   = errors.New("chunkstore: snapshot operation outcome is terminal")
	ErrSnapshotOperationRetired    = errors.New("chunkstore: snapshot operation retired")
	ErrSnapshotOperationIncomplete = errors.New("chunkstore: snapshot operation receipt is incomplete; retry admission with the same ID")
)

// SnapshotOperation is a durable receipt, scoped to the immutable volume.
// Owner is an executor incarnation token, never a client credential. The
// transport must project the public answer rather than marshal this record.
type SnapshotOperation struct {
	Version          int             `json:"version"`
	Revision         uint64          `json:"revision"`
	Sequence         uint64          `json:"sequence"`
	VolumeID         layout.VolumeID `json:"volume_id"`
	ID               string          `json:"id"`
	Verb             string          `json:"verb"`
	Name             string          `json:"name"`
	Fingerprint      string          `json:"fingerprint"`
	TargetGeneration *uint64         `json:"target_generation,omitempty"`
	Instance         string          `json:"instance"`
	Owner            string          `json:"owner"`
	State            string          `json:"state"`
	Result           json.RawMessage `json:"result,omitempty"`
	ErrorStatus      int             `json:"error_status,omitempty"`
	ErrorMessage     string          `json:"error_message,omitempty"`
	ErrorCode        string          `json:"error_code,omitempty"`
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
	if err != nil || owner.IsZero() || op.VolumeID.IsZero() || op.Revision == 0 || op.Sequence == 0 || op.Version != 1 {
		return fmt.Errorf("%w: invalid operation identity", layout.ErrCorrupt)
	}
	if err := layout.CheckSnapshot(op.Name, layout.SnapshotMeta{}); err != nil {
		return err
	}
	if op.Verb == "delete" {
		if op.TargetGeneration == nil || op.Fingerprint != snapshotDeleteFingerprint(op.Name, *op.TargetGeneration) {
			return fmt.Errorf("%w: delete target does not match intent", layout.ErrCorrupt)
		}
		if *op.TargetGeneration == 0 {
			switch op.State {
			case "accepted": // interrupted persistence of the initial refusal
			case "refused":
				if op.ErrorCode != "not_found" || op.ErrorStatus != 404 {
					return fmt.Errorf("%w: invalid initial-absence refusal", layout.ErrCorrupt)
				}
			default:
				return fmt.Errorf("%w: initially absent delete cannot execute", layout.ErrCorrupt)
			}
		}
	} else if op.TargetGeneration != nil {
		return fmt.Errorf("%w: create receipt carries delete target", layout.ErrCorrupt)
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
	if op.Instance != s.operationInstance(op.Sequence) {
		return nil, layout.ErrIdentity
	}
	e := layoutEntry(operationReceiptName(op.Sequence), raw)
	e.Extended = map[string][]byte{layoutKind: []byte("snapshot-operation"), layoutVolume: []byte(s.id.String()), snapshotOperationRevision: []byte(strconv.FormatUint(op.Revision, 10)), snapshotOperationOwner: []byte(op.Owner), operationSequenceAttribute: []byte(strconv.FormatUint(op.Sequence, 10))}
	return e, nil
}

// CreateSnapshotOperation writes intent before the caller may do snapshot work.
// An exclusive create losing to the same intent returns that durable record;
// it never resets a running worker or an original terminal answer.
// Delete admission uses AdmitSnapshotDeleteOperation to bind its target.
func (s *LayoutStore) CreateSnapshotOperation(ctx context.Context, id, verb, name, fingerprint string) (SnapshotOperation, bool, error) {
	if verb == "create" {
		if err := ValidateNewSnapshotName(name); err != nil {
			return SnapshotOperation{}, false, err
		}
	}
	return s.createSnapshotOperation(ctx, id, verb, name, fingerprint)
}

func (s *LayoutStore) createSnapshotOperation(ctx context.Context, id, verb, name, fingerprint string, targetGeneration ...uint64) (SnapshotOperation, bool, error) {
	key, err := operationKey(id, verb)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	fp, err := hex.DecodeString(fingerprint)
	if err != nil || len(fp) != sha256.Size {
		return SnapshotOperation{}, false, ErrSnapshotOperationIntent
	}
	intent := operationIntent(name, fingerprint)
	// Validate the entire intent before allocating durable capacity.
	if len(targetGeneration) > 1 {
		return SnapshotOperation{}, false, ErrSnapshotOperationIntent
	}
	probe := s.newOperationReceipt(operationSlot{sequence: 1, key: key, intent: intent}, id, verb, name, fingerprint, targetGeneration...)
	if _, err := s.operationEntry(probe); err != nil {
		return SnapshotOperation{}, false, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return SnapshotOperation{}, false, err
		}
		idx, err := s.readOperationIndex(ctx)
		if err != nil {
			return SnapshotOperation{}, false, err
		}
		if slot, found := idx.find(key); found {
			if slot.intent != intent {
				return SnapshotOperation{}, false, ErrSnapshotOperationIntent
			}
			op, present, err := s.readOperationReceipt(ctx, slot)
			if err != nil {
				return SnapshotOperation{}, false, err
			}
			if present {
				if op.ID != id || op.Verb != verb || op.Name != name || op.Fingerprint != fingerprint {
					return SnapshotOperation{}, false, ErrSnapshotOperationIntent
				}
				if op.State == "succeeded" || op.State == "refused" {
					if err := s.flagTerminalOperation(ctx, op); err != nil {
						return SnapshotOperation{}, false, err
					}
				}
				if err := s.checkSnapshotOperationAdmission(ctx); err != nil {
					return SnapshotOperation{}, false, err
				}
				return op, false, nil
			}
			if settled, bound, err := s.repairOperationFromBinding(ctx, slot, id, verb); err != nil || bound {
				return settled, false, err
			}
			if slot.terminal {
				return SnapshotOperation{}, false, layout.ErrCorrupt
			}
			if err := s.cleanOperationOrphans(ctx, idx); err != nil {
				return SnapshotOperation{}, false, err
			}
			op, err = s.createOperationReceipt(ctx, slot, id, verb, name, fingerprint, targetGeneration...)
			return op, false, err
		}
		var retired uint64
		if len(idx.slots) == snapshotOperationLimit {
			for i, slot := range idx.slots {
				if slot.terminal {
					retired = slot.sequence
					idx.slots = append(idx.slots[:i:i], idx.slots[i+1:]...)
					break
				}
			}
			if retired == 0 {
				// A crash can leave a persisted terminal file with a lagging flag.
				repaired := false
				for _, slot := range idx.slots {
					op, found, err := s.readOperationReceipt(ctx, slot)
					if err != nil {
						return SnapshotOperation{}, false, err
					}
					if found && (op.State == "succeeded" || op.State == "refused") {
						if err := s.flagTerminalOperation(ctx, op); err != nil && !errors.Is(err, ErrSnapshotOperationRetired) {
							return SnapshotOperation{}, false, err
						}
						repaired = true
						break
					}
				}
				if repaired {
					continue
				}
				return SnapshotOperation{}, false, &CatalogError{Code: "operation_capacity", Message: "operation records full: 4096 pending", Retryable: true}
			}
		}
		if idx.next == ^uint64(0) {
			return SnapshotOperation{}, false, errors.New("chunkstore: operation sequence exhausted")
		}
		slot := operationSlot{sequence: idx.next, key: key, intent: intent}
		idx.next++
		idx.slots = append(idx.slots, slot)
		ok, err := s.writeOperationIndex(ctx, idx.revision, idx)
		if err != nil {
			return SnapshotOperation{}, false, err
		}
		if !ok {
			continue
		}
		if retired != 0 {
			if err := s.deleteOperationReceipt(ctx, retired); err != nil {
				return SnapshotOperation{}, false, err
			}
		}
		op, err := s.createOperationReceipt(ctx, slot, id, verb, name, fingerprint, targetGeneration...)
		return op, err == nil, err
	}
}

func (s *LayoutStore) repairOperationFromBinding(ctx context.Context, slot operationSlot, id, verb string) (SnapshotOperation, bool, error) {
	if verb != "create" {
		return SnapshotOperation{}, false, nil
	}
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	if !found {
		return SnapshotOperation{}, false, layout.ErrHeadAbsent
	}
	for name, sn := range h.Snapshots {
		b := sn.Meta.Operation
		if b != nil && b.ID == id && b.Sequence == slot.sequence && b.Instance == s.operationInstance(slot.sequence) {
			op, err := s.SettleSnapshotOperationFromHead(ctx, h, name)
			return op, true, err
		}
	}
	return SnapshotOperation{}, false, nil
}

func (s *LayoutStore) ReadSnapshotOperation(ctx context.Context, id, verb string) (SnapshotOperation, bool, error) {
	key, err := operationKey(id, verb)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	idx, err := s.readOperationIndex(ctx)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	slot, found := idx.find(key)
	if !found {
		return SnapshotOperation{}, false, nil
	}
	op, found, err := s.readOperationReceipt(ctx, slot)
	if err != nil {
		return SnapshotOperation{}, false, err
	}
	if !found {
		return SnapshotOperation{}, false, ErrSnapshotOperationIncomplete
	}
	if op.ID != id || op.Verb != verb {
		return SnapshotOperation{}, false, ErrSnapshotOperationIntent
	}
	if err := s.checkSnapshotOperationAdmission(ctx); err != nil {
		return SnapshotOperation{}, false, err
	}
	return op, true, nil
}

func (s *LayoutStore) readOperationReceipt(ctx context.Context, slot operationSlot) (SnapshotOperation, bool, error) {
	e, err := s.f.LookupEntry(ctx, s.operationDirectory(), operationReceiptName(slot.sequence))
	if errors.Is(err, ErrNotFound) {
		return SnapshotOperation{}, false, nil
	}
	if err != nil {
		return SnapshotOperation{}, false, remoteErr(err, "snapshot operation metadata")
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
	key, keyErr := operationKey(op.ID, op.Verb)
	if err != nil || keyErr != nil || key != slot.key || operationIntent(op.Name, op.Fingerprint) != slot.intent || !bytes.Equal(raw, e.Content) || op.Sequence != slot.sequence || op.Instance != s.operationInstance(slot.sequence) || op.VolumeID != s.id || string(e.Extended[operationSequenceAttribute]) != strconv.FormatUint(op.Sequence, 10) || string(e.Extended[snapshotOperationRevision]) != strconv.FormatUint(op.Revision, 10) || string(e.Extended[snapshotOperationOwner]) != op.Owner || (slot.terminal && op.State != "succeeded" && op.State != "refused") {
		return SnapshotOperation{}, false, layout.ErrCorrupt
	}
	return op, true, nil
}

func (s *LayoutStore) newOperationReceipt(slot operationSlot, id, verb, name, fingerprint string, targetGeneration ...uint64) SnapshotOperation {
	instance := s.operationInstance(slot.sequence)
	op := SnapshotOperation{Version: 1, Revision: 1, Sequence: slot.sequence, VolumeID: s.id, ID: id, Verb: verb, Name: name, Fingerprint: fingerprint, Owner: instance, Instance: instance, State: "accepted"}
	if len(targetGeneration) == 1 {
		generation := targetGeneration[0]
		op.TargetGeneration = &generation
	}
	return op
}

func (s *LayoutStore) createOperationReceipt(ctx context.Context, slot operationSlot, id, verb, name, fingerprint string, targetGeneration ...uint64) (SnapshotOperation, error) {
	if operationIntent(name, fingerprint) != slot.intent {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	op := s.newOperationReceipt(slot, id, verb, name, fingerprint, targetGeneration...)
	e, err := s.operationEntry(op)
	if err != nil {
		return SnapshotOperation{}, err
	}
	err = s.f.CreateEntry(ctx, s.operationDirectory(), e, true)
	if err != nil && !errors.Is(err, ErrExists) {
		return SnapshotOperation{}, remoteErr(err, "snapshot operation metadata")
	}
	// A write can race the volume's close and its namespace sweep. Refuse the
	// admission after the write if HEAD has closed, even if INDEX was recreated.
	// This check does not drain remote writes or claim the namespace is empty.
	if err := s.checkSnapshotOperationAdmission(ctx); err != nil {
		return SnapshotOperation{}, err
	}
	// Recheck index authority after a file reply; never answer from an orphan.
	if _, err := s.issuedOperationSlot(ctx, id, verb, op.Instance, op.Sequence); err != nil {
		return SnapshotOperation{}, err
	}
	stored, found, err := s.readOperationReceipt(ctx, slot)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !found {
		return SnapshotOperation{}, ErrSnapshotOperationIncomplete
	}
	return stored, nil
}

// Snapshot metadata keeps semantic HEAD refusals distinct from an unavailable
// filer. In particular an operational lookup failure is never a final answer.
func snapshotOperationHeadError(err error) error {
	if err == nil || isKernelRefusal(err) || errors.Is(err, layout.ErrCorrupt) || errors.Is(err, layout.ErrIdentity) || errors.Is(err, layout.ErrHeadTooLarge) || errors.Is(err, ErrLegacyStore) {
		return err
	}
	return remoteErr(err, "snapshot operation HEAD")
}

// checkSnapshotOperationAdmission refuses new work after the enclosing volume
// closes. Detached volumes remain eligible for the offline catalog executor.
// Terminal receipt replay keeps its original outcome.
func (s *LayoutStore) checkSnapshotOperationAdmission(ctx context.Context) error {
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return snapshotOperationHeadError(err)
	}
	if !found {
		return layout.ErrHeadAbsent
	}
	if h.State == layout.StateDeleting || h.State == layout.StateDeleted {
		return layout.ErrVolumeDeleting
	}
	return nil
}

func (s *LayoutStore) ReadSnapshotOperationHandle(ctx context.Context, id, verb, instance string, sequence uint64) (SnapshotOperation, error) {
	slot, err := s.issuedOperationSlot(ctx, id, verb, instance, sequence)
	if err != nil {
		return SnapshotOperation{}, err
	}
	op, found, err := s.readOperationReceipt(ctx, slot)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !found {
		return SnapshotOperation{}, ErrSnapshotOperationIncomplete
	}
	if op.ID != id || op.Verb != verb {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	if err := s.checkSnapshotOperationAdmission(ctx); err != nil {
		return SnapshotOperation{}, err
	}
	return op, nil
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
	if !found || expected.VolumeID != s.id || current.Sequence != expected.Sequence || current.Instance != expected.Instance || current.Revision != expected.Revision || current.Owner != expected.Owner || current.Fingerprint != expected.Fingerprint {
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
	err = s.f.UpdateEntry(ctx, s.operationDirectory(), e, map[string][]byte{layoutVolume: []byte(s.id.String()), snapshotOperationRevision: []byte(strconv.FormatUint(current.Revision, 10)), snapshotOperationOwner: []byte(current.Owner)})
	if errors.Is(err, ErrPrecondition) || errors.Is(err, ErrNotFound) {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if err != nil {
		return SnapshotOperation{}, remoteErr(err, "snapshot operation metadata")
	}
	if state == "succeeded" || state == "refused" {
		if err := s.flagTerminalOperation(ctx, next); err != nil {
			return SnapshotOperation{}, err
		}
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
