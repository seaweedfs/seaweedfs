package chunkstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

const (
	snapshotOperationLimit     = 4096
	operationIndexHeader       = 48
	operationIndexSlotBytes    = 73
	operationIndexName         = "INDEX"
	operationSequenceAttribute = "swb.snapshot-operation.sequence"
)

type operationSlot struct {
	sequence uint64
	key      [32]byte
	intent   [32]byte
	terminal bool
}

type operationIndex struct {
	revision uint64
	next     uint64
	slots    []operationSlot // strictly increasing admission sequence
}

func operationKey(id, verb string) ([32]byte, error) {
	if _, err := snapshotOperationName(id, verb); err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256([]byte(verb + "\x00" + id)), nil
}

// Include the name even when the caller supplies an inconsistent fingerprint.
// This full commitment survives a torn admission without storing the request.
func operationIntent(name, fingerprint string) [32]byte {
	return sha256.Sum256([]byte(name + "\x00" + fingerprint))
}

func (s *LayoutStore) operationInstance(sequence uint64) string {
	var input [24]byte
	copy(input[:16], s.id[:])
	binary.BigEndian.PutUint64(input[16:], sequence)
	sum := sha256.Sum256(input[:])
	return hex.EncodeToString(sum[:16])
}

// operationDirectory is permanently tied to the full volume incarnation.
// createHead exclusively publishes generation 1; later transitions only increase
// its generation, and a deleted VolumeID is never reused. Current HEAD Gen must
// never select this directory: normal cuts and claims do not retire receipts.
func (s *LayoutStore) operationDirectory() string {
	return path.Join(s.root, "operations", s.id.String()+"-0000000000000001")
}

func operationReceiptName(sequence uint64) string { return fmt.Sprintf("op-%016x", sequence) }

func (idx operationIndex) find(key [32]byte) (operationSlot, bool) {
	for _, slot := range idx.slots {
		if slot.key == key {
			return slot, true
		}
	}
	return operationSlot{}, false
}

func (idx operationIndex) sequence(sequence uint64) (operationSlot, bool) {
	for _, slot := range idx.slots {
		if slot.sequence == sequence {
			return slot, true
		}
	}
	return operationSlot{}, false
}

func (s *LayoutStore) readOperationIndex(ctx context.Context) (operationIndex, error) {
	// Dead incarnation bytes can arrive after its GC pass. They are never
	// authority again, even when a delayed exclusive INDEX create succeeds.
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return operationIndex{}, snapshotOperationHeadError(err)
	}
	if h.State == layout.StateDeleting || h.State == layout.StateDeleted {
		return operationIndex{}, layout.ErrVolumeDeleting
	}

	e, err := s.f.LookupEntry(ctx, s.operationDirectory(), operationIndexName)
	if !found {
		// A never-created volume has no query result. Existing authority
		// without HEAD is not an empty namespace and must not be adopted.
		if errors.Is(err, ErrNotFound) {
			return operationIndex{next: 1}, nil
		}
		if err != nil {
			return operationIndex{}, remoteErr(err, "snapshot operation index")
		}
		return operationIndex{}, layout.ErrHeadAbsent
	}
	if errors.Is(err, ErrNotFound) {
		// A lost authority object cannot restart admission at sequence one
		// while receipts from the same volume incarnation still exist.
		files, listErr := s.f.ListEntries(ctx, s.operationDirectory(), "op-", "", 1)
		if listErr != nil {
			return operationIndex{}, remoteErr(listErr, "snapshot operation index evidence")
		}
		if len(files) == 0 {
			return operationIndex{next: 1}, nil
		}
		// Another executor may have created the index and its receipt after
		// our first lookup. Refuse only if the authority is still absent.
		e, err = s.f.LookupEntry(ctx, s.operationDirectory(), operationIndexName)
		if errors.Is(err, ErrNotFound) {
			return operationIndex{}, layout.ErrCorrupt
		}
	}
	if err != nil {
		return operationIndex{}, remoteErr(err, "snapshot operation index")
	}
	if e == nil || e.IsDirectory || len(e.Chunks) != 0 || len(e.Content) < operationIndexHeader || len(e.Content) > operationIndexHeader+snapshotOperationLimit*operationIndexSlotBytes ||
		string(e.Extended[layoutKind]) != "snapshot-operation-index" || string(e.Extended[layoutVolume]) != s.id.String() {
		return operationIndex{}, layout.ErrCorrupt
	}
	b := e.Content
	if string(b[:8]) != "SWBSOP01" || !bytes.Equal(b[8:24], s.id[:]) || binary.BigEndian.Uint32(b[44:48]) != 0 {
		return operationIndex{}, layout.ErrCorrupt
	}
	idx := operationIndex{revision: binary.BigEndian.Uint64(b[24:32]), next: binary.BigEndian.Uint64(b[32:40])}
	count := binary.BigEndian.Uint32(b[40:44])
	if idx.revision == 0 || idx.next == 0 || count > snapshotOperationLimit || len(b) != operationIndexHeader+int(count)*operationIndexSlotBytes || string(e.Extended[snapshotOperationRevision]) != strconv.FormatUint(idx.revision, 10) {
		return operationIndex{}, layout.ErrCorrupt
	}
	keys := make(map[[32]byte]bool, count)
	var prior uint64
	for i := range int(count) {
		p := b[operationIndexHeader+i*operationIndexSlotBytes:][:operationIndexSlotBytes]
		slot := operationSlot{sequence: binary.BigEndian.Uint64(p[:8]), terminal: p[72] == 1}
		copy(slot.key[:], p[8:40])
		copy(slot.intent[:], p[40:72])
		if slot.sequence <= prior || slot.sequence >= idx.next || p[72] > 1 || keys[slot.key] {
			return operationIndex{}, layout.ErrCorrupt
		}
		prior = slot.sequence
		keys[slot.key] = true
		idx.slots = append(idx.slots, slot)
	}
	if err := s.checkSnapshotOperationAdmission(ctx); err != nil {
		return operationIndex{}, err
	}
	return idx, nil
}

// false means a concurrent index CAS won. Operational uncertainty is never
// treated as a failed publication: the caller retries its same operation ID.
func (s *LayoutStore) writeOperationIndex(ctx context.Context, previous uint64, idx operationIndex) (bool, error) {
	if previous == 0 {
		h, found, err := s.ReadHead(ctx)
		if err != nil {
			return false, err
		}
		if !found {
			return false, layout.ErrHeadAbsent
		}
		if h.State == layout.StateDeleting || h.State == layout.StateDeleted {
			return false, layout.ErrVolumeDeleting
		}
	}
	if previous == ^uint64(0) {
		return false, errors.New("chunkstore: operation index revision exhausted")
	}
	b := make([]byte, operationIndexHeader+len(idx.slots)*operationIndexSlotBytes)
	copy(b, "SWBSOP01")
	copy(b[8:24], s.id[:])
	binary.BigEndian.PutUint64(b[24:32], previous+1)
	binary.BigEndian.PutUint64(b[32:40], idx.next)
	binary.BigEndian.PutUint32(b[40:44], uint32(len(idx.slots)))
	for i, slot := range idx.slots {
		p := b[operationIndexHeader+i*operationIndexSlotBytes:][:operationIndexSlotBytes]
		binary.BigEndian.PutUint64(p[:8], slot.sequence)
		copy(p[8:40], slot.key[:])
		copy(p[40:72], slot.intent[:])
		if slot.terminal {
			p[72] = 1
		}
	}
	e := layoutEntry(operationIndexName, b)
	e.Extended = map[string][]byte{layoutKind: []byte("snapshot-operation-index"), layoutVolume: []byte(s.id.String()), snapshotOperationRevision: []byte(strconv.FormatUint(previous+1, 10))}
	var err error
	if previous == 0 {
		err = s.f.CreateEntry(ctx, s.operationDirectory(), e, true)
	} else {
		err = s.f.UpdateEntry(ctx, s.operationDirectory(), e, map[string][]byte{layoutVolume: []byte(s.id.String()), snapshotOperationRevision: []byte(strconv.FormatUint(previous, 10))})
	}
	if errors.Is(err, ErrExists) || errors.Is(err, ErrPrecondition) {
		return false, nil
	}
	if err != nil {
		return false, remoteErr(err, "snapshot operation index")
	}
	return true, nil
}

// A flag may lag a terminal receipt, never lead it. No file update or terminal
// answer is inferred from this index write, including an uncertain answer.
func (s *LayoutStore) flagTerminalOperation(ctx context.Context, op SnapshotOperation) error {
	if op.State != "succeeded" && op.State != "refused" {
		return layout.ErrCorrupt
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		idx, err := s.readOperationIndex(ctx)
		if err != nil {
			return err
		}
		slot, found := idx.sequence(op.Sequence)
		if !found {
			return ErrSnapshotOperationRetired
		}
		key, _ := operationKey(op.ID, op.Verb)
		if slot.key != key || op.Instance != s.operationInstance(slot.sequence) {
			return ErrSnapshotOperationOwner
		}
		if slot.terminal {
			return nil
		}
		for i := range idx.slots {
			if idx.slots[i].sequence == slot.sequence {
				idx.slots[i].terminal = true
				break
			}
		}
		ok, err := s.writeOperationIndex(ctx, idx.revision, idx)
		if err != nil || ok {
			return err
		}
	}
}

func (s *LayoutStore) deleteOperationReceipt(ctx context.Context, sequence uint64) error {
	err := s.f.DeleteEntry(ctx, s.operationDirectory(), operationReceiptName(sequence), map[string][]byte{layoutVolume: []byte(s.id.String()), operationSequenceAttribute: []byte(strconv.FormatUint(sequence, 10))})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if errors.Is(err, ErrPrecondition) {
		// A second collector may have removed it. A mismatching live file is
		// refused, not unconditionally deleted.
		_, lookup := s.f.LookupEntry(ctx, s.operationDirectory(), operationReceiptName(sequence))
		if errors.Is(lookup, ErrNotFound) {
			return nil
		}
	}
	if err != nil {
		return remoteErr(err, "snapshot operation receipt cleanup")
	}
	return nil
}

// Only a torn/missing-file admission needs a sweep. An old index observation
// cannot collect newer admissions: only absent sequences BELOW its high water
// are garbage. Receipts have sequence-qualified names, so they never alias.
func (s *LayoutStore) cleanOperationOrphans(ctx context.Context, idx operationIndex) error {
	kept := make(map[uint64]bool, len(idx.slots))
	for _, slot := range idx.slots {
		kept[slot.sequence] = true
	}
	cursor := ""
	for {
		entries, err := s.f.ListEntries(ctx, s.operationDirectory(), "op-", cursor, 128)
		if err != nil {
			return remoteErr(err, "snapshot operation orphan listing")
		}
		if len(entries) == 0 {
			return nil
		}
		for _, e := range entries {
			if e == nil || e.Name <= cursor {
				return layout.ErrCorrupt
			}
			cursor = e.Name
			sequence, err := strconv.ParseUint(strings.TrimPrefix(e.Name, "op-"), 16, 64)
			if err != nil || sequence == 0 || operationReceiptName(sequence) != e.Name {
				return layout.ErrCorrupt
			}
			if sequence < idx.next && !kept[sequence] {
				if err := s.deleteOperationReceipt(ctx, sequence); err != nil {
					return err
				}
			}
		}
	}
}

// issuedOperationSlot distinguishes a retired instance from an invented handle.
func (s *LayoutStore) issuedOperationSlot(ctx context.Context, id, verb, instance string, sequence uint64) (operationSlot, error) {
	idx, err := s.readOperationIndex(ctx)
	if err != nil {
		return operationSlot{}, err
	}
	if sequence == 0 || sequence >= idx.next || instance != s.operationInstance(sequence) {
		return operationSlot{}, ErrSnapshotOperationIntent
	}
	slot, found := idx.sequence(sequence)
	if !found {
		return operationSlot{}, ErrSnapshotOperationRetired
	}
	key, err := operationKey(id, verb)
	if err != nil || key != slot.key {
		return operationSlot{}, ErrSnapshotOperationIntent
	}
	return slot, nil
}
