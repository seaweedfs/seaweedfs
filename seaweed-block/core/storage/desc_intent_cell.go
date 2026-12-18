package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"strings"

	"github.com/seaweedfs/seaweed-block/internal/faultseam"
)

// The (D) descriptor-intent protocol, candidate B: one checksummed intent
// cell on its own page in the store file, after the WAL and the volume. Every
// descriptor publication on an enrolled store is bracketed by an intent and
// its retirement in this cell, and every open selects only the slots it
// trusts.

// cellState is how the intent cell reads: never written, unreadable, or valid.
type cellState int

const (
	cellAbsent  cellState = iota // never enrolled ("never")
	cellInvalid                  // torn / unreadable / bad checksum ("torn")
	cellValid
)

// cellRecord is the cell's schema (model Rec): the store UUID, the writer's
// boot id, a sequence number, the destination slot, the content digest, and
// whether it holds an intent or a retirement.
type cellRecord struct {
	UUID string
	Boot string
	Q    uint64
	Dst  int      // slotA / slotB
	CV   [32]byte // SHA-256 of the full 4096-byte destination slot image
	Kind string   // "intent" | "none" (retired)
}

// ErrAlreadyEnrolled: enrollment of a store whose valid slots all carry the
// cell bit; a completed enrollment is never rewritten (D2 r5).
var ErrAlreadyEnrolled = errors.New("storage: the store is already enrolled")

// errEnrollChunkUpgradeIncomplete: enrollment of a store whose chunk-state
// format-1 pair is not confirmed (a half-done format-1 upgrade: some valid
// slot carries bit0 and not every slot of a valid pair does). Finish the
// chunk-state upgrade first.
// ErrEnrollOutcomeUncertain: the enrollment failed after its first write: the
// store may be partly enrolled. It is not started; after a fresh boot the
// enrollment is run again (a valid cell of this store with a half fence is
// completed).
var ErrEnrollOutcomeUncertain = errors.New("storage: enroll: failed after its first write: the store may be partly enrolled")

var errEnrollChunkUpgradeIncomplete = errors.New("storage: enroll refused: the chunk-state format-1 upgrade is not confirmed in both slots; finish it first")

var errDescIntentEncode = errors.New("storage: the intent cell record cannot be encoded")

var (
	// ErrDescriptorNoTrustedSlot: no descriptor slot is left to select once
	// the current-boot intent's destination is excluded; the open refuses.
	ErrDescriptorNoTrustedSlot = errors.New("storage: no trusted descriptor slot: the store is not opened")
	// ErrDescriptorIntentInvalid: the intent cell is torn or unreadable; the
	// open refuses with no fallback to the slots.
	ErrDescriptorIntentInvalid = errors.New("storage: the descriptor intent cell is unreadable: the store is not opened")
	// ErrDescriptorIntentAbsent: the store has no intent cell (never
	// enrolled); the open refuses and does not create it.
	ErrDescriptorIntentAbsent = errors.New("storage: the store has no descriptor intent cell: enroll it after a fresh boot")
	// ErrDescriptorIntentLost: an ENROLLED store (its fenced pair confirmed)
	// has no intent cell, e.g. a truncated file. Cell-before-fence is broken
	// and a fresh boot cannot prove the page held no live intent, so this is
	// OPERATOR recovery, never re-enrollment.
	ErrDescriptorIntentLost = errors.New("storage: an enrolled store has lost its descriptor intent cell: operator recovery, do not re-enroll")
)

// The cell's 4096-byte layout, checked like
// a descriptor slot: everything is little-endian, reserved bytes are zero,
// and CRC32C over [0, 4092) sits at 4092.
const (
	cellMagic        = "SWBDCEL1"
	cellVersion      = 1
	cellStateIntent  = 1
	cellStateRetired = 2
	cellOffState     = 10 // u16
	cellOffDst       = 12 // u32: 0 slot A, 1 slot B
	cellOffUUID      = 16 // [16]byte, must equal the descriptor UUID
	cellOffBoot      = 32 // [16]byte, the Linux boot_id
	cellOffSeq       = 48 // u64
	cellOffCV        = 56 // [32]byte, SHA-256 of the destination slot image
	cellOffZero      = 88 // reserved zero up to the CRC
)

// encodeIntentCell encodes rec as the 4096-byte cell.
func encodeIntentCell(rec cellRecord) ([]byte, error) {
	var state uint16
	switch rec.Kind {
	case "intent":
		state = cellStateIntent
	case "none":
		state = cellStateRetired
	default:
		return nil, fmt.Errorf("%w: kind %q", errDescIntentEncode, rec.Kind)
	}
	if rec.Dst != int(slotA) && rec.Dst != int(slotB) {
		return nil, fmt.Errorf("%w: destination %d", errDescIntentEncode, rec.Dst)
	}
	uuid, err := hex.DecodeString(rec.UUID)
	if err != nil || len(uuid) != 16 {
		return nil, fmt.Errorf("%w: store UUID %q", errDescIntentEncode, rec.UUID)
	}
	boot, err := hex.DecodeString(strings.ReplaceAll(rec.Boot, "-", ""))
	if err != nil || len(boot) != 16 {
		return nil, fmt.Errorf("%w: boot id %q", errDescIntentEncode, rec.Boot)
	}
	b := make([]byte, slotSizeV3)
	copy(b, cellMagic)
	le := binary.LittleEndian
	le.PutUint16(b[8:], cellVersion)
	le.PutUint16(b[cellOffState:], state)
	le.PutUint32(b[cellOffDst:], uint32(rec.Dst))
	copy(b[cellOffUUID:], uuid)
	copy(b[cellOffBoot:], boot)
	le.PutUint64(b[cellOffSeq:], rec.Q)
	copy(b[cellOffCV:], rec.CV[:])
	le.PutUint32(b[slotCRCOffsetV3:], crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable))
	return b, nil
}

// decodeIntentCell reads a cell page for the store with storeUUID: an
// all-zero page is ABSENT; any nonzero page that fails a check is INVALID
// (never absent, never a fall-back); otherwise VALID.
func decodeIntentCell(b []byte, storeUUID [16]byte) (cellRecord, cellState, error) {
	if len(b) != slotSizeV3 {
		return cellRecord{}, cellInvalid, fmt.Errorf("%w: %d bytes", ErrDescriptorIntentInvalid, len(b))
	}
	if firstNonZero(b) < 0 {
		return cellRecord{}, cellAbsent, nil
	}
	invalid := func(why string, args ...any) (cellRecord, cellState, error) {
		return cellRecord{}, cellInvalid, fmt.Errorf("%w: "+why, append([]any{ErrDescriptorIntentInvalid}, args...)...)
	}
	le := binary.LittleEndian
	if got, want := le.Uint32(b[slotCRCOffsetV3:]), crc32.Checksum(b[:slotCRCOffsetV3], crc32cTable); got != want {
		return invalid("CRC32C %08x, want %08x", got, want)
	}
	if string(b[:8]) != cellMagic {
		return invalid("magic %q", b[:8])
	}
	if v := le.Uint16(b[8:]); v != cellVersion {
		return invalid("version %d", v)
	}
	if i := firstNonZero(b[cellOffZero:slotCRCOffsetV3]); i >= 0 {
		return invalid("reserved byte %d is nonzero", cellOffZero+i)
	}
	var rec cellRecord
	switch st := le.Uint16(b[cellOffState:]); st {
	case cellStateIntent:
		rec.Kind = "intent"
	case cellStateRetired:
		rec.Kind = "none"
	default:
		return invalid("state %d", st)
	}
	dst := le.Uint32(b[cellOffDst:])
	if dst != uint32(slotA) && dst != uint32(slotB) {
		return invalid("destination %d", dst)
	}
	if !bytes.Equal(b[cellOffUUID:cellOffUUID+16], storeUUID[:]) {
		return invalid("store UUID %x is not this store's %x", b[cellOffUUID:cellOffUUID+16], storeUUID)
	}
	rec.Dst = int(dst)
	rec.UUID = hex.EncodeToString(b[cellOffUUID : cellOffUUID+16])
	bt := hex.EncodeToString(b[cellOffBoot : cellOffBoot+16])
	rec.Boot = bt[0:8] + "-" + bt[8:12] + "-" + bt[12:16] + "-" + bt[16:20] + "-" + bt[20:32]
	rec.Q = le.Uint64(b[cellOffSeq:])
	copy(rec.CV[:], b[cellOffCV:cellOffCV+32])
	return rec, cellValid, nil
}

// chunkStateCellBit is bit1 of the slot's chunk-state field: the intent cell
// is enrolled (bit0 = chunk-state format 1, bit1 = cell).
const chunkStateCellBit = 2

// errIntentCellFactory: a store bound to a metadata factory has a metadata
// region whose size is known only to the factory (block_metadata.go:72-93);
// the cell's place cannot be proven, so it is refused (D2 r4 section 4).
var errIntentCellFactory = errors.New("storage: a store with a metadata factory has no provable intent-cell place")

// cellOffsetFor is the cell's page (D2 PLACE r4): the first page-aligned
// 4096-byte page past the store's computed size WALOffset + WALSize +
// VolumeSize (+ AppendedBytes, which is 0 without a metadata factory).
// The alignment and the page end are overflow-checked.
func cellOffsetFor(d descriptorV3) (int64, error) {
	if d.ImplVersion != walStoreImplVersion3 {
		return 0, errIntentCellFactory
	}
	end, ok := checkedAddV3(d.WALOffset, d.WALSize)
	if ok {
		end, ok = checkedAddV3(end, d.VolumeSize)
	}
	if !ok {
		return 0, fmt.Errorf("%w: the store size overflows", ErrDescriptorIntentInvalid)
	}
	aligned, ok := checkedAddV3(end, slotSizeV3-1)
	if !ok {
		return 0, fmt.Errorf("%w: the cell offset overflows", ErrDescriptorIntentInvalid)
	}
	aligned -= aligned % slotSizeV3
	if pageEnd, ok := checkedAddV3(aligned, slotSizeV3); !ok || pageEnd > math.MaxInt64 {
		return 0, fmt.Errorf("%w: the cell page overflows", ErrDescriptorIntentInvalid)
	}
	return int64(aligned), nil
}

// intentCellOffset is the cell's page in the store at path, from a valid
// descriptor slot (every valid slot carries the same geometry,
// superblock_v3.go:477-478).
var intentCellOffset = func(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var firstErr error
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		b := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(b, off); err != nil {
			firstErr = errors.Join(firstErr, err)
			continue
		}
		d, err := decodeSlotV3(b, nil)
		if err != nil {
			firstErr = errors.Join(firstErr, err)
			continue
		}
		return cellOffsetFor(d)
	}
	return 0, fmt.Errorf("storage: no valid descriptor slot to place the intent cell: %w", firstErr)
}

// cellZeroBoot in a record names an UNKNOWN origin: never written by this
// binary, never read as an earlier boot.
const cellZeroBoot = "00000000-0000-0000-0000-000000000000"

// devCellBoot is the fixed identity a cell records on a non-Linux
// development host (whose boot identity is the fixed devBootSentinel). It is
// NOT a boot identity: against a real boot id (either direction) the origin
// is unknown and a pending intent refuses. Against itself it reads every
// earlier pending intent as this boot's (only excludes more). Same-boot
// tests that run on a development host compare this sentinel with itself:
// development coverage only, proving nothing about a real suspend or reboot
// (the Linux runs, and the explicit-UUID boot tests, cover those).
const devCellBoot = "de7e1000-0000-4000-8000-000000000001"

func bootKind(b string) string {
	if b == devCellBoot {
		return "development"
	}
	return "real"
}

// cellBootIdentity is ONE verified read of the boot identity a cell records:
// this boot's canonical id (the dev identity on a development host), or an
// ErrBootIdentityUnknown error. It never yields zeros.
// bootIDRead is the boot identity source: bootIDSource, or the test seam
// faultseam.BootID when a test sets it (nil in production).
func bootIDRead() (string, error) {
	if h := faultseam.BootID; h != nil {
		return h()
	}
	return bootIDSource()
}

func cellBootIdentity() (string, error) {
	id, err := currentBootID()
	if err != nil {
		return "", err
	}
	if devBootSentinel != "" && id == devBootSentinel {
		return devCellBoot, nil
	}
	raw := strings.ReplaceAll(id, "-", "")
	if _, herr := hex.DecodeString(raw); herr != nil || len(raw) != 32 || id == cellZeroBoot {
		return "", fmt.Errorf("%w: %q is not a canonical boot id", ErrBootIdentityUnknown, id)
	}
	return id, nil
}

// storeUUIDAndCellOffset reads a valid descriptor slot of the store at path
// for its UUID and the cell's page.
func storeUUIDAndCellOffset(path string) ([16]byte, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return [16]byte{}, 0, err
	}
	defer f.Close()
	var errs error
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		b := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(b, off); err != nil {
			errs = errors.Join(errs, err)
			continue
		}
		d, err := decodeSlotV3(b, nil)
		if err != nil {
			errs = errors.Join(errs, err)
			continue
		}
		at, err := cellOffsetFor(d)
		return d.UUID, at, err
	}
	return [16]byte{}, 0, fmt.Errorf("storage: no valid descriptor slot: %w", errs)
}

// readIntentCellPage reads the cell page at off; past EOF reads as zero.
func readIntentCellPage(f io.ReaderAt, off int64) ([]byte, error) {
	page := make([]byte, slotSizeV3)
	n, err := f.ReadAt(page, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	for i := n; i < len(page); i++ {
		page[i] = 0
	}
	return page, nil
}

// Test seams over the cell: the cell's real page in the store file.
var (
	intentCellForTest = func(path string) (cellRecord, cellState, error) {
		uuid, off, err := storeUUIDAndCellOffset(path)
		if err != nil {
			return cellRecord{}, cellInvalid, err
		}
		f, err := os.Open(path)
		if err != nil {
			return cellRecord{}, cellInvalid, err
		}
		defer f.Close()
		page, err := readIntentCellPage(f, off)
		if err != nil {
			return cellRecord{}, cellInvalid, err
		}
		return decodeIntentCell(page, uuid)
	}
	writeIntentCellForTest = func(path string, rec cellRecord) error {
		uuid, off, err := storeUUIDAndCellOffset(path)
		if err != nil {
			return err
		}
		if rec.UUID == "" {
			rec.UUID = hex.EncodeToString(uuid[:])
		}
		b, err := encodeIntentCell(rec)
		if err != nil {
			return err
		}
		return writeCellPageForTest(path, off, b)
	}
	tearIntentCellForTest = func(path string) error {
		_, off, err := storeUUIDAndCellOffset(path)
		if err != nil {
			return err
		}
		return writeCellPageForTest(path, off, bytes.Repeat([]byte{0x5a}, slotSizeV3))
	}
	eraseIntentCellForTest = func(path string) error {
		_, off, err := storeUUIDAndCellOffset(path)
		if err != nil {
			return err
		}
		return writeCellPageForTest(path, off, make([]byte, slotSizeV3))
	}
	// intentCellSyncErrForTest fails the cell's sync after an intent
	// ("intent") or a retirement ("none") write, as the cell's returned error.
	intentCellSyncErrForTest func(kind string) error
)

func writeCellPageForTest(path string, off int64, b []byte) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.WriteAt(b, off); err != nil {
		return err
	}
	return f.Sync()
}

// EnrollIntentCell enrolls a PRE-(D) store, offline (D2 PLACE/FENCE r5).
// ENROLL-AFTER-FRESH-BOOT is an operator assumption (a fresh boot and no
// earlier writer in it); the code does not detect it. Under the store's
// lock it writes the cell (retired, seq 0) and syncs, then publishes the
// cell bit into BOTH slots, each publication bracketed by an intent and its
// retirement in the cell, then reads the pair and the cell back. It refuses
// a fault-marked store, a held store, an enrolled store (a completed
// enrollment is never rewritten), and a cell page holding bytes that are
// not this store's cell (unchanged). A rerun completes a crash before the
// fence (this store's cell, no slot fenced) and a half-fence.
func EnrollIntentCell(markerDir, path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := LockWALStoreFile(f); err != nil {
		return err
	}
	if err := refuseIfFaultMarked(markerDir, path, f); err != nil {
		return err
	}
	a, b := make([]byte, slotSizeV3), make([]byte, slotSizeV3)
	if _, err := f.ReadAt(a, slotAOffsetV3); err != nil {
		return err
	}
	if _, err := f.ReadAt(b, slotBOffsetV3); err != nil {
		return err
	}
	cur, curID, err := selectSlotV3(a, b, ossSlotImplAcceptor)
	if err != nil {
		return err
	}
	otherRaw := b
	if curID == slotB {
		otherRaw = a
	}
	var other *descriptorV3
	od, oerr := decodeSlotV3(otherRaw, ossSlotImplAcceptor)
	if oerr == nil && od.MigrationPhase == MigrationNormal {
		other = &od
	}
	// The enrollment state, by the open rule's slot classification (every
	// VALID slot counts, whatever its migration phase):
	//   - COMPLETE: both slots valid, normal and fenced, and the cell a valid
	//     retirement of this store: "already enrolled", no write;
	//   - STARTED (any valid slot fenced) but not complete (a slot prepared,
	//     unfenced or torn, or an intent still pending): an interrupted
	//     enrollment of this store, completed below through the same writes,
	//     provided its cell is valid and a pending intent is of an earlier
	//     boot; an absent or invalid cell, or an intent of this boot or of an
	//     unknown boot, refuses untouched;
	//   - NOT STARTED (no slot fenced): enrolled below (a non-zero cell page
	//     must be this store's).
	curFenced := cur.ChunkStateFormat&chunkStateCellBit != 0
	peerFenced := oerr == nil && od.ChunkStateFormat&chunkStateCellBit != 0
	if curFenced || peerFenced {
		off, err := cellOffsetFor(cur)
		if err != nil {
			return err
		}
		page, err := readIntentCellPage(f, off)
		if err != nil {
			return fmt.Errorf("storage: enroll: read the intent-cell page: %w", err)
		}
		rec, st, err := decodeIntentCell(page, cur.UUID)
		if st != cellValid {
			return fmt.Errorf("%w: a slot is fenced but the intent cell at %d is absent or invalid (%v): operator recovery, not enrollment; nothing changed", ErrDescriptorIntentInvalid, off, err)
		}
		if rec.Kind == "intent" {
			boot, bootErr := cellBootIdentity()
			thisBoot, err := pendingIntentOfThisBoot(rec, boot, bootErr)
			if err != nil {
				return fmt.Errorf("storage: enroll: %w; nothing changed", err)
			}
			if thisBoot {
				return fmt.Errorf("%w: an intent of this boot is pending in the cell (a writer of this boot); reboot first; nothing changed", ErrDescriptorIntentInvalid)
			}
		} else if curFenced && peerFenced && other != nil {
			return ErrAlreadyEnrolled
		}
	}
	if chunkStateChunk(cur.ChunkStateFormat) || (other != nil && chunkStateChunk(other.ChunkStateFormat)) {
		if other == nil || !chunkStateChunk(cur.ChunkStateFormat) || !chunkStateChunk(other.ChunkStateFormat) {
			return errEnrollChunkUpgradeIncomplete
		}
	}
	off, err := cellOffsetFor(cur)
	if err != nil {
		return err
	}
	page, err := readIntentCellPage(f, off)
	if err != nil {
		return fmt.Errorf("storage: enroll: read the intent-cell page: %w", err)
	}
	if firstNonZero(page) >= 0 && !(string(page[:8]) == cellMagic && bytes.Equal(page[cellOffUUID:cellOffUUID+16], cur.UUID[:])) {
		return fmt.Errorf("%w: the intent-cell page at %d holds bytes that are not this store's cell: not enrolled, nothing changed", ErrDescriptorIntentInvalid, off)
	}
	boot, err := cellBootIdentity()
	if err != nil {
		return fmt.Errorf("storage: enroll: %w", err)
	}
	uuid := hex.EncodeToString(cur.UUID[:])
	writeCell := func(rec cellRecord) error {
		rec.UUID, rec.Boot = uuid, boot
		cb, err := encodeIntentCell(rec)
		if err != nil {
			return err
		}
		if _, err := f.WriteAt(cb, off); err != nil {
			return fmt.Errorf("storage: enroll: write the intent cell: %w", err)
		}
		if err := f.Sync(); err != nil {
			return fmt.Errorf("storage: enroll: sync the intent cell: %w", err)
		}
		return nil
	}
	if err := enrollWrites(f, off, cur, curID, writeCell); err != nil {
		return fmt.Errorf("%w: %w", ErrEnrollOutcomeUncertain, err)
	}
	return nil
}

// enrollWrites is the enrollment from its first write on: the initial cell,
// the fenced pair (two publications, each bracketed in the cell), and the
// read-back of the pair and the retired cell. Any failure here may leave the
// store partly enrolled.
func enrollWrites(f *os.File, off int64, cur descriptorV3, curID slotIDV3, writeCell func(cellRecord) error) error {
	step := func(name string) error {
		if h := faultseam.EnrollStep; h != nil { // a test seam; nil in production
			return h(name)
		}
		return nil
	}
	if err := writeCell(cellRecord{Kind: "none", Dst: int(curID)}); err != nil {
		return err
	}
	if err := step("cell-written"); err != nil {
		return err
	}
	// The fenced pair: two publications, each bracketed in the cell.
	seq := uint64(0)
	for range 2 {
		next := cur
		next.ChunkStateFormat |= chunkStateCellBit
		if err := mergeDescriptorV3(&cur, &next); err != nil {
			return err
		}
		gen, err := nextSlotGenV3(cur.SlotGen)
		if err != nil {
			return err
		}
		next.SlotGen, next.MigrationPhase = gen, MigrationNormal
		if err := next.validate(ossSlotImplAcceptor); err != nil {
			return err
		}
		target, toff := slotB, int64(slotBOffsetV3)
		if curID == slotB {
			target, toff = slotA, slotAOffsetV3
		}
		buf := next.encode()
		if err := writeCell(cellRecord{Kind: "intent", Dst: int(target), Q: seq + 1, CV: sha256.Sum256(buf)}); err != nil {
			return err
		}
		if _, err := f.WriteAt(buf, toff); err != nil {
			return fmt.Errorf("storage: enroll: write slot %d: %w", target, err)
		}
		if err := f.Sync(); err != nil {
			return fmt.Errorf("storage: enroll: sync slot %d: %w", target, err)
		}
		if seq == 2 {
			// The second slot is written, its intent not yet retired.
			if err := step("slot-2-written"); err != nil {
				return err
			}
		}
		if err := writeCell(cellRecord{Kind: "none", Dst: int(target), Q: seq + 2}); err != nil {
			return err
		}
		seq += 2
		cur, curID = next, target
		if seq == 2 {
			if err := step("published-1"); err != nil {
				return err
			}
		}
	}
	// Confirm the pair and the cell from the file.
	for _, o := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(raw, o); err != nil {
			return err
		}
		d, err := decodeSlotV3(raw, ossSlotImplAcceptor)
		if err != nil || d.ChunkStateFormat&chunkStateCellBit == 0 || d.UUID != cur.UUID {
			return fmt.Errorf("%w: the slot at %d does not read back fenced (%v)", ErrDescriptorIntentInvalid, o, err)
		}
	}
	page, err := readIntentCellPage(f, off)
	if err != nil {
		return err
	}
	if rec, st, err := decodeIntentCell(page, cur.UUID); st != cellValid || rec.Kind != "none" {
		return fmt.Errorf("%w: the cell does not read back retired (%v)", ErrDescriptorIntentInvalid, err)
	}
	return nil
}

// descIOEventForTest sees the descriptor publisher's I/O in order: "slot-write"
// (with the slot), "slot-sync", and "ack" when a Sync returns success; the
// cell events come with the cell: "cell-write-intent" (with the destination),
// "cell-write-none", "cell-sync".
var descIOEventForTest func(ev string, slot int)

// createIntentCell writes a new store's retired cell (seq 0) on its fd and
// syncs it (the size change included). The page must be past EOF or zero.
func createIntentCell(fd *os.File, d descriptorV3, boot string) error {
	off, err := cellOffsetFor(d)
	if err != nil {
		return err
	}
	page := make([]byte, slotSizeV3)
	if n, err := fd.ReadAt(page, off); err != nil && !(errors.Is(err, io.EOF) && firstNonZero(page[:n]) < 0) {
		return fmt.Errorf("storage: create: read the intent-cell page: %w", err)
	}
	if firstNonZero(page) >= 0 {
		return fmt.Errorf("%w: a new store's intent-cell page at %d is not empty", ErrDescriptorIntentInvalid, off)
	}
	if boot == "" || boot == cellZeroBoot {
		return fmt.Errorf("storage: create: %w: no verified boot identity", ErrBootIdentityUnknown)
	}
	b, err := encodeIntentCell(cellRecord{UUID: hex.EncodeToString(d.UUID[:]), Boot: boot, Dst: int(slotA), Kind: "none"})
	if err != nil {
		return err
	}
	if _, err := fd.WriteAt(b, off); err != nil {
		return fmt.Errorf("storage: create: write the intent cell: %w", err)
	}
	if err := fd.Sync(); err != nil {
		return fmt.Errorf("storage: create: sync the intent cell: %w", err)
	}
	return nil
}

// intentCellOpenRule is the (D) open rule (candidate B; D2
// PLACE/FENCE r5), applied to the selected slot d (id) and the other valid
// slot, before any replay:
//   - enrolled = at least one valid slot, and EVERY valid slot carries the
//     cell bit. No valid slot with the bit: not enrolled. Valid slots that
//     disagree: a half-fence, enrollment incomplete. Both refuse with
//     ErrDescriptorIntentAbsent (re-enroll offline after a fresh boot).
//   - enrolled: the cell is read once. ABSENT refuses for the operator
//     (cell-before-fence was broken). INVALID refuses and changes nothing.
//     A VALID retirement excludes nothing.
//   - a VALID intent of THIS boot excludes the slot it names (Untrusted): if
//     that is the selected slot, the other valid slot is selected instead,
//     and with none left the open refuses (ErrDescriptorNoTrustedSlot). The
//     excluded slot is dropped as untrusted, so the next head publication
//     rewrites it through a fresh intent (HeadTarget = Other(l)).
//   - a VALID intent with an UNKNOWN boot refuses (ErrBootIdentityUnknown,
//     never read as an earlier boot). An earlier boot's intent excludes
//     nothing.
//
// pendingDst names the destination of a pending intent of THIS boot: its destination is
// uncertain until the head publication into it completes through the
// bracket, so the open admits no writes until then (nothing is
// admitted while the head is pending).
// pendingIntentOfThisBoot classifies a pending intent's boot against this
// boot's verified read (boot, bootErr): of this boot, of an earlier boot, or
// refused (this boot unknown, a zero boot id, or mixed development/real
// provenance, which never compare). The serving open and the offline
// enrollment both classify through it.
func pendingIntentOfThisBoot(rec cellRecord, boot string, bootErr error) (bool, error) {
	if bootErr != nil {
		return false, fmt.Errorf("%w: an intent is pending and this boot is unknown: %v", ErrBootIdentityUnknown, bootErr)
	}
	if rec.Boot == cellZeroBoot {
		return false, fmt.Errorf("%w: a pending intent of unknown origin (zero boot id): never read as an earlier boot", ErrBootIdentityUnknown)
	}
	// Mixed provenance: the fixed development
	// identity and a real boot id are not comparable, so neither proves the
	// other is an earlier boot. Refuse; only same-kind identities compare.
	if (rec.Boot == devCellBoot) != (boot == devCellBoot) {
		return false, fmt.Errorf("%w: a pending intent recorded under a %s boot identity, read under a %s one: not comparable", ErrBootIdentityUnknown, bootKind(rec.Boot), bootKind(boot))
	}
	return rec.Boot == boot, nil
}

// slotFenced reports whether raw is a VALID descriptor slot (any migration
// phase) carrying the cell bit. A slot that does not decode reports false:
// its bit is unknown and is ignored.
func slotFenced(raw []byte, accept slotImplAcceptor) bool {
	d, err := decodeSlotV3(raw, accept)
	return err == nil && d.ChunkStateFormat&chunkStateCellBit != 0
}

// peerFenced is slotFenced of the selected slot's peer, whatever its
// migration phase (the never-enrolled rule counts every VALID slot).
func intentCellOpenRule(f io.ReaderAt, d descriptorV3, id slotIDV3, other *descriptorV3, peerFenced bool, boot string, bootErr error) (descriptorV3, slotIDV3, *descriptorV3, *slotIDV3, error) {
	fenced := d.ChunkStateFormat&chunkStateCellBit != 0
	if other != nil && (other.ChunkStateFormat&chunkStateCellBit != 0) != fenced {
		return d, id, other, nil, fmt.Errorf("%w: enrollment incomplete (the descriptor slots disagree on the cell bit): re-enroll after a fresh boot", ErrDescriptorIntentAbsent)
	}
	if !fenced && peerFenced {
		return d, id, other, nil, fmt.Errorf("%w: enrollment incomplete (a valid peer slot carries the cell bit)", ErrDescriptorIntentAbsent)
	}
	if !fenced {
		// A NEVER-enrolled store (created before the intent cell existed: no
		// cell bit in either slot, and a cell page that is all zero or past
		// EOF) opens as it did before, without the cell's protection: an
		// upgrade must not make an existing volume unopenable. Any cell
		// bytes on an un-fenced store mean an enrollment was started (it
		// writes the cell before the fence), which still refuses.
		off, err := cellOffsetFor(d)
		if err != nil {
			return d, id, other, nil, fmt.Errorf("%w: the store is not enrolled: %v", ErrDescriptorIntentAbsent, err)
		}
		page, err := readIntentCellPage(f, off)
		if err != nil {
			return d, id, other, nil, fmt.Errorf("storage: read the intent cell: %w", err)
		}
		if firstNonZero(page) < 0 {
			return d, id, other, nil, nil
		}
		return d, id, other, nil, fmt.Errorf("%w: an enrollment was started and not completed (the cell page is written, no slot is fenced): finish it with the offline enrollment", ErrDescriptorIntentAbsent)
	}
	off, err := cellOffsetFor(d)
	if err != nil {
		return d, id, other, nil, err
	}
	page, err := readIntentCellPage(f, off)
	if err != nil {
		return d, id, other, nil, fmt.Errorf("storage: read the intent cell: %w", err)
	}
	rec, st, err := decodeIntentCell(page, d.UUID)
	switch st {
	case cellAbsent:
		return d, id, other, nil, fmt.Errorf("%w: the cell page reads as zero", ErrDescriptorIntentLost)
	case cellInvalid:
		return d, id, other, nil, err
	}
	if rec.Kind != "intent" {
		return d, id, other, nil, nil
	}
	thisBoot, err := pendingIntentOfThisBoot(rec, boot, bootErr)
	if err != nil {
		return d, id, other, nil, err
	}
	if !thisBoot {
		return d, id, other, nil, nil // an earlier boot's intent excludes nothing
	}
	dst := slotIDV3(rec.Dst)
	if rec.Dst != int(id) {
		if other != nil {
			return d, id, nil, &dst, nil // the excluded slot is the other one: untrusted
		}
		return d, id, other, &dst, nil // its destination does not decode, and is still uncertain
	}
	if other == nil {
		return d, id, other, nil, fmt.Errorf("%w: the only valid slot is the pending intent's destination", ErrDescriptorNoTrustedSlot)
	}
	next := slotA
	if id == slotA {
		next = slotB
	}
	return *other, next, nil, &dst, nil
}
