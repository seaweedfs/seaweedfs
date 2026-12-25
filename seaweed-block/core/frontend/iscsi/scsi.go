package iscsi

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// SCSI opcodes (SBC-4 / SPC-5). Extended in Batch 10.5 to cover
// the Linux/kernel + Windows-initiator OS probe surface per the
// locked port plan (v3-phase-15-t2-batch-10-5-port-plan.md §3.1).
// Opcodes not in this list still return ILLEGAL REQUEST.
const (
	ScsiTestUnitReady     uint8 = 0x00
	ScsiRequestSense      uint8 = 0x03
	ScsiInquiry           uint8 = 0x12
	ScsiModeSelect6       uint8 = 0x15
	ScsiModeSense6        uint8 = 0x1a
	ScsiStartStopUnit     uint8 = 0x1b
	ScsiReadCapacity10    uint8 = 0x25
	ScsiRead10            uint8 = 0x28
	ScsiWrite10           uint8 = 0x2a
	ScsiSyncCache10       uint8 = 0x35
	ScsiModeSelect10      uint8 = 0x55
	ScsiModeSense10       uint8 = 0x5a
	ScsiRead16            uint8 = 0x88
	ScsiWrite16           uint8 = 0x8a
	ScsiSyncCache16       uint8 = 0x91
	ScsiServiceActionIn16 uint8 = 0x9e
	ScsiReportLuns        uint8 = 0xa0
	ScsiMaintenanceIn     uint8 = 0xa3
)

// Service Action codes used by supported SCSI service-action commands.
const (
	SaiReadCapacity16         uint8 = 0x10
	SaiReportTargetPortGroups uint8 = 0x0a
)

// Fixed block size for the T2 contract backend. Real volumes
// will negotiate; memback and the recording backend are byte-
// addressable but expose a 512-byte block to the initiator for
// READ(10)/WRITE(10) LBA math. 512 is the SCSI default and
// matches Linux initiator expectations.
const DefaultBlockSize uint32 = 512

// DefaultVolumeBlocks is the number of blocks the contract
// backend reports to INQUIRY / READ CAPACITY. 1 MiB is enough
// for T2's short round-trip payloads without committing us to
// a durability claim (sketch §5 non-claim).
const DefaultVolumeBlocks uint64 = 2048 // 2048 * 512 = 1 MiB

// SCSIResult is the handler-level outcome of one SCSI command.
// Carries the full wire-visible tuple a SCSI Response PDU would
// expose, so L0 unit tests can assert without wire decoding.
//
// Callers that want a Go-idiomatic error value for non-success
// statuses should use (SCSIResult).AsError() — a nil return
// means Status == Good.
type SCSIResult struct {
	Status   uint8
	Data     []byte
	SenseKey uint8
	ASC      uint8
	ASCQ     uint8
	// Reason is diagnostic only; carried forward to SCSIError.
	Reason string
}

// AsError returns a non-nil *SCSIError iff r.Status != Good.
func (r SCSIResult) AsError() *SCSIError {
	if r.Status == StatusGood {
		return nil
	}
	return &SCSIError{
		Status:   r.Status,
		SenseKey: r.SenseKey,
		ASC:      r.ASC,
		ASCQ:     r.ASCQ,
		Reason:   r.Reason,
	}
}

// SCSIHandler dispatches SCSI CDBs to a frontend.Backend. The
// handler owns NO storage of its own; every READ/WRITE routes
// through Backend.Read/Write so the per-op lineage fence kicks
// in exactly once per SCSI command (test spec §4 T2.L0.i1).
//
// The handler is STATELESS with respect to the backend — each
// HandleCommand call takes context + cdb + dataOut and returns
// one SCSIResult. No caching, no reordering, no retry. Retries
// (if any) are an initiator / protocol concern, not this
// layer's.
type SCSIHandler struct {
	backend    frontend.Backend
	blockSize  uint32
	volumeSize uint64 // bytes
	vendorID   string // 8 bytes
	productID  string // 16 bytes
	serialNo   string
	alua       ALUAProvider
	targetName string // the IQN logged in to; its identity generation enters VPD 0x80/0x83
}

// HandlerConfig configures an SCSIHandler. Zero values pick
// sensible defaults for T2 contract backends.
type HandlerConfig struct {
	Backend    frontend.Backend
	BlockSize  uint32
	VolumeSize uint64
	VendorID   string
	ProductID  string
	SerialNo   string
	ALUA       ALUAProvider
	// TargetName is the IQN the session logged in to. Its identity
	// generation (lifecycle.TargetGeneration) enters the VPD 0x80 serial and
	// the VPD 0x83 NAA, so after an operator clear the device identity changes
	// with the name. Empty, or generation 0, keeps today's identity.
	TargetName string
}

// NewSCSIHandler constructs a handler. Backend MUST be non-nil.
func NewSCSIHandler(cfg HandlerConfig) *SCSIHandler {
	if cfg.Backend == nil {
		panic("iscsi: NewSCSIHandler: Backend required")
	}
	bs := cfg.BlockSize
	if bs == 0 {
		bs = DefaultBlockSize
	}
	vs := cfg.VolumeSize
	if vs == 0 {
		vs = DefaultVolumeBlocks * uint64(bs)
	}
	vendor := cfg.VendorID
	if vendor == "" {
		vendor = "SeaweedF"
	}
	product := cfg.ProductID
	if product == "" {
		product = "BlockVol        "
	}
	// serialNo is NOT defaulted at construction time. Leaving
	// it empty lets VPD 0x80 compute a per-volume-deterministic
	// serial via serialFromVolumeID() at request time — mirrors
	// the NAA derivation in VPD 0x83 (port plan §3.3 N1 symmetry,
	// 2026-04-22 QA review). A caller who wants a literal serial
	// (e.g. operator asset tag) passes it in cfg.SerialNo; that
	// overrides the derivation.
	return &SCSIHandler{
		backend:    cfg.Backend,
		blockSize:  bs,
		volumeSize: vs,
		vendorID:   vendor,
		productID:  product,
		serialNo:   cfg.SerialNo,
		alua:       cfg.ALUA,
		targetName: cfg.TargetName,
	}
}

// BlockSize exposes the advertised logical block size for the
// frame layer (each WRITE(10) LBA translates to BlockSize bytes).
func (h *SCSIHandler) BlockSize() uint32 { return h.blockSize }

// VolumeSize exposes the advertised volume size in bytes.
func (h *SCSIHandler) VolumeSize() uint64 { return h.volumeSize }

// HandleCommand dispatches a CDB to the matching op-handler.
// The minimum op set for T2 L0 is declared above; every other
// opcode returns ILLEGAL REQUEST — sufficient for basic attach
// + round-trip + stale-path assertions. Expanding to the full
// SPC-5 surface lands with L2 (real initiator) in a later T2
// session.
func (h *SCSIHandler) HandleCommand(ctx context.Context, cdb [16]byte, dataOut []byte) SCSIResult {
	switch cdb[0] {
	case ScsiTestUnitReady:
		return SCSIResult{Status: StatusGood}
	case ScsiRequestSense:
		return h.requestSense(cdb)
	case ScsiInquiry:
		return h.inquiry(cdb)
	// MODE_SELECT applies nothing: it accepts a parameter list that
	// keeps the mode pages MODE_SENSE reports and refuses one that
	// clears the write cache (modeSelect). START_STOP_UNIT is a Good
	// stub (see port plan §3.1.a).
	case ScsiModeSelect6, ScsiModeSelect10:
		return h.modeSelect(cdb, dataOut)
	case ScsiStartStopUnit:
		return SCSIResult{Status: StatusGood}
	// Batch 10.5: MODE_SENSE(6/10).
	case ScsiModeSense6:
		return h.modeSense6(cdb)
	case ScsiModeSense10:
		return h.modeSense10(cdb)
	case ScsiReadCapacity10:
		return h.readCapacity10()
	case ScsiRead10:
		if r := h.aluaDataReject("read"); r != nil {
			return *r
		}
		return h.read10(ctx, cdb)
	case ScsiWrite10:
		if r := h.aluaDataReject("write"); r != nil {
			return *r
		}
		return h.write10(ctx, cdb, dataOut)
	// T3b wire: SYNCHRONIZE_CACHE(10) / (16) dispatches to
	// Backend.Sync(ctx). Durable backends flush the WAL; memback
	// Sync is a no-op (returns nil). Errors propagate to
	// MEDIUM_ERROR (SPC-5 §7.26) rather than swallowed — stop
	// rule §3.6 (error-faithful Sync wire) makes data-integrity
	// hazards visible to the host.
	case ScsiSyncCache10, ScsiSyncCache16:
		if r := h.aluaDataReject("sync"); r != nil {
			return *r
		}
		log.Printf("iscsi: SCSI SYNCHRONIZE_CACHE handler entry opcode=0x%02x", cdb[0])
		// Profiled like NVMe/TCP and ublk flushes (WriteProfile.DurabilityLatency.Frontend).
		syncCtx, trace := frontend.BeginDurabilityRequest(ctx, h.backend, "flush")
		err := h.backend.Sync(syncCtx)
		trace.Finish(err != nil)
		if err != nil {
			log.Printf("iscsi: SCSI SYNCHRONIZE_CACHE backend.Sync FAILED: %v", err)
			return mapBackendError(ctx, err, "sync")
		}
		log.Printf("iscsi: SCSI SYNCHRONIZE_CACHE backend.Sync ok")
		return SCSIResult{Status: StatusGood}
	// Batch 10.5: 16-byte data variants (64-bit LBA).
	case ScsiRead16:
		if r := h.aluaDataReject("read"); r != nil {
			return *r
		}
		return h.read16(ctx, cdb)
	case ScsiWrite16:
		if r := h.aluaDataReject("write"); r != nil {
			return *r
		}
		return h.write16(ctx, cdb, dataOut)
	case ScsiServiceActionIn16:
		sa := cdb[1] & 0x1f
		if sa == SaiReadCapacity16 {
			return h.readCapacity16(cdb)
		}
		return illegalRequest(ASCInvalidFieldInCDB, 0x00,
			fmt.Sprintf("unsupported SAI16 service action 0x%02x", sa))
	case ScsiReportLuns:
		return h.reportLuns(cdb)
	case ScsiMaintenanceIn:
		return h.maintenanceIn(cdb)
	default:
		return illegalRequest(ASCInvalidOpcode, 0x00, fmt.Sprintf("unsupported opcode 0x%02x", cdb[0]))
	}
}

// --- data path ---

func (h *SCSIHandler) read10(ctx context.Context, cdb [16]byte) SCSIResult {
	lba := uint64(binary.BigEndian.Uint32(cdb[2:6]))
	transferLen := uint32(binary.BigEndian.Uint16(cdb[7:9]))
	return h.doRead(ctx, lba, transferLen)
}

func (h *SCSIHandler) write10(ctx context.Context, cdb [16]byte, dataOut []byte) SCSIResult {
	lba := uint64(binary.BigEndian.Uint32(cdb[2:6]))
	transferLen := uint32(binary.BigEndian.Uint16(cdb[7:9]))
	return h.doWrite(ctx, lba, transferLen, dataOut, cdb[1]&0x08 != 0)
}

// maxReadBytes bounds the buffer of one READ. A command of the Linux initiator
// stays below it (max_sectors in iscsi_tcp.c).
const maxReadBytes = 32 << 20

func (h *SCSIHandler) doRead(ctx context.Context, lba uint64, transferLen uint32) SCSIResult {
	if transferLen == 0 {
		return SCSIResult{Status: StatusGood}
	}
	totalBlocks := h.volumeSize / uint64(h.blockSize)
	if lba >= totalBlocks || uint64(transferLen) > totalBlocks-lba {
		return illegalRequest(ASCLBAOutOfRange, 0x00, "read LBA out of range")
	}
	byteLen := uint64(transferLen) * uint64(h.blockSize)
	if byteLen > maxReadBytes {
		return illegalRequest(ASCInvalidFieldInCDB, 0x00, "read exceeds target read buffer limit")
	}
	buf := make([]byte, byteLen)
	_, err := h.backend.Read(ctx, int64(lba)*int64(h.blockSize), buf)
	if err != nil {
		return mapBackendError(ctx, err, "read")
	}
	return SCSIResult{Status: StatusGood, Data: buf}
}

// doWrite writes the blocks; with fua (the CDB's FUA bit, byte 1 bit 3) it
// returns GOOD only after a durable Sync covers them, and a failed Sync is
// not GOOD (INV-FE-FUA-SYNC-001, as NVMe/TCP and ublk).
func (h *SCSIHandler) doWrite(ctx context.Context, lba uint64, transferLen uint32, dataOut []byte, fua bool) SCSIResult {
	// The serial session must return to its reader before the initiator NOP window.
	// Extended WAL holds require concurrent per-command session handling.
	ctx, cancel := frontend.WithLegacyWriteBudget(ctx, time.Time{})
	defer cancel()
	// G5-5 instrumentation: log every SCSI WRITE arrival at the
	// handler. If this line doesn't fire when the kernel initiator
	// writes, the iSCSI session/login layer is rejecting the
	// command before it reaches the SCSI handler.
	log.Printf("iscsi: SCSI WRITE handler lba=%d transferLen=%d dataOut=%d", lba, transferLen, len(dataOut))
	if transferLen == 0 {
		return SCSIResult{Status: StatusGood}
	}
	totalBlocks := h.volumeSize / uint64(h.blockSize)
	if lba >= totalBlocks || uint64(transferLen) > totalBlocks-lba {
		log.Printf("iscsi: SCSI WRITE rejected (LBA out of range): lba=%d transferLen=%d totalBlocks=%d",
			lba, transferLen, totalBlocks)
		return illegalRequest(ASCLBAOutOfRange, 0x00, "write LBA out of range")
	}
	expectedBytes := int(transferLen) * int(h.blockSize)
	if len(dataOut) < expectedBytes {
		log.Printf("iscsi: SCSI WRITE rejected (short dataOut): expected=%d got=%d",
			expectedBytes, len(dataOut))
		return illegalRequest(ASCInvalidFieldInCDB, 0x00, "dataOut shorter than expected")
	}
	// Profiled like NVMe/TCP and ublk writes (WriteProfile.DurabilityLatency.Frontend).
	kind := "write"
	if fua {
		kind = "fua"
	}
	writeCtx, trace := frontend.BeginDurabilityRequest(ctx, h.backend, kind)
	_, err := h.backend.Write(writeCtx, int64(lba)*int64(h.blockSize), dataOut[:expectedBytes])
	if err == nil && fua {
		if err = h.backend.Sync(writeCtx); err != nil {
			trace.Finish(true)
			log.Printf("iscsi: SCSI WRITE FUA backend.Sync FAILED lba=%d: %v", lba, err)
			return mapBackendError(ctx, err, "FUA sync")
		}
	}
	trace.Finish(err != nil)
	if err != nil {
		log.Printf("iscsi: SCSI WRITE backend.Write FAILED lba=%d: %v", lba, err)
		return mapBackendError(ctx, err, "write")
	}
	log.Printf("iscsi: SCSI WRITE backend.Write ok lba=%d", lba)
	return SCSIResult{Status: StatusGood}
}

// Batch 10.5: 16-byte data variants. 64-bit LBA (bytes 2–9) +
// 32-bit transferLen (bytes 10–13). Dispatches to the same
// doRead/doWrite paths as the 10-byte variants.

func (h *SCSIHandler) read16(ctx context.Context, cdb [16]byte) SCSIResult {
	lba := binary.BigEndian.Uint64(cdb[2:10])
	transferLen := binary.BigEndian.Uint32(cdb[10:14])
	return h.doRead(ctx, lba, transferLen)
}

func (h *SCSIHandler) write16(ctx context.Context, cdb [16]byte, dataOut []byte) SCSIResult {
	lba := binary.BigEndian.Uint64(cdb[2:10])
	transferLen := binary.BigEndian.Uint32(cdb[10:14])
	return h.doWrite(ctx, lba, transferLen, dataOut, cdb[1]&0x08 != 0)
}

// --- metadata path ---

func (h *SCSIHandler) requestSense(cdb [16]byte) SCSIResult {
	allocLen := cdb[4]
	if allocLen == 0 {
		allocLen = 18
	}
	data := buildSenseData(SenseNone, 0x00, 0x00)
	if int(allocLen) < len(data) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

// Batch 10.5: Standard INQUIRY ported to V2's 96-byte tuned
// response (PM Medium finding 2026-04-22).
//
// Key V2 parity bytes we now emit:
//
//	byte 4  = 91     Additional length (96 - 5)
//	byte 7  = 0x02   CmdQue=1 — command queuing supported
//	bytes 8-15      Vendor ID, 8 bytes, space-padded
//	bytes 16-31     Product ID, 16 bytes, space-padded
//	bytes 32-35     Product revision "0001"
//	bytes 36-95     Reserved / zero
//
// ALUA discipline:
//
//	byte 5 bit 4 (TPGS implicit) is set only when HandlerConfig.ALUA is
//	  present and REPORT TARGET PORT GROUPS is served.
//	byte 6 / other tuning bits stay zero (V2 sets some for
//	  enclosure/multiPort/vendor-specific; T2 has no reason
//	  to advertise them)
//
// NOTE: the prior 36-byte minimal response still worked for
// iscsiadm attach, but under-advertised CmdQue and forced the
// kernel to assume minimum SPC capabilities. V2 tuning avoids
// spurious SCSI layer log messages about command queuing
// behavior.
func (h *SCSIHandler) inquiry(cdb [16]byte) SCSIResult {
	evpd := cdb[1] & 0x01
	pageCode := cdb[2]
	allocLen := binary.BigEndian.Uint16(cdb[3:5])
	if allocLen == 0 {
		allocLen = 96
	}
	if evpd != 0 {
		return h.inquiryVPD(pageCode, allocLen)
	}
	data := make([]byte, 96)
	data[0] = 0x00 // Peripheral device type: direct-access block (SBC)
	data[1] = 0x00 // RMB=0 (not removable)
	data[2] = 0x06 // Version: SPC-4
	data[3] = 0x02 // Response data format (SPC-2+)
	data[4] = 91   // Additional length (96 - 5)
	// byte 5: SCCS / ACC / TPGS / 3PC. TPGS is enabled only when
	// an ALUA provider is configured and REPORT TPG is served.
	if h.alua != nil {
		data[5] = 0x10 // TPGS=01b, implicit ALUA
	}
	// byte 6: reserved / EncServ / VS / MultiP — zero
	data[7] = 0x02 // BQue=0, CmdQue=1
	copy(data[8:16], padRight(h.vendorID, 8))
	copy(data[16:32], padRight(h.productID, 16))
	copy(data[32:36], "0001")
	// bytes 36-95 reserved; V2 leaves zeros.
	if int(allocLen) < len(data) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

// Batch 10.5 / P6: INQUIRY VPD. Approved pages: 0x00 (supported list),
// 0x80 (unit serial number), 0x83 (device identification). VPD 0xB0 / 0xB2
// are explicitly NOT implemented
// and NOT advertised (port plan §3.3 N3 — advertised list must
// match implemented set or kernel logs errors on every probe).
func (h *SCSIHandler) inquiryVPD(pageCode uint8, allocLen uint16) SCSIResult {
	switch pageCode {
	case 0x00: // Supported VPD pages
		// Peripheral device type + page code + 2-byte page length
		// + one byte per supported page. List is EXACT match to
		// the pages the switch below actually implements.
		pages := []byte{0x00, 0x80, 0x83}
		data := make([]byte, 4+len(pages))
		data[0] = 0x00
		data[1] = 0x00
		binary.BigEndian.PutUint16(data[2:4], uint16(len(pages)))
		copy(data[4:], pages)
		if int(allocLen) < len(data) {
			data = data[:allocLen]
		}
		return SCSIResult{Status: StatusGood, Data: data}

	case 0x80: // Unit Serial Number
		// Symmetric with VPD 0x83 NAA derivation: if cfg.SerialNo
		// was explicitly set, use it as-is (operator override);
		// otherwise derive a 16-char ASCII serial from the
		// backend's VolumeID so every volume has a unique
		// fingerprint (Linux udev reads both 0x80 + 0x83 to build
		// its unique ID — they must both be per-volume unique).
		// Port plan §3.3 N1 was NAA-only; this closes the
		// symmetric gap per QA review 2026-04-22.
		serialStr := h.serialNo
		if serialStr == "" {
			serialStr = serialFromIdentity(h.targetName, h.backend.Identity().VolumeID)
		}
		serial := padRight(serialStr, len(serialStr))
		data := make([]byte, 4+len(serial))
		data[0] = 0x00
		data[1] = 0x80
		binary.BigEndian.PutUint16(data[2:4], uint16(len(serial)))
		copy(data[4:], serial)
		if int(allocLen) < len(data) {
			data = data[:allocLen]
		}
		return SCSIResult{Status: StatusGood, Data: data}

	case 0x83: // Device Identification
		return h.inquiryVPD83(allocLen)

	default:
		return illegalRequest(ASCInvalidFieldInCDB, 0x00,
			fmt.Sprintf("VPD page 0x%02x not implemented in T2 scope", pageCode))
	}
}

// inquiryVPD83 emits an NAA-6 Registered Extended designator derived from
// the volume identity. When HandlerConfig.ALUA is present, it also emits the
// target port group and relative target port designators needed by
// multipath. Without ALUA, it preserves the single-descriptor VPD 0x83 shape.
func (h *SCSIHandler) inquiryVPD83(allocLen uint16) SCSIResult {
	// Designator 1: NAA-6 identifier (8 bytes). Derive from the
	// frontend.Backend's captured VolumeID — stable across the
	// backend's lifetime. ALUA providers may override it with the
	// frontend path's explicit device identity.
	naa := naaFromIdentity(h.targetName, h.backend.Identity().VolumeID)
	if h.alua != nil {
		naa = h.alua.DeviceNAA()
	}
	naaDesc := []byte{
		0x01, // code set = binary
		0x03, // PIV=0, association=00 (logical unit), type=3 (NAA)
		0x00, // reserved
		0x08, // identifier length = 8 bytes
	}
	naaDesc = append(naaDesc, naa[:]...)

	descs := make([]byte, 0, 28)
	descs = append(descs, naaDesc...)
	if h.alua != nil {
		const (
			vpdCodeSetBinary        = 0x01
			vpdAssociationTarget    = 0x10
			vpdDesignatorTypeRTP    = 0x04
			vpdDesignatorTypeTPG    = 0x05
			vpdDesignatorIdentifier = 0x04
		)
		tpgID := h.alua.TargetPortGroupID()
		rtpID := h.alua.RelativeTargetPortID()
		descs = append(descs,
			vpdCodeSetBinary, vpdAssociationTarget|vpdDesignatorTypeTPG, 0x00, vpdDesignatorIdentifier,
			0x00, 0x00, byte(tpgID>>8), byte(tpgID),
			vpdCodeSetBinary, vpdAssociationTarget|vpdDesignatorTypeRTP, 0x00, vpdDesignatorIdentifier,
			0x00, 0x00, byte(rtpID>>8), byte(rtpID),
		)
	}

	data := make([]byte, 4+len(descs))
	data[0] = 0x00
	data[1] = 0x83
	binary.BigEndian.PutUint16(data[2:4], uint16(len(descs)))
	copy(data[4:], descs)
	if int(allocLen) < len(data) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

// naaFromVolumeID builds an 8-byte NAA-6 identifier from the
// handler's VolumeID. The high nibble of byte 0 is pinned to 0x6
// (NAA-6 Registered Extended). The remaining 60 bits are
// sha256(VolumeID) truncated to fit. Deterministic (same VolumeID
// → same NAA across process restarts) and collision-free for
// realistic volume counts (T2 single-volume is trivially safe).
//
// Note: SPC-4 §7.6.6 specifies NAA-6 (Registered Extended) as a
// 16-byte designator; this helper produces 8 bytes, which is
// formally NAA-5 (Registered) shape with NAA-6 prefix. Linux
// multipathd accepts it and the existing T2 tests pin this exact
// shape; widening to a true 16-byte NAA-6 is tracked separately
// from the RTPG offset fix and is not part of this change.
func naaFromVolumeID(volumeID string) [8]byte {
	sum := sha256.Sum256([]byte(volumeID))
	var out [8]byte
	copy(out[:], sum[:8])
	// Force the high nibble to 0x6 (NAA-6). Preserve the low
	// nibble of byte 0 from the hash.
	out[0] = 0x60 | (out[0] & 0x0f)
	return out
}

// serialFromVolumeID builds a 16-character ASCII serial from the
// handler's VolumeID. Hex-encoded sha256(VolumeID)[:8] — gives 64
// bits of entropy, per-volume unique, deterministic across
// restarts, fits comfortably in VPD 0x80 (SCSI Unit Serial is
// traditionally 8–16 ASCII chars).
//
// Symmetric counterpart to naaFromVolumeID; introduced 2026-04-22
// to close the N1 asymmetry where VPD 0x80 was still using the
// "SWF00001" hardcoded stub while VPD 0x83 was already
// per-volume derived. Linux udev's unique-fingerprint logic reads
// both pages together, so both must be per-volume unique.
func serialFromVolumeID(volumeID string) string {
	sum := sha256.Sum256([]byte(volumeID))
	return hex.EncodeToString(sum[:8])
}

// identityGeneration is the identity generation targetName carries for
// volumeID (lifecycle.TargetGeneration); 0 for an empty or plain name.
func identityGeneration(targetName, volumeID string) uint64 {
	g, ok := lifecycle.TargetGeneration(targetName, volumeID)
	if !ok {
		return 0
	}
	return g
}

// naaFromIdentity is naaFromVolumeID at the target name's identity
// generation: generation 0 is naaFromVolumeID (existing hosts keep their
// WWID); a later one hashes the volume id with it.
func naaFromIdentity(targetName, volumeID string) [8]byte {
	g := identityGeneration(targetName, volumeID)
	if g == 0 {
		return naaFromVolumeID(volumeID)
	}
	return naaFromVolumeID(volumeID + "\x00gen=" + strconv.FormatUint(g, 10))
}

// serialFromIdentity is serialFromVolumeID at the target name's identity
// generation, as naaFromIdentity.
func serialFromIdentity(targetName, volumeID string) string {
	g := identityGeneration(targetName, volumeID)
	if g == 0 {
		return serialFromVolumeID(volumeID)
	}
	return serialFromVolumeID(volumeID + "\x00gen=" + strconv.FormatUint(g, 10))
}

func (h *SCSIHandler) readCapacity10() SCSIResult {
	totalBlocks := h.volumeSize / uint64(h.blockSize)
	data := make([]byte, 8)
	if totalBlocks > 0 {
		// Returns LBA of last block, not count. If >2^32 blocks,
		// V2 returns 0xFFFFFFFF to signal "use READ_CAPACITY(16)";
		// we preserve that.
		if totalBlocks > 0xFFFFFFFF {
			binary.BigEndian.PutUint32(data[0:4], 0xFFFFFFFF)
		} else {
			binary.BigEndian.PutUint32(data[0:4], uint32(totalBlocks-1))
		}
	}
	binary.BigEndian.PutUint32(data[4:8], h.blockSize)
	return SCSIResult{Status: StatusGood, Data: data}
}

// Batch 10.5: READ_CAPACITY(16). 32-byte response with 64-bit
// last-LBA + block size + flags.
//
// LBPME (byte 14 bit 7): 0 in T2 — must stay aligned with
// implemented surface. Batch 10.5 explicitly does NOT port
// UNMAP / VPD 0xB2 (port plan §3.2 skip list). Advertising
// LBPME=1 would tell the initiator "logical block provisioning
// management enabled" while the backing discovery surfaces
// (VPD 0xB0/0xB2) + operations (UNMAP) are absent. V2 sets
// LBPME=1 because V2 also implements UNMAP + VPD 0xB2; the
// "V2 parity" wording in an earlier draft was wrong — what V2
// parity-demands is that advertised ≡ implemented. For T2
// that means LBPME=0 until UNMAP + VPD 0xB2 are in-scope.
// (PM High / architect Medium finding, 2026-04-22.)
func (h *SCSIHandler) readCapacity16(cdb [16]byte) SCSIResult {
	// Architect Medium finding (2026-04-22): do NOT force
	// allocLen up to the full 32-byte response size. The
	// initiator's allocation length is the authoritative
	// upper bound per SPC-5 §6.6; returning more than asked
	// for is a protocol violation. If the caller supplies
	// allocLen=0, SPC-5 §6.6 says "no data shall be transferred"
	// — we return an empty Good response in that case.
	allocLen := binary.BigEndian.Uint32(cdb[10:14])
	totalBlocks := h.volumeSize / uint64(h.blockSize)
	data := make([]byte, 32)
	if totalBlocks > 0 {
		binary.BigEndian.PutUint64(data[0:8], totalBlocks-1)
	}
	binary.BigEndian.PutUint32(data[8:12], h.blockSize)
	// LBPME + LBPRZ stay zero — aligned with skip list §3.2.
	if allocLen < uint32(len(data)) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

// Batch 10.5: MODE_SENSE(6) / MODE_SENSE(10). Build minimal mode
// page data for pages 0x08 (Caching) and 0x0A (Control); 0x3F
// returns all. Other pages produce an empty mode page set,
// matching V2. Page control 01 returns the changeable-values mask,
// which is all zero: MODE_SELECT applies nothing. Page control 11
// (saved values) returns SAVING PARAMETERS NOT SUPPORTED: no page is
// saved. The header shape differs between 6-byte and 10-byte
// variants; page body is shared via buildModePages.

func (h *SCSIHandler) modeSense6(cdb [16]byte) SCSIResult {
	if cdb[2]>>6 == pcSaved {
		return illegalRequest(ASCSavingParamsNotSupported, 0x00, "MODE_SENSE: no mode page is saved")
	}
	allocLen := cdb[4]
	if allocLen == 0 {
		allocLen = 4
	}
	pages := h.buildModePages(cdb[2]&0x3f, cdb[2]>>6 == pcChangeable)
	data := make([]byte, 4+len(pages))
	data[0] = byte(3 + len(pages)) // Mode data length (everything after byte 0)
	// data[1..3]: medium type / device-specific / block descriptor length = 0
	copy(data[4:], pages)
	if int(allocLen) < len(data) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

func (h *SCSIHandler) modeSense10(cdb [16]byte) SCSIResult {
	if cdb[2]>>6 == pcSaved {
		return illegalRequest(ASCSavingParamsNotSupported, 0x00, "MODE_SENSE: no mode page is saved")
	}
	allocLen := binary.BigEndian.Uint16(cdb[7:9])
	if allocLen == 0 {
		allocLen = 8
	}
	pages := h.buildModePages(cdb[2]&0x3f, cdb[2]>>6 == pcChangeable)
	data := make([]byte, 8+len(pages))
	binary.BigEndian.PutUint16(data[0:2], uint16(6+len(pages))) // Mode data length
	// data[2..7]: medium type / device-specific / LONGLBA flag / block descriptor length = 0
	copy(data[8:], pages)
	if int(allocLen) < len(data) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

// pcChangeable and pcSaved are the MODE SENSE page controls asking for
// the changeable-values mask and the saved values (SPC-5 §6.14.1).
const (
	pcChangeable = 0x01
	pcSaved      = 0x03
)

// buildModePages returns the requested pages. With changeable set it
// returns the changeable-values mask instead: no parameter can be
// changed (MODE SELECT applies nothing and refuses clearing WCE), so
// the page headers and lengths are preserved, and the parameter bytes
// are zero.
func (h *SCSIHandler) buildModePages(pageCode uint8, changeable bool) []byte {
	var pages [][]byte
	switch pageCode {
	case 0x08: // Caching
		pages = [][]byte{modePage08()}
	case 0x0a: // Control
		pages = [][]byte{modePage0A()}
	case 0x3f: // All pages
		pages = [][]byte{modePage08(), modePage0A()}
	default:
		return nil
	}
	var out []byte
	for _, p := range pages {
		if changeable {
			clear(p[2:])
		}
		out = append(out, p...)
	}
	return out
}

// modePage08 is the Caching mode page (SBC-4 §7.5.5). WCE=1: a
// completed write may still be buffered. SYNCHRONIZE_CACHE requests a
// backend sync, and FUA writes keep their separate sync path. The cache
// cannot be switched off: modeSelect refuses a page that clears WCE, as
// NVMe Set Features refuses to disable the volatile write cache.
func modePage08() []byte {
	page := make([]byte, 20)
	page[0] = 0x08 // page code
	page[1] = 18   // page length (20 - 2)
	page[2] = 0x04 // WCE=1, RCD=0
	return page
}

// modePage0A is the Control mode page (SPC-5 §8.4.8). Default
// zero values are fine for T2.
func modePage0A() []byte {
	page := make([]byte, 12)
	page[0] = 0x0a // page code
	page[1] = 10   // page length (12 - 2)
	return page
}

// modeSelect checks a MODE_SELECT(6/10) parameter list and applies
// nothing. The Caching page reports WCE=1: a completed write may still
// be buffered, SYNCHRONIZE_CACHE requests a backend sync, and FUA writes
// keep their separate sync path. SP=1 returns INVALID FIELD IN CDB,
// with or without a list: no page can be saved (SPC-5 MODE SELECT). An
// empty list returns GOOD. An unreadable list (shorter than the CDB
// says, or a block descriptor or page running past it) returns
// PARAMETER LIST LENGTH ERROR, because it may hold a Caching page; a
// Caching page in subpage format, without a WCE byte, or with WCE cleared
// returns INVALID FIELD IN PARAMETER LIST; any other list returns GOOD.
func (h *SCSIHandler) modeSelect(cdb [16]byte, dataOut []byte) SCSIResult {
	if cdb[1]&0x01 != 0 { // SP: no page can be saved
		return illegalRequest(ASCInvalidFieldInCDB, 0x00, "MODE_SELECT cannot save mode pages")
	}
	listLen, headerLen := int(cdb[4]), 4
	if cdb[0] == ScsiModeSelect10 {
		listLen, headerLen = int(binary.BigEndian.Uint16(cdb[7:9])), 8
	}
	if listLen == 0 {
		return SCSIResult{Status: StatusGood}
	}
	unreadable := func(what string) SCSIResult {
		return illegalRequest(ASCParameterListLengthError, 0x00, "MODE_SELECT parameter list: "+what)
	}
	if len(dataOut) < listLen {
		return unreadable("shorter than its length")
	}
	params := dataOut[:listLen]
	if len(params) < headerLen {
		return unreadable("shorter than its header")
	}
	descLen := int(params[3])
	if headerLen == 8 {
		descLen = int(binary.BigEndian.Uint16(params[6:8]))
	}
	off := headerLen + descLen
	if off > len(params) {
		return unreadable("block descriptors run past it")
	}
	for off < len(params) {
		code, subpageFormat := params[off]&0x3f, params[off]&0x40 != 0
		hdr := 2
		if subpageFormat {
			hdr = 4
		}
		if off+hdr > len(params) {
			return unreadable("page header runs past it")
		}
		pageLen := int(params[off+1])
		if subpageFormat {
			pageLen = int(binary.BigEndian.Uint16(params[off+2 : off+4]))
		}
		end := off + hdr + pageLen
		if end > len(params) {
			return unreadable("page runs past it")
		}
		if code == 0x08 && (subpageFormat || pageLen < 1 || params[off+2]&0x04 == 0) {
			return illegalRequest(ASCInvalidFieldInParamList, 0x00,
				"MODE_SELECT requires a Caching page in page format with WCE set")
		}
		off = end
	}
	return SCSIResult{Status: StatusGood}
}

func (h *SCSIHandler) reportLuns(cdb [16]byte) SCSIResult {
	// T2 advertises a single LUN 0. 8-byte LUN list + 8-byte
	// header.
	data := make([]byte, 16)
	binary.BigEndian.PutUint32(data[0:4], 8) // list length
	// LUN 0 encoded as zero.
	// The list length above stays whole when the allocation length cuts
	// the data, so that the initiator can tell and ask again.
	if allocLen := binary.BigEndian.Uint32(cdb[6:10]); allocLen < uint32(len(data)) {
		data = data[:allocLen]
	}
	return SCSIResult{Status: StatusGood, Data: data}
}

// absentLUN answers a command for a logical unit that the target does not
// have (SAM-5 incorrect logical unit selection): standard INQUIRY says
// that no device is there (peripheral qualifier 011b, device type 1Fh),
// REQUEST SENSE returns the reason as data, and any other command fails
// with LOGICAL UNIT NOT SUPPORTED.
func absentLUN(cdb [16]byte) SCSIResult {
	var data []byte
	var allocLen int
	switch {
	case cdb[0] == ScsiInquiry && cdb[1]&0x01 == 0:
		data = make([]byte, 36)
		data[0] = 0x7f
		data[2] = 0x06 // SPC-4
		data[3] = 0x02 // Response data format
		data[4] = 31   // Additional length (36 - 5)
		allocLen = int(binary.BigEndian.Uint16(cdb[3:5]))
	case cdb[0] == ScsiRequestSense:
		data = buildSenseData(SenseIllegalRequest, ASCLUNNotSupported, 0x00)
		allocLen = int(cdb[4])
	default:
		return illegalRequest(ASCLUNNotSupported, 0x00, "no such logical unit")
	}
	return SCSIResult{Status: StatusGood, Data: data[:min(allocLen, len(data))]}
}

// --- helpers ---

// mapBackendError only maps the shared retry class to SCSI status/sense.
func mapBackendError(ctx context.Context, err error, op string) SCSIResult {
	result := SCSIResult{Status: StatusCheckCondition, SenseKey: SenseNotReady, ASC: ASCNotReady, Reason: "backend error on " + op + ": " + err.Error()}
	switch frontend.ClassifyBackendError(ctx, err) {
	case frontend.BackendErrorBusy:
		return SCSIResult{Status: StatusBusy, Reason: result.Reason}
	case frontend.BackendErrorNotReady:
		result.ASCQ = 0x01 // LOGICAL UNIT IS IN PROCESS OF BECOMING READY (T10 ASC list).
	case frontend.BackendErrorStale:
		result.ASC, result.ASCQ = ASCStaleLineage, ASCQStaleLineage
	case frontend.BackendErrorClosed:
		result.ASCQ = ASCNotReadyManualIntv
	default:
		result.SenseKey, result.ASC = SenseMediumError, 0x11
		// A failed Sync, by SYNCHRONIZE CACHE or by a FUA write, is a
		// WRITE ERROR (0x0C/00).
		if op == "sync" || op == "FUA sync" {
			result.ASC = ASCWriteError
		}
	}
	return result
}

func illegalRequest(asc, ascq uint8, reason string) SCSIResult {
	return SCSIResult{
		Status:   StatusCheckCondition,
		SenseKey: SenseIllegalRequest,
		ASC:      asc,
		ASCQ:     ascq,
		Reason:   reason,
	}
}

// buildSenseData emits an 18-byte fixed-format sense buffer
// (SPC-5 §4.5.3). Used by REQUEST SENSE.
func buildSenseData(key, asc, ascq uint8) []byte {
	d := make([]byte, 18)
	d[0] = 0x70       // Current, fixed format
	d[2] = key & 0x0f // Sense key
	d[7] = 10         // Additional length
	d[12] = asc
	d[13] = ascq
	return d
}

func padRight(s string, n int) []byte {
	b := []byte(s)
	if len(b) >= n {
		return b[:n]
	}
	out := make([]byte, n)
	copy(out, b)
	for i := len(b); i < n; i++ {
		out[i] = ' '
	}
	return out
}
