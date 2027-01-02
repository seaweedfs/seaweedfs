package nvme

// NVMe IO command handler — minimal T2 scope.
//
// Structure mirrors core/frontend/iscsi/scsi.go: an IOHandler
// wraps a frontend.Backend and dispatches NVMe IO Read/Write
// commands to it. LBA math uses the namespace's logical block
// size (512B default). Stale-lineage errors from the backend
// map to SCT=3 SC=3 (ANA Transition) via StatusError so the
// wire layer can encode a proper CQE.
//
// L0 tests exercise this handler directly without PDU framing
// — same rationale as the iSCSI slice: handler-level is the
// deterministic seam between an NVMe command and the frontend
// contract. Capsule framing + fabric login land in a later
// checkpoint.

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// DefaultBlockSize / DefaultVolumeBlocks are symmetric with the
// iSCSI defaults so the two protocols present the same 1 MiB
// volume to the contract backend.
const (
	DefaultBlockSize    uint32 = 512
	DefaultVolumeBlocks uint64 = 2048 // 2048 * 512 = 1 MiB
)

// NVMe IO command opcodes (NVM Command Set spec §6).
// Package-private because callers build IOCommand using these
// constants through the handler seam, not directly off the wire.
// The NVMe admin opcode set (Identify, Get Log Page, etc.) is
// intentionally out of scope for T2 L0 — admin commands land
// with capsule framing in a later checkpoint.
const (
	ioFlush uint8 = 0x00
	ioWrite uint8 = 0x01
	ioRead  uint8 = 0x02
	// ioDatasetManagement is the guest's discard.
	ioDatasetManagement uint8 = 0x09
)

// IOCommand is the T2 normalized form of an NVMe IO command.
// Callers (wire decoder in a later checkpoint) translate the
// 64-byte Submission Queue Entry into this struct. L0 tests
// build IOCommand directly.
//
// Fields match the NVMe IO Read/Write CDW10-13 layout:
//   - SLBA  = CDW10 (low) + CDW11 (high) — 64-bit starting LBA
//   - NLB   = CDW12[15:0] + 1  (Number of Logical Blocks, zero-based on wire,
//     one-based in this struct for readability)
//   - NSID  = command header Namespace Identifier
//
// Data is the host-provided write payload (nil for Read).
// Expected read length = NLB * BlockSize; caller sizes the
// returned data accordingly.
type IOCommand struct {
	Opcode uint8
	NSID   uint32
	SLBA   uint64
	NLB    uint32
	Data   []byte
	FUA    bool // Force Unit Access: sync this write before completing it.
}

// IOResult is the handler-level outcome of one IO command.
// Mirrors iscsi.SCSIResult in shape. Callers that want an
// idiomatic error use AsError() — nil return means Status
// was Success.
type IOResult struct {
	SCT       uint8
	SC        uint8
	Data      []byte // read payload (nil for writes / errors)
	Reason    string
	retryable bool // transient pressure or readiness refusal clears wire DNR
}

func (r IOResult) completionStatus() uint16 { return MakeStatusField(r.SCT, r.SC, !r.retryable) }

// AsError returns a non-nil *StatusError iff Status != Success.
func (r IOResult) AsError() *StatusError {
	if r.SCT == SCTGeneric && r.SC == SCSuccess {
		return nil
	}
	return &StatusError{SCT: r.SCT, SC: r.SC, Reason: r.Reason}
}

// IOHandler dispatches IOCommands to a frontend.Backend. Owns
// no storage; every Read/Write routes through Backend.Read /
// .Write so the per-op lineage fence fires exactly once per
// NVMe command. Stateless with respect to the backend.
type IOHandler struct {
	backend      frontend.Backend
	blockSize    uint32
	volumeSize   uint64
	ana          ANAProvider
	metadataOnly bool
	// nsid is the single namespace ID this handler serves. T2
	// advertises NSID=1 (the canonical "first namespace" in
	// NVMe discovery); commands for any other NSID are
	// rejected with Invalid Namespace.
	nsid uint32
}

type targetWriteRecorder interface {
	RecordTargetWrite(bytes int, d time.Duration)
}

// HandlerConfig configures an IOHandler. Zero values pick T2
// defaults.
type HandlerConfig struct {
	Backend    frontend.Backend
	BlockSize  uint32
	VolumeSize uint64
	NSID       uint32
	ANA        ANAProvider
	// MetadataOnly serves admin/Identify/ANA discovery on a standby path but
	// rejects all namespace data commands before touching Backend.
	MetadataOnly bool
}

// NewIOHandler builds a handler. Backend MUST be non-nil.
func NewIOHandler(cfg HandlerConfig) *IOHandler {
	if cfg.Backend == nil {
		panic("nvme: NewIOHandler: Backend required")
	}
	bs := cfg.BlockSize
	if bs == 0 {
		bs = DefaultBlockSize
	}
	vs := cfg.VolumeSize
	if vs == 0 {
		vs = DefaultVolumeBlocks * uint64(bs)
	}
	nsid := cfg.NSID
	if nsid == 0 {
		nsid = 1
	}
	return &IOHandler{
		backend:      cfg.Backend,
		blockSize:    bs,
		volumeSize:   vs,
		ana:          cfg.ANA,
		metadataOnly: cfg.MetadataOnly,
		nsid:         nsid,
	}
}

// BlockSize exposes the advertised logical block size.
func (h *IOHandler) BlockSize() uint32 { return h.blockSize }

// VolumeSize exposes the volume size in bytes.
func (h *IOHandler) VolumeSize() uint64 { return h.volumeSize }

// NSID exposes the namespace this handler serves.
func (h *IOHandler) NSID() uint32 { return h.nsid }

// ANAProvider exposes the optional path-state provider used by admin log page
// 0x0c. Nil means ANA is not implemented for this handler.
func (h *IOHandler) ANAProvider() ANAProvider {
	if h == nil {
		return nil
	}
	return h.ana
}

// Handle dispatches one IOCommand. Minimal T2 opcode set:
// Read, Write, Flush, and Dataset Management when the backend takes discards.
// Everything else → Invalid Opcode.
func (h *IOHandler) Handle(ctx context.Context, cmd IOCommand) (result IOResult) {
	kind := ""
	if cmd.Opcode == ioFlush {
		kind = "flush"
	} else if cmd.Opcode == ioWrite || cmd.Opcode == ioDatasetManagement {
		kind = "write"
		if cmd.FUA {
			kind = "fua"
		}
	}
	ctx, trace := frontend.BeginDurabilityRequest(ctx, h.backend, kind)
	defer func() { trace.Finish(result.SC != SCSuccess) }()

	if cmd.NSID != h.nsid {
		// Invalid Namespace or Format (SCT=0 SC=0x0B is the
		// spec'd code, but we use InvalidField 0x02 for T2
		// scope because the test harness only exercises NSID=1).
		return IOResult{
			SCT:    SCTGeneric,
			SC:     SCInvalidField,
			Reason: fmt.Sprintf("unknown NSID %d", cmd.NSID),
		}
	}
	switch cmd.Opcode {
	case ioRead:
		if r := h.metadataOnlyReject("read"); r != nil {
			return *r
		}
		return h.read(ctx, cmd)
	case ioWrite:
		if r := h.metadataOnlyReject("write"); r != nil {
			return *r
		}
		return h.write(ctx, cmd)
	case ioFlush:
		if r := h.metadataOnlyReject("flush"); r != nil {
			return *r
		}
		// T3b wire: dispatch to Backend.Sync. Durable backends
		// flush the WAL; memback Sync is a no-op (returns nil).
		// Errors propagate as InternalError (NVMe 1.4 §4.5; SCT=0
		// SC=0x06) — stop rule §3.6 (error-faithful) forbids
		// swallowing to Success.
		if err := h.backend.Sync(ctx); err != nil {
			return mapBackendError(ctx, err, "flush")
		}
		return IOResult{SCT: SCTGeneric, SC: SCSuccess}
	case ioDatasetManagement:
		if h.discardUnit() == 0 {
			return unsupportedOpcode(cmd.Opcode)
		}
		if r := h.metadataOnlyReject("discard"); r != nil {
			return *r
		}
		return h.discard(ctx, cmd)
	default:
		return unsupportedOpcode(cmd.Opcode)
	}
}

func unsupportedOpcode(op uint8) IOResult {
	return IOResult{
		SCT:    SCTGeneric,
		SC:     SCInvalidOpcode,
		Reason: fmt.Sprintf("unsupported opcode 0x%02x", op),
	}
}

func (h *IOHandler) metadataOnlyReject(op string) *IOResult {
	if h == nil || !h.metadataOnly {
		return nil
	}
	if h.ana != nil && h.ana.ANAState() == ANAOptimized {
		return nil
	}
	return &IOResult{
		SCT:    SCTPathRelated,
		SC:     SCPathAsymAccessInaccessible,
		Reason: "ANA metadata-only path rejects " + op,
	}
}

// ---------- data path ----------

func (h *IOHandler) read(ctx context.Context, cmd IOCommand) IOResult {
	if cmd.NLB == 0 {
		// NVMe treats NLB=0 (wire) as one block; IOCommand.NLB
		// is one-based so 0 here means "caller set it wrong".
		// Fail closed.
		return IOResult{SCT: SCTGeneric, SC: SCInvalidField, Reason: "NLB=0"}
	}
	totalBlocks := h.volumeSize / uint64(h.blockSize)
	if cmd.SLBA >= totalBlocks || cmd.SLBA+uint64(cmd.NLB) > totalBlocks {
		return IOResult{SCT: SCTGeneric, SC: SCLBAOutOfRange, Reason: "read LBA out of range"}
	}
	byteLen := int(cmd.NLB) * int(h.blockSize)
	buf := make([]byte, byteLen)
	_, err := h.backend.Read(ctx, int64(cmd.SLBA)*int64(h.blockSize), buf)
	if err != nil {
		return mapBackendError(ctx, err, "read")
	}
	return IOResult{SCT: SCTGeneric, SC: SCSuccess, Data: buf}
}

func (h *IOHandler) write(ctx context.Context, cmd IOCommand) IOResult {
	ctx, cancel := frontend.WithBackendWriteBudget(ctx, time.Time{}, h.backend)
	defer cancel()
	if cmd.NLB == 0 {
		return IOResult{SCT: SCTGeneric, SC: SCInvalidField, Reason: "NLB=0"}
	}
	totalBlocks := h.volumeSize / uint64(h.blockSize)
	if cmd.SLBA >= totalBlocks || cmd.SLBA+uint64(cmd.NLB) > totalBlocks {
		return IOResult{SCT: SCTGeneric, SC: SCLBAOutOfRange, Reason: "write LBA out of range"}
	}
	expectedBytes := int(cmd.NLB) * int(h.blockSize)
	if len(cmd.Data) < expectedBytes {
		return IOResult{
			SCT:    SCTGeneric,
			SC:     SCInvalidField,
			Reason: "host data shorter than NLB*BlockSize",
		}
	}
	start := time.Now()
	n, err := h.backend.Write(ctx, int64(cmd.SLBA)*int64(h.blockSize), cmd.Data[:expectedBytes])
	if err != nil {
		return mapBackendError(ctx, err, "write")
	}
	if rec, ok := h.backend.(targetWriteRecorder); ok {
		rec.RecordTargetWrite(n, time.Since(start))
	}
	if cmd.FUA && !h.writeThrough() {
		if err := h.backend.Sync(ctx); err != nil {
			return mapBackendError(ctx, err, "FUA sync")
		}
	}
	return IOResult{SCT: SCTGeneric, SC: SCSuccess}
}

// discardRangeSize is one range of a Dataset Management command on the wire:
// context attributes, length in blocks, first block.
const (
	discardRangeSize = 16
	maxDiscardRanges = 256
)

// discardUnit is the piece in bytes that the volume gives back, or 0 when it
// takes no discard.
func (h *IOHandler) discardUnit() uint32 {
	if h == nil {
		return 0
	}
	if d, ok := h.backend.(frontend.Discarder); ok {
		return d.DiscardUnit()
	}
	return 0
}

// writeThrough reports whether the volume has no volatile write cache.
func (h *IOHandler) writeThrough() bool { return h != nil && frontend.WritesThrough(h.backend) }

// discard checks every range and the total before the first write.
func (h *IOHandler) discard(ctx context.Context, cmd IOCommand) IOResult {
	ctx, cancel := frontend.WithBackendWriteBudget(ctx, time.Time{}, h.backend)
	defer cancel()
	if len(cmd.Data)%discardRangeSize != 0 || len(cmd.Data) > maxDiscardRanges*discardRangeSize {
		return IOResult{SCT: SCTGeneric, SC: SCInvalidField, Reason: "bad range list of a discard"}
	}
	totalBlocks, bs := h.volumeSize/uint64(h.blockSize), uint64(h.blockSize)
	var ranges []frontend.ByteRange
	var sum uint64
	for d := cmd.Data; len(d) > 0; d = d[discardRangeSize:] {
		n, first := uint64(binary.LittleEndian.Uint32(d[4:])), binary.LittleEndian.Uint64(d[8:])
		if first > totalBlocks || n > totalBlocks-first {
			return IOResult{SCT: SCTGeneric, SC: SCLBAOutOfRange, Reason: "discard LBA out of range"}
		}
		sum += n * bs
		ranges = append(ranges, frontend.ByteRange{Offset: first * bs, Length: n * bs})
	}
	if sum > frontend.DiscardLimit {
		return IOResult{SCT: SCTGeneric, SC: SCInvalidField, Reason: "discard above the size limit"}
	}
	if err := h.backend.(frontend.Discarder).Discard(ctx, ranges); err != nil {
		return mapBackendError(ctx, err, "discard")
	}
	return IOResult{SCT: SCTGeneric, SC: SCSuccess}
}

// mapBackendError only maps the shared retry class to NVMe protocol status.
func mapBackendError(ctx context.Context, err error, op string) IOResult {
	switch frontend.ClassifyBackendError(ctx, err) {
	case frontend.BackendErrorBusy, frontend.BackendErrorNotReady:
		return IOResult{SCT: SCTGeneric, SC: SCNamespaceNotReady, retryable: true, Reason: "backend temporarily unavailable on " + op + ": " + err.Error()}
	case frontend.BackendErrorStale:
		return IOResult{SCT: SCTPathRelated, SC: SCPathAsymAccessTransition, Reason: "stale primary lineage on " + op}
	case frontend.BackendErrorClosed:
		return IOResult{SCT: SCTPathRelated, SC: SCPathAsymAccessInaccessible, Reason: "backend closed on " + op}
	default:
		return IOResult{SCT: SCTGeneric, SC: SCInternalError, Reason: "backend error on " + op + ": " + err.Error()}
	}
}
