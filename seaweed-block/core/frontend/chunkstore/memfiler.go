package chunkstore

// MemFiler is an in-memory Filer for development and for tests outside this
// package: exclusive create, conditional update and delete on extended
// attributes, and name-ordered listing of one directory's children.
//
// It is a fake of the layer below and passes the filer contract suite
// (contract_suite_test.go) that a real filer passes. By default it behaves
// as it always has; these modes model what a real filer does and a test can
// switch on:
//   - Blobs: chunk payloads stored by fid, so it can serve a LayoutStore's
//     blobs. Chunks an entry drops (delete, an update or a plain create over
//     it) are freed, as the filer's deletion queue frees them.
//   - SetFreeDelay / FlushFrees: the free happens later, not at once (the
//     filer polls its deletion queue); a read by fid in between succeeds.
//   - ApplyAfterDeadline: a mutation is applied but its caller only sees its
//     deadline pass (a reply lost after the filer applied the request).
//   - SetCap / Vacuum: a byte or object cap; a put past it is refused with
//     the filer's full-store text, as storage.ErrChunkRemoteFull. A deleted
//     chunk is unreadable at once but keeps its room until Vacuum, as a
//     volume's size does not shrink until it is compacted.
//   - SetTopology / CopyRacks: puts ask for a number of copies, each in its
//     own rack, on servers in the given racks; with too few racks (none at
//     all included) a put is refused, or placed with fewer copies (at least
//     two) under degraded growth.
//
// As the filer, creating an entry makes its missing parent directories and
// promotes a regular file in their place to a directory; a plain create
// never changes an entry's type; and a non-recursive delete of a directory
// with children is refused.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

type MemFiler struct {
	mu sync.Mutex
	e  map[string]*filerpb.Entry

	// blobs holds the readable chunk payloads by fid. occupiedBytes and
	// occupiedObjects count what the volumes hold: a deleted chunk leaves
	// blobs at once but stays counted until Vacuum.
	blobs           map[string][]byte
	occupiedBytes   int64
	occupiedObjects int
	needle          uint64
	// freeDelay: 0 frees a dropped chunk at once, > 0 after that long,
	// < 0 only on FlushFrees. frees is the queue of dropped chunks.
	freeDelay time.Duration
	frees     []memFree
	// lateReplies: how many next mutations apply but answer only the
	// caller's deadline.
	lateReplies int
	// lateApplied: when the last such mutation was applied.
	lateApplied time.Time
	// capBytes, capObjects: the store's capacity (0: none).
	capBytes   int64
	capObjects int
	// topoRacks: the rack of each volume server up (nil: no placement;
	// empty: no server up); degradedGrowth: place with fewer racks when they
	// are too few.
	topoRacks      []string
	topoCopies     int
	degradedGrowth bool
	// unplaceableWaits: an assign the topology cannot place is not refused;
	// it waits out the caller's deadline (SetUnplaceableWaits).
	unplaceableWaits bool
	// assignHangs: every assign waits out the caller's deadline, placeable
	// or not (SetAssignHangs).
	assignHangs bool
	copies         map[string][]string
}

type memFree struct {
	fid string
	due time.Time // zero: only on FlushFrees
}

// NewMemFiler returns an empty MemFiler.
func NewMemFiler() *MemFiler {
	return &MemFiler{e: map[string]*filerpb.Entry{}, blobs: map[string][]byte{}}
}

var (
	_ Filer               = (*MemFiler)(nil)
	_ ChunkConditionFiler = (*MemFiler)(nil)
	_ Blobs               = memBlobs{}
)

// memFullText is the text a filer answers an assign with when the store has
// no writable volume and no free slot to grow one (SeaweedFS master,
// weed/server/master_grpc_server_assign.go, relayed by the filer).
const memFullText = "assign volume: No writable volumes and no free volumes left for {\"replication\":\"000\"}"

// memUnplaceableText stands for a master's answer to an assign whose replica
// placement the topology cannot hold, without free-slot exhaustion (the
// master's growth reports e.g. "Only has 2 racks, not enough for 3."; the
// exact relayed text differs by version, which the contract suite records).
const memUnplaceableText = "assign volume: No writable volumes: Only has too few racks for the replica placement"

// restorableModeBits are the permission bits a made parent directory takes
// from its child (weed/filer/filer.go).
const restorableModeBits = os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky

// memPrefixObjectKey marks a file the filer promoted to a directory
// (weed/s3api/s3_constants SeaweedFSPrefixObject).
const memPrefixObjectKey = "x-seaweedfs-prefix-object"

// memDegradedMinCopies is the fewest copies degraded growth leaves
// (weed/topology/volume_growth_degraded.go degradedGrowthMinCopies).
const memDegradedMinCopies = 2

// SetTopology makes every later put ask for copies copies, each in its own
// rack (placement 0(copies-1)0: 010 for two, 020 for three), on volume
// servers in racks (one element per server up; nil: no placement, the
// default; empty: no server up, so nothing can be placed). When the racks
// cannot hold it the put is refused as unplaceable
// (not a full store), unless degradedGrowth finds a placement with fewer
// copies, never fewer than two, as a master with degraded growth does: so a
// two-copy placement never degrades.
func (m *MemFiler) SetTopology(racks []string, copies int, degradedGrowth bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.topoRacks = nil
	if racks != nil {
		m.topoRacks = append([]string{}, racks...)
	}
	m.topoCopies = copies
	m.degradedGrowth = degradedGrowth
}

// CopyRacks names the rack of each copy of fid placed under SetTopology.
func (m *MemFiler) CopyRacks(fid string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.copies[fid]...)
}

// placeLocked picks the racks of a put's copies (nil: no topology).
func (m *MemFiler) placeLocked() ([]string, error) {
	if m.topoRacks == nil {
		return nil, nil
	}
	var order []string
	servers := map[string]int{}
	for _, r := range m.topoRacks {
		if servers[r] == 0 {
			order = append(order, r)
		}
		servers[r]++
	}
	// place puts one copy in each of 1+otherRacks racks plus sameRack more
	// in the first rack with room, as a placement of DiffRackCount
	// otherRacks and SameRackCount sameRack.
	place := func(otherRacks, sameRack int) []string {
		if len(order) < otherRacks+1 {
			return nil
		}
		for i, main := range order {
			if servers[main] < sameRack+1 {
				continue
			}
			out := make([]string, 0, otherRacks+sameRack+1)
			for k := 0; k <= sameRack; k++ {
				out = append(out, main)
			}
			for j, r := range order {
				if len(out) == otherRacks+sameRack+1 {
					break
				}
				if j != i {
					out = append(out, r)
				}
			}
			return out
		}
		return nil
	}
	if out := place(m.topoCopies-1, 0); out != nil {
		return out, nil
	}
	if m.degradedGrowth {
		// degradedPlacements: fewer copies first by count, then the most
		// racks, never below the minimum.
		for total := m.topoCopies - 1; total >= memDegradedMinCopies; total-- {
			for other := total - 1; other >= 0; other-- {
				if out := place(other, total-1-other); out != nil {
					return out, nil
				}
			}
		}
	}
	if m.unplaceableWaits {
		return nil, fmt.Errorf("chunkstore: assign: %w", context.DeadlineExceeded)
	}
	return nil, assignErr("chunkstore: assign", errors.New(memUnplaceableText))
}

// SetUnplaceableWaits makes an assign the topology cannot place answer the
// caller's deadline instead of a refusal, as a released master (4.52 and
// 4.56, measured) does: it retries volume growth until the caller gives up
// (weed/server/master_grpc_server_assign.go sheds ResourceExhausted, which
// the filer's assign client retries).
func (m *MemFiler) SetUnplaceableWaits(on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unplaceableWaits = on
}

// SetAssignHangs makes every assign wait out the caller's deadline whatever
// the topology: a filer or master that stopped answering, which a caller
// sees exactly as it sees a master retrying an unplaceable assign's growth.
func (m *MemFiler) SetAssignHangs(on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.assignHangs = on
}

// SetFreeDelay sets when a chunk an entry drops is freed: 0 at once (the
// default), d > 0 after d (checked on every call), d < 0 only on FlushFrees.
func (m *MemFiler) SetFreeDelay(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.freeDelay = d
}

// FlushFrees frees every queued chunk now, as the filer's deletion loop does
// when it runs.
func (m *MemFiler) FlushFrees() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, f := range m.frees {
		m.dropBlob(f.fid)
	}
	m.frees = nil
}

// ApplyAfterDeadline arms the next n mutations (create, update, delete): each
// is applied, then its reply is held until the caller's context ends and the
// caller gets the context's gRPC status (DeadlineExceeded), as a filer whose
// reply arrives after the caller's deadline. A context with no deadline gets
// DeadlineExceeded at once.
func (m *MemFiler) ApplyAfterDeadline(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lateReplies = n
}

// SetCap sets the store's capacity in bytes and in objects (0: no limit). A
// put that would pass it is refused with the filer's full-store answer,
// which matches storage.ErrChunkRemoteFull. A freed or deleted chunk gives
// its room back only on Vacuum: a SeaweedFS volume's size does not shrink
// when a needle is deleted, only when the volume is compacted.
func (m *MemFiler) SetCap(maxBytes int64, maxObjects int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.capBytes, m.capObjects = maxBytes, maxObjects
}

// Vacuum compacts the store now, as a volume vacuum does: the room of every
// chunk deleted so far comes back. Chunks queued for a late free are not
// deleted yet and keep theirs.
func (m *MemFiler) Vacuum() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked()
	m.occupiedBytes, m.occupiedObjects = 0, len(m.blobs)
	for _, b := range m.blobs {
		m.occupiedBytes += int64(len(b))
	}
}

// Blobs returns the chunk store that goes with this filer: its fids are the
// ones the filer frees when an entry drops them.
func (m *MemFiler) Blobs() Blobs { return memBlobs{m} }

// reapLocked frees the queued chunks whose delay has passed.
func (m *MemFiler) reapLocked() {
	if len(m.frees) == 0 {
		return
	}
	now := time.Now()
	kept := m.frees[:0]
	for _, f := range m.frees {
		if !f.due.IsZero() && !now.Before(f.due) {
			m.dropBlob(f.fid)
			continue
		}
		kept = append(kept, f)
	}
	m.frees = kept
}

// dropBlob deletes a chunk: unreadable at once, its room still occupied
// until Vacuum.
func (m *MemFiler) dropBlob(fid string) {
	delete(m.blobs, fid)
	delete(m.copies, fid)
}

// dropChunksLocked queues for freeing the chunks of old that next does not
// list (next nil: all of them), as the filer's garbage of an update. Like
// the filer (weed/filer/filechunks.go DoMinusChunks) it decides by identity
// membership: a fid next still names is kept however often old listed it,
// and a dropped fid is freed once. The conditional-write predicate keeps its
// multiset equality (IF_CHUNKS_EQUAL) elsewhere.
func (m *MemFiler) dropChunksLocked(old, next *filerpb.Entry) {
	if old == nil {
		return
	}
	keep := map[string]bool{}
	for _, f := range entryFids(next) {
		keep[f] = true
	}
	for _, f := range entryFids(old) {
		if keep[f] {
			continue
		}
		keep[f] = true // free each dropped fid once
		switch {
		case m.freeDelay == 0:
			m.dropBlob(f)
		case m.freeDelay < 0:
			m.frees = append(m.frees, memFree{fid: f})
		default:
			m.frees = append(m.frees, memFree{fid: f, due: time.Now().Add(m.freeDelay)})
		}
	}
}

// lateAppliedAt is when the last mutation ApplyAfterDeadline armed was
// applied (zero: none yet).
func (m *MemFiler) lateAppliedAt() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lateApplied
}

// endLocked ends a mutation: a late one records when it was applied.
func (m *MemFiler) endLocked(late bool) {
	if late {
		m.lateApplied = time.Now()
	}
}

// beginLocked starts a mutation: it reaps due frees and reports whether this
// mutation's reply is to be lost.
func (m *MemFiler) beginLocked() (late bool) {
	m.reapLocked()
	if m.lateReplies > 0 {
		m.lateReplies--
		return true
	}
	return false
}

// lateReply waits out the caller's context and returns what a gRPC client
// returns then, wrapped as the SWFS client wraps an unclassified error.
func lateReply(ctx context.Context, op, dir, name string) error {
	if _, ok := ctx.Deadline(); ok {
		<-ctx.Done()
	}
	cause := ctx.Err()
	if cause == nil {
		cause = context.DeadlineExceeded
	}
	return fmt.Errorf("chunkstore: %s %s/%s: %w", op, dir, name, status.FromContextError(cause).Err())
}

func (m *MemFiler) LookupEntry(_ context.Context, dir, name string) (*filerpb.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked()
	e, ok := m.e[path.Join(dir, name)]
	if !ok {
		return nil, ErrNotFound
	}
	return proto.Clone(e).(*filerpb.Entry), nil
}

func (m *MemFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	m.mu.Lock()
	late := m.beginLocked()
	err := m.createLocked(dir, e, oExcl)
	m.endLocked(late)
	m.mu.Unlock()
	if late {
		return lateReply(ctx, "create", dir, e.GetName())
	}
	return err
}

func (m *MemFiler) createLocked(dir string, e *filerpb.Entry, oExcl bool) error {
	p := path.Join(dir, e.GetName())
	old, ok := m.e[p]
	if ok && oExcl {
		return ErrExists
	}
	// A plain create over an entry is the filer's update, which refuses to
	// change the entry's type (weed/filer/filer.go updateEntry), answered
	// in CreateEntryResponse with its code, as SWFS reports it.
	if ok && old.GetIsDirectory() != e.GetIsDirectory() {
		text, code := "existing entry is a directory", filerpb.FilerError_EXISTING_IS_DIRECTORY
		if !old.GetIsDirectory() {
			text, code = "existing entry is a file", filerpb.FilerError_EXISTING_IS_FILE
		}
		return fmt.Errorf("chunkstore: create %s/%s: update entry %s: %s: %s (%s)", dir, e.GetName(), p, p, text, code)
	}
	m.e[p] = proto.Clone(e).(*filerpb.Entry)
	m.dropChunksLocked(old, e)
	m.ensureParentsLocked(path.Dir(p), e)
	return nil
}

// ensureParentsLocked makes every missing directory from d up, as the
// filer's ensureParentDirectoryEntry: a directory entry with the child's
// permission bits plus 0111, the child's owner and the current time. A
// regular file in the way is promoted to a directory in place: it keeps
// its chunks, content and extended values, takes its own permission bits
// plus 0111, and gets the filer's prefix-object mark. (The filer also
// clears a symlink target and a TTL, which this subset of the entry does
// not carry.)
func (m *MemFiler) ensureParentsLocked(d string, child *filerpb.Entry) {
	ca := child.GetAttributes()
	now := time.Now().Unix()
	for ; d != "/" && d != "." && d != ""; d = path.Dir(d) {
		if cur, ok := m.e[d]; ok {
			if !cur.GetIsDirectory() {
				cur.IsDirectory = true
				if cur.Attributes == nil {
					cur.Attributes = &filerpb.FuseAttributes{}
				}
				cur.Attributes.FileMode = uint32(os.ModeDir | os.FileMode(cur.Attributes.GetFileMode())&restorableModeBits | 0o111)
				if cur.Extended == nil {
					cur.Extended = map[string][]byte{}
				}
				cur.Extended[memPrefixObjectKey] = []byte("true")
			}
			return
		}
		m.e[d] = &filerpb.Entry{Name: path.Base(d), IsDirectory: true, Attributes: &filerpb.FuseAttributes{
			Mtime: now, Crtime: now,
			FileMode: uint32(os.ModeDir | os.FileMode(ca.GetFileMode())&restorableModeBits | 0o111),
			Uid:      ca.GetUid(),
			Gid:      ca.GetGid(),
		}}
	}
}

func (m *MemFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	m.mu.Lock()
	late := m.beginLocked()
	err := m.updateLocked(dir, e, expected, nil)
	m.endLocked(late)
	m.mu.Unlock()
	if late {
		return lateReply(ctx, "update", dir, e.GetName())
	}
	return err
}

// UpdateEntryIfChunks is UpdateEntry that also requires the stored chunk
// fids to equal fids as a multiset, as the filer's IF_CHUNKS_EQUAL does.
func (m *MemFiler) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	if fids == nil {
		fids = []string{}
	}
	m.mu.Lock()
	late := m.beginLocked()
	err := m.updateLocked(dir, e, expected, fids)
	m.endLocked(late)
	m.mu.Unlock()
	if late {
		return lateReply(ctx, "update", dir, e.GetName())
	}
	return err
}

// updateLocked applies e if expected holds and, when fids is not nil, the
// stored chunk fids equal fids.
func (m *MemFiler) updateLocked(dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	p := path.Join(dir, e.GetName())
	cur, ok := m.e[p]
	if !ok {
		return ErrNotFound
	}
	if !extendedMatch(cur, expected) || (fids != nil && !fidsEqual(entryFids(cur), fids)) {
		return ErrPrecondition
	}
	m.e[p] = proto.Clone(e).(*filerpb.Entry)
	m.dropChunksLocked(cur, e)
	return nil
}

func (m *MemFiler) ListEntries(_ context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked()
	// The filer trims one trailing slash from the listed directory
	// (weed/filer/filer_search.go StreamListDirectoryEntries).
	if len(dir) > 1 {
		dir = strings.TrimSuffix(dir, "/")
	}
	// As a filer does, a directory that holds entries lists as a child of
	// its parent even when no entry was created for it.
	seen := map[string]bool{}
	var names []string
	for p := range m.e {
		name := memChildOf(dir, p)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		if strings.HasPrefix(name, prefix) && name > startAfter {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if limit > 0 && uint32(len(names)) > limit {
		names = names[:limit]
	}
	out := make([]*filerpb.Entry, 0, len(names))
	for _, n := range names {
		if e, ok := m.e[path.Join(dir, n)]; ok {
			out = append(out, proto.Clone(e).(*filerpb.Entry))
		} else {
			out = append(out, &filerpb.Entry{Name: n, IsDirectory: true})
		}
	}
	return out, nil
}

// memChildOf returns the child of dir on the way to p ("" when p is not
// under dir): p's own name when p is directly in dir, else the directory
// between.
func memChildOf(dir, p string) string {
	rest, ok := strings.CutPrefix(p, strings.TrimSuffix(dir, "/")+"/")
	if !ok || rest == "" {
		return ""
	}
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		return rest[:i]
	}
	return rest
}

// DeleteEntry follows Filer: an unconditional delete of a missing entry
// succeeds; a conditional one (expected not empty) is ErrPrecondition, as
// the filer cannot read the entry it is asked to check.
func (m *MemFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	m.mu.Lock()
	late := m.beginLocked()
	err := m.deleteLocked(dir, name, expected)
	m.endLocked(late)
	m.mu.Unlock()
	if late {
		return lateReply(ctx, "delete", dir, name)
	}
	return err
}

func (m *MemFiler) deleteLocked(dir, name string, expected map[string][]byte) error {
	p := path.Join(dir, name)
	cur, ok := m.e[p]
	if !ok {
		if len(expected) > 0 {
			return ErrPrecondition
		}
		return nil
	}
	if !extendedMatch(cur, expected) {
		return ErrPrecondition
	}
	if cur.GetIsDirectory() {
		for k := range m.e {
			if path.Dir(k) == p {
				// The filer's answer in DeleteEntryResponse.Error, as SWFS
				// reports it.
				return fmt.Errorf("chunkstore: delete %s/%s: fail to delete non-empty folder: %s", dir, name, p)
			}
		}
	}
	delete(m.e, p)
	m.dropChunksLocked(cur, nil)
	return nil
}

func extendedMatch(e *filerpb.Entry, expected map[string][]byte) bool {
	for k, v := range expected {
		if string(e.GetExtended()[k]) != string(v) {
			return false
		}
	}
	return true
}

// memBlobs is MemFiler's chunk store (Blobs plus DeleteBlob, as SWFS).
type memBlobs struct{ m *MemFiler }

// assignOnly is a put's assign step alone, for size bytes: nil when a put
// would get a volume, else the refusal the put would answer. Nothing is
// stored.
func (m *MemFiler) assignOnly(size int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked()
	_, err := m.assignLocked(size)
	return err
}

// assignLocked is the assign of a put of size bytes: refused past the cap,
// as a full SeaweedFS store answers it, or when the topology cannot place
// it; else the racks of its copies.
func (m *MemFiler) assignLocked(size int) ([]string, error) {
	if m.assignHangs {
		return nil, fmt.Errorf("chunkstore: assign: %w", context.DeadlineExceeded)
	}
	if (m.capObjects > 0 && m.occupiedObjects+1 > m.capObjects) || (m.capBytes > 0 && m.occupiedBytes+int64(size) > m.capBytes) {
		return nil, assignErr("chunkstore: assign", errors.New(memFullText))
	}
	return m.placeLocked()
}

// Put stores data under a new fid, or refuses as its assign does.
func (b memBlobs) Put(_ context.Context, data []byte) (string, error) {
	m := b.m
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked()
	racks, err := m.assignLocked(len(data))
	if err != nil {
		return "", err
	}
	if m.blobs == nil {
		m.blobs = map[string][]byte{}
	}
	m.needle++
	fid := fmt.Sprintf("1,%x00000000", m.needle)
	m.blobs[fid] = append([]byte(nil), data...)
	if racks != nil {
		if m.copies == nil {
			m.copies = map[string][]string{}
		}
		m.copies[fid] = racks
	}
	m.occupiedBytes += int64(len(data))
	m.occupiedObjects++
	return fid, nil
}

// Get returns the payload; a freed or unknown fid is ErrBlobNotFound, as a
// volume server's 404.
func (b memBlobs) Get(_ context.Context, fid string) ([]byte, error) {
	m := b.m
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapLocked()
	d, ok := m.blobs[fid]
	if !ok {
		return nil, fmt.Errorf("chunkstore: read %s: %w", fid, &blobNotFoundError{&blobStatusError{code: 404, host: "memfiler"}})
	}
	return append([]byte(nil), d...), nil
}

// DeleteBlob deletes a needle at once (a direct needle delete, not the
// filer's queue); an absent one is not an error. Its room comes back only
// on Vacuum.
func (b memBlobs) DeleteBlob(_ context.Context, fid string) error {
	m := b.m
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropBlob(fid)
	return nil
}
