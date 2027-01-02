package master

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/auth"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// storeAttestationFile holds every volume's last primary attestation, in
// the authority store directory; it is replaced as a whole by one atomic
// write (temp file, fsync, rename, directory fsync).
const storeAttestationFile = "store-attestations.json"

// storeAttestationFormat is the envelope the format finalize writes:
// {"format": 2, "format_level": 1, "volumes": {...}}. The file's form IS the
// cluster's format level: v1.0.x's bare map is level 0, the envelope level
// 1. A v1.0.x master decodes the file as a bare map of volume records, so
// the number under "format" fails its whole start (before any listener or
// authority publication): the finalize's one durable write raises the level
// and fences v1.0.x masters together.
const storeAttestationFormat = 2

type storeAttestationEnvelope struct {
	Format      int                       `json:"format"`
	FormatLevel int                       `json:"format_level"`
	Volumes     map[string]attestedStores `json:"volumes"`
}

// attestedStores is one volume's last attestation: the primary line that
// made it and, per replica, the store that counted toward its write ACKs.
type attestedStores struct {
	Primary string            `json:"primary"`
	Epoch   uint64            `json:"epoch"`
	Stores  map[string]string `json:"stores"` // replica id -> store id (hex)
	// Initial is a new volume's replica set at its first bind; non-empty
	// while the volume is creating (waiting for its replicas' stores). The
	// wait itself follows the volume's current replicas (a replica replaced
	// meanwhile is not waited for); it is cleared, for good, the first time
	// every current replica has a recorded store.
	Initial []string `json:"initial,omitempty"`
	// AwaitingFirstReady: every initial store is attested, but creation has
	// not ended: neither has the primary answered ready nor a survivor
	// answered that it holds a write of the current line. Set in the same
	// write that clears Initial, cleared for good by the first of the two
	// (creation ended). A record written before this field existed has none,
	// so an established volume is never reopened.
	AwaitingFirstReady bool `json:"awaiting_first_ready,omitempty"`
	// DeleteWithoutAck: a delete without the holder's acknowledgement was
	// admitted while the volume's stores were still awaited (stage 1),
	// written before the delete's reservation. It freezes the record in
	// stage 1: the wait never ends after it, so the primary, whose
	// assignment keeps awaiting the stores, never serves.
	DeleteWithoutAck bool `json:"delete_without_ack,omitempty"`
}

// storeAttestations is the master's record of which store each replica
// counted toward write ACKs with, as the volume's primary attested it. It
// is the reference a promotion's probed store must equal: a replica's own
// report of its store never sets it, so a replaced store (an empty disk
// with a new superblock) is not taken for the store that acknowledged.
type storeAttestations struct {
	mu   sync.Mutex
	path string // "" = memory only
	vols map[string]attestedStores
	// enveloped: the file on disk is the envelope, so the cluster's format
	// level is 1 (persist then keeps that form; finalize writes it first).
	enveloped bool
	// onDisk: the file existed when the master loaded it.
	onDisk bool
	// changed[vol] is closed (and dropped) when vol's record changes or a
	// replica of vol reports again. It has its own lock: mu is held during a
	// write to disk, and a heartbeat does not wait for one.
	watchMu sync.Mutex
	changed map[string]chan struct{}
}

func loadStoreAttestations(dir string) (*storeAttestations, error) {
	s := &storeAttestations{vols: map[string]attestedStores{}, changed: map[string]chan struct{}{}}
	if dir == "" {
		return s, nil
	}
	s.path = filepath.Join(dir, storeAttestationFile)
	b, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("store attestations: %w", err)
	}
	vols, enveloped, err := decodeStoreAttestations(b)
	if err != nil {
		return nil, fmt.Errorf("store attestations %s: %w", s.path, err)
	}
	s.vols, s.enveloped, s.onDisk = vols, enveloped, true
	return s, nil
}

// newClusterAtStart says a starting master holds no prior state in any of
// its stores: no authority record reloaded or skipped, no attestation file,
// and empty lifecycle stores. Only then does it start at the current format
// level (FormatGate Init); any existing state reads its own level
// (an upgrade starts at 0; an empty authority store over an existing
// inventory is not new).
func newClusterAtStart(reloaded, skipped int, attestationAbsent, lifecycleEmpty bool) bool {
	return reloaded == 0 && skipped == 0 && attestationAbsent && lifecycleEmpty
}

// empty says the lifecycle stores hold no volume, node, placement, workspace
// binding or deletion reservation (admitted or committed); nil stores (a
// master without a lifecycle store) hold none. A binding store that cannot
// tell counts as not empty.
func (s *LifecycleStores) empty() bool {
	if s == nil {
		return true
	}
	bindings, ok := s.WorkspaceBindings.(interface{ Empty() bool })
	return len(s.Volumes.ListVolumes()) == 0 && len(s.Nodes.ListNodes()) == 0 &&
		len(s.Placements.ListPlacements()) == 0 && s.Deletions.Empty() &&
		ok && bindings.Empty()
}

// absent says the master found no attestation file at its start (a durable
// store, nothing attested yet in any form).
func (s *storeAttestations) absent() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.path != "" && !s.onDisk && len(s.vols) == 0
}

// decodeStoreAttestations reads either form: the envelope (a number under
// "format": this master reads format 2 only) or v1.0.x's bare map.
func decodeStoreAttestations(b []byte) (map[string]attestedStores, bool, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(b, &probe); err != nil {
		return nil, false, err
	}
	if raw, ok := probe["format"]; ok {
		var format int
		if json.Unmarshal(raw, &format) == nil {
			if format != storeAttestationFormat {
				return nil, false, fmt.Errorf("format %d, this master reads format %d", format, storeAttestationFormat)
			}
			var env storeAttestationEnvelope
			if err := json.Unmarshal(b, &env); err != nil {
				return nil, false, err
			}
			// The volumes are an explicit object ({} when there are none):
			// whatever left the decoded map nil (missing, null, a later key of
			// another case) is refused, never read as no attestations.
			if env.Volumes == nil {
				return nil, false, fmt.Errorf("format %d without a volumes object", format)
			}
			// format_level is 1 (an envelope written before the level was
			// recorded in it says nothing, and is level 1 too); anything else
			// is refused: the level never drops.
			if lv, ok := probe["format_level"]; ok && string(bytes.TrimSpace(lv)) != "1" {
				return nil, false, fmt.Errorf("format %d with format_level %s, this master reads level 1", format, bytes.TrimSpace(lv))
			}
			return env.Volumes, true, nil
		}
	}
	var vols map[string]attestedStores
	if err := json.Unmarshal(b, &vols); err != nil {
		return nil, false, err
	}
	if vols == nil {
		// v1.0.x read a null file as no attestations; so does this master,
		// and the envelope it migrates to says {} explicitly.
		vols = map[string]attestedStores{}
	}
	return vols, false, nil
}

// level is the cluster's format level the file holds: 1 with the envelope,
// 0 with v1.0.x's form (or no file).
func (s *storeAttestations) level() uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.enveloped {
		return 1
	}
	return 0
}

// finalize writes the envelope durably (file and directory fsync): the one
// write that raises the cluster's format level to 1 and makes a v1.0.x
// master refuse this store. At level 1 it writes nothing (already true).
// On a failed write the level stays 0 in memory; the file may hold either
// form, and the next start reads whichever it holds.
func (s *storeAttestations) finalize() (already bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.enveloped {
		return true, nil
	}
	s.enveloped = true
	if err := s.persist(s.vols); err != nil {
		var uncertain *attestationWriteUncertain
		if !errors.As(err, &uncertain) {
			s.enveloped = false
		}
		return false, err
	}
	return false, nil
}

// ensureEnvelope, at level 1, fsyncs the envelope (file and directory) at
// every start before the master serves anything, since an earlier start (or
// the finalize) may have renamed it in and then failed its directory fsync.
// At level 0 it does nothing: the file stays v1.0.x's form.
func (s *storeAttestations) ensureEnvelope() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.path == "" || !s.enveloped {
		return nil
	}
	f, err := os.OpenFile(s.path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("store attestations: %w", err)
	}
	serr := f.Sync()
	if cerr := f.Close(); serr == nil {
		serr = cerr
	}
	if serr != nil {
		return fmt.Errorf("store attestations: fsync: %w", serr)
	}
	return syncAttestationDir(filepath.Dir(s.path))
}

// syncAttestationDir fsyncs the attestation file's directory (the commit of
// its rename). A variable so a test can fail it.
var syncAttestationDir = func(dir string) error {
	if runtime.GOOS == "windows" {
		return nil // a directory cannot be fsynced there; the rename is the commit
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("store attestations: directory: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("store attestations: directory fsync: %w", err)
	}
	return nil
}

// lookup returns the store a primary of the volume last attested for
// replica; false when none ever did. A replica dropped from the write-ACK
// set since keeps it.
func (s *storeAttestations) lookup(volumeID, replicaID string) (storage.StoreID, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.vols[volumeID].Stores[replicaID]
	if !ok {
		return storage.StoreID{}, false
	}
	var id storage.StoreID
	b, err := hex.DecodeString(h)
	if err != nil || len(b) != len(id) {
		return storage.StoreID{}, false
	}
	copy(id[:], b)
	return id, !id.IsZero()
}

// watch returns a channel closed at the next change of volumeID's record.
func (s *storeAttestations) watch(volumeID string) <-chan struct{} {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	ch, ok := s.changed[volumeID]
	if !ok {
		ch = make(chan struct{})
		s.changed[volumeID] = ch
	}
	return ch
}

// wake makes volumeID's subscribers get its current assignment again.
func (s *storeAttestations) wake(volumeID string) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if ch, ok := s.changed[volumeID]; ok {
		close(ch)
		delete(s.changed, volumeID)
	}
}

// open records a new volume's initial replicas at its first bind, so its
// primary serves nothing until each has an attested store. A volume that
// already has a record (or an attestation) is left as it is: only a volume
// the master binds for the first time waits.
func (s *storeAttestations) open(volumeID string, replicas []string) error {
	if len(replicas) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, had := s.vols[volumeID]; had {
		return nil
	}
	vols := make(map[string]attestedStores, len(s.vols)+1)
	for k, v := range s.vols {
		vols[k] = v
	}
	vols[volumeID] = attestedStores{Stores: map[string]string{}, Initial: append([]string(nil), replicas...)}
	if err := s.persist(vols); err != nil {
		return err
	}
	s.vols = vols
	s.wake(volumeID)
	return nil
}

// awaited reports, for a volume still creating, how many of its current
// replicas have no recorded store yet and how many it has; 0, 0 once the
// volume left creating (or never waited). When nothing is awaited any more
// the creation wait is cleared durably, so a later replacement of a
// replica never closes the volume again.
func (s *storeAttestations) awaited(volumeID string, current []string) (waiting, replicas int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, had := s.vols[volumeID]
	if !had || len(v.Initial) == 0 {
		return 0, 0
	}
	for _, id := range current {
		if _, ok := v.Stores[id]; !ok {
			waiting++
		}
	}
	if waiting > 0 || len(current) == 0 {
		return waiting, len(current)
	}
	if v.DeleteWithoutAck {
		// A delete without acknowledgement froze the wait: it never ends.
		return 1, len(current)
	}
	vols := make(map[string]attestedStores, len(s.vols))
	for k, x := range s.vols {
		vols[k] = x
	}
	v.Initial = nil
	v.AwaitingFirstReady = true // creation ends at the primary's first ready answer
	vols[volumeID] = v
	if err := s.persist(vols); err != nil {
		// Not recorded: the volume stays in its wait (reported as one store
		// awaited) until the end of the wait is durable; the next call
		// retries the write. Releasing it here would end creation with no
		// durable record of its next stage.
		return 1, len(current)
	}
	s.vols = vols
	s.wake(volumeID)
	return 0, len(current)
}

// awaitingFirstReady: the volume's stores are all attested and its creation
// has not ended.
func (s *storeAttestations) awaitingFirstReady(volumeID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, had := s.vols[volumeID]
	return had && v.AwaitingFirstReady
}

// noteFirstReady records, durably and for good, that the volume's creation
// ended, and reports whether this call ended it. onEnd (may be nil) runs then,
// under the lock: before any caller can see that creation ended.
func (s *storeAttestations) noteFirstReady(volumeID string, onEnd func()) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, had := s.vols[volumeID]
	if !had || !v.AwaitingFirstReady {
		return false, nil
	}
	vols := make(map[string]attestedStores, len(s.vols))
	for k, x := range s.vols {
		vols[k] = x
	}
	v.AwaitingFirstReady = false
	vols[volumeID] = v
	if err := s.persist(vols); err != nil {
		return false, err
	}
	s.vols = vols
	if onEnd != nil {
		onEnd()
	}
	s.wake(volumeID)
	return true, nil
}

// markDeleteWithoutAck admits, durably, a delete without the holder's
// acknowledgement of a volume whose stores are still awaited (stage 1: its
// primary has served nothing), in the same lock as the end of the wait:
// the wait cannot end between the check and the mark, and never ends after
// it. false: the volume is past stage 1 (or never waited), and the
// ordinary delete, refused while a lease is live, applies.
func (s *storeAttestations) markDeleteWithoutAck(volumeID string, current []string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, had := s.vols[volumeID]
	if !had || len(v.Initial) == 0 {
		return false, nil
	}
	if v.DeleteWithoutAck {
		return true, nil
	}
	waiting := 0
	for _, id := range current {
		if _, ok := v.Stores[id]; !ok {
			waiting++
		}
	}
	if waiting == 0 || len(current) == 0 {
		return false, nil // every store recorded: the wait ends at its next read
	}
	vols := make(map[string]attestedStores, len(s.vols))
	for k, x := range s.vols {
		vols[k] = x
	}
	v.DeleteWithoutAck = true
	vols[volumeID] = v
	if err := s.persist(vols); err != nil {
		return false, err
	}
	s.vols = vols
	s.wake(volumeID)
	return true, nil
}

// deleteWithoutAck: a delete without the holder's acknowledgement was
// admitted for the volume.
func (s *storeAttestations) deleteWithoutAck(volumeID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vols[volumeID].DeleteWithoutAck
}

// record merges att into the volume's record, in one write: each replica it
// names gets that store as its reference; a replica it does not name keeps
// its last one. An attestation from a lower epoch than the recorded one is
// ignored (a deposed primary's late report); an unchanged one writes
// nothing.
func (s *storeAttestations) record(att *control.StoreAttestation) error {
	next := attestedStores{Primary: att.GetReplicaId(), Epoch: att.GetEpoch(), Stores: map[string]string{}}
	for _, st := range att.GetStores() {
		var id storage.StoreID
		if st.GetReplicaId() == "" || len(st.GetStoreId()) != len(id) {
			return fmt.Errorf("store attestation for %s: malformed entry %q (%d bytes)", att.GetVolumeId(), st.GetReplicaId(), len(st.GetStoreId()))
		}
		copy(id[:], st.GetStoreId())
		if id.IsZero() {
			continue
		}
		next.Stores[st.GetReplicaId()] = hex.EncodeToString(id[:])
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, had := s.vols[att.GetVolumeId()]
	if had && next.Epoch < cur.Epoch {
		return nil
	}
	// A replica the primary no longer attests keeps its last reference: it
	// may be the only holder of an acknowledged write, and only that store
	// can still prove it. A new attestation (after a rebuild) replaces it.
	for id, sid := range cur.Stores {
		if _, again := next.Stores[id]; !again {
			next.Stores[id] = sid
		}
	}
	next.Initial = cur.Initial                       // cleared only by awaited
	next.AwaitingFirstReady = cur.AwaitingFirstReady // cleared only by noteFirstReady
	next.DeleteWithoutAck = cur.DeleteWithoutAck     // set only by markDeleteWithoutAck, never cleared
	if had && sameAttestation(cur, next) {
		return nil
	}
	vols := make(map[string]attestedStores, len(s.vols)+1)
	for k, v := range s.vols {
		vols[k] = v
	}
	vols[att.GetVolumeId()] = next
	if err := s.persist(vols); err != nil {
		return err
	}
	s.vols = vols
	s.wake(att.GetVolumeId())
	return nil
}

func sameAttestation(a, b attestedStores) bool {
	if a.Primary != b.Primary || a.Epoch != b.Epoch || len(a.Stores) != len(b.Stores) || len(a.Initial) != len(b.Initial) || a.AwaitingFirstReady != b.AwaitingFirstReady || a.DeleteWithoutAck != b.DeleteWithoutAck {
		return false
	}
	for k, v := range a.Stores {
		if b.Stores[k] != v {
			return false
		}
	}
	return true
}

func (s *storeAttestations) persist(vols map[string]attestedStores) error {
	if s.path == "" {
		return nil
	}
	if vols == nil {
		vols = map[string]attestedStores{}
	}
	var payload []byte
	var err error
	if s.enveloped {
		payload, err = json.Marshal(storeAttestationEnvelope{Format: storeAttestationFormat, FormatLevel: 1, Volumes: vols})
	} else {
		payload, err = json.Marshal(vols) // level 0: v1.0.x's form
	}
	if err != nil {
		return err
	}
	temp := s.path + ".tmp"
	f, err := os.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("store attestations: %w", err)
	}
	_, werr := f.Write(payload)
	if werr == nil {
		werr = f.Sync()
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = os.Rename(temp, s.path)
	}
	if werr != nil {
		_ = os.Remove(temp)
		return fmt.Errorf("store attestations: %w", werr)
	}
	if err := syncAttestationDir(filepath.Dir(s.path)); err != nil {
		return &attestationWriteUncertain{err}
	}
	return nil
}

// attestationWriteUncertain means the rename landed but its durability is unknown.
type attestationWriteUncertain struct{ error }

func (e *attestationWriteUncertain) Unwrap() error { return e.error }

// ingestStoreAttestation records a heartbeat's attestation when the
// reporting server holds the volume's published primary line at the
// attested epoch (the line's replica and owner). Anything else is not a
// primary's word and is dropped.
func (h *Host) ingestStoreAttestation(server string, att *control.StoreAttestation) error {
	if att == nil || h.attest == nil {
		return nil
	}
	vol := att.GetVolumeId()
	line, published := h.Publisher().PublishedAuthorityLine(vol)
	if !published || line.ReplicaID != att.GetReplicaId() || line.Epoch != att.GetEpoch() ||
		h.workspaceLineOwner(line, vol, line.ReplicaID, line.Epoch) != server {
		return nil
	}
	return h.attest.record(att)
}

// openStoreRecord records the initial replicas of a volume the master binds
// for the first time (no authority line yet): its primary serves nothing
// until each has an attested store.
func (h *Host) openStoreRecord(volumeID string) error {
	if h == nil || h.attest == nil {
		return nil
	}
	if _, bound := h.Publisher().VolumeAuthorityLine(volumeID); bound {
		return nil
	}
	return h.attest.open(volumeID, h.replicaSlotsFor(volumeID))
}

// GetReplicaStore answers a holder before it opens its local store: whether
// the volume is listed and, once its creation ended, the store recorded for
// the replica (read-only). Node-only, for the caller's own server id.
func (s *services) GetReplicaStore(ctx context.Context, q *control.GetReplicaStoreRequest) (*control.GetReplicaStoreResponse, error) {
	if err := auth.RequireNode(ctx, q.GetServerId()); err != nil {
		return nil, err
	}
	if q.GetVolumeId() == "" || q.GetReplicaId() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and replica_id are required")
	}
	// Listed: a lifecycle volume record, or a volume of the accepted topology
	// (a master run from a topology file has no lifecycle store).
	listed := false
	if stores := s.host.Lifecycle(); stores != nil {
		_, listed = stores.Volumes.GetVolumeSnapshot(q.GetVolumeId())
	}
	for _, v := range s.host.topo.Volumes {
		if v.VolumeID == q.GetVolumeId() {
			listed = true
		}
	}
	out := &control.GetReplicaStoreResponse{Listed: listed}
	if !listed {
		return out, nil
	}
	// A replicated volume's non-primary replica is rebuilt from its peers (a
	// fresh store answers no durable LSN and is not the recorded store, so it
	// never counts as a survivor or a promotion candidate). The line's
	// primary gets its own store's answer: a wiped primary must not serve.
	if len(s.host.replicaSlotsFor(q.GetVolumeId())) > 1 {
		line, bound := s.host.Publisher().VolumeAuthorityLine(q.GetVolumeId())
		if !bound || line.ReplicaID != q.GetReplicaId() {
			out.Replicated = true
			return out, nil
		}
	}
	state, id := s.host.ReplicaStoreState(q.GetVolumeId(), q.GetReplicaId())
	switch state {
	case replicaStoreUnknown:
		return nil, status.Error(codes.Unavailable, "the replica's store record is unreadable (an invalid recorded store id)")
	case replicaStoreEnded:
		out.CreationEnded = true
		if !id.IsZero() {
			out.StoreId = append([]byte(nil), id[:]...)
		}
	}
	return out, nil
}

// replicaStoreState is what a holder may do with its replica's local store.
type replicaStoreState int

const (
	// replicaStoreCreating: the replica's store may be created (it is still
	// awaited among the volume's initial stores, or the volume is not bound).
	replicaStoreCreating replicaStoreState = iota
	// replicaStoreEnded: the replica's store is its data and must be found
	// (a recorded store, or a replica past the initial set, or a bound volume
	// with no attestation record, which predates attestation).
	replicaStoreEnded
	// replicaStoreUnknown: the record cannot be read (an invalid recorded id);
	// never treated as creating.
	replicaStoreUnknown
)

// ReplicaStoreState reads, under the attestation lock, the creation fact of
// one replica's store, separately from the id lookup. A replica's store is
// recorded before its holder can acknowledge a write (the holder serves only
// once every initial store is attested), so a recorded store ends its
// creation for the store's purpose, on the RF1 path too, whatever the
// volume's first-ready state.
func (h *Host) ReplicaStoreState(volumeID, replicaID string) (replicaStoreState, storage.StoreID) {
	if h == nil || h.attest == nil {
		return replicaStoreUnknown, storage.StoreID{}
	}
	h.attest.mu.Lock()
	v, recorded := h.attest.vols[volumeID]
	var raw string
	var hasStore, awaited bool
	if recorded {
		raw, hasStore = v.Stores[replicaID]
		for _, r := range v.Initial {
			if r == replicaID {
				awaited = true
			}
		}
	}
	h.attest.mu.Unlock()
	if !recorded {
		if _, bound := h.Publisher().VolumeAuthorityLine(volumeID); bound {
			return replicaStoreEnded, storage.StoreID{}
		}
		return replicaStoreCreating, storage.StoreID{}
	}
	if hasStore {
		var id storage.StoreID
		b, err := hex.DecodeString(raw)
		if err != nil || len(b) != len(id) {
			return replicaStoreUnknown, storage.StoreID{}
		}
		copy(id[:], b)
		if id.IsZero() {
			return replicaStoreUnknown, storage.StoreID{}
		}
		return replicaStoreEnded, id
	}
	if awaited {
		return replicaStoreCreating, storage.StoreID{}
	}
	return replicaStoreEnded, storage.StoreID{}
}

// AttestedStore is the store the primary of volumeID last attested for
// replicaID (see storeAttestations).
func (h *Host) AttestedStore(volumeID, replicaID string) (storage.StoreID, bool) {
	if h == nil || h.attest == nil {
		return storage.StoreID{}, false
	}
	return h.attest.lookup(volumeID, replicaID)
}
