package lifecycle

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"time"
)

var (
	ErrInvalidNodeRegistration = errors.New("lifecycle: invalid node registration")
	ErrNodeNotFound            = errors.New("lifecycle: node not found")
)

const (
	// KubernetesNodeNameLabel lets a logical Seaweed Block server identity map
	// to the Kubernetes node that should host its generated workload.
	KubernetesNodeNameLabel   = "kubernetes.io/hostname"
	ManagementIPLabel         = "sw-block.seaweedfs.com/management-ip"
	FrontendIPLabel           = "sw-block.seaweedfs.com/frontend-ip"
	FrontendNetworkClassLabel = "sw-block.seaweedfs.com/frontend-network-class"
)

// StoragePool reports allocatable local capacity. It is placement input,
// not a create decision.
type StoragePool struct {
	PoolID     string            `json:"pool_id"`
	TotalBytes uint64            `json:"total_bytes"`
	FreeBytes  uint64            `json:"free_bytes"`
	BlockSize  uint64            `json:"block_size"`
	Labels     map[string]string `json:"labels,omitempty"`
}

// ReplicaInventory reports durable local replica identity discovered on a
// node. It is controller evidence only; it does not imply replica_ready.
type ReplicaInventory struct {
	VolumeID   string `json:"volume_id"`
	ReplicaID  string `json:"replica_id"`
	StoreUUID  string `json:"store_uuid"`
	SizeBytes  uint64 `json:"size_bytes"`
	DurableLSN uint64 `json:"durable_lsn"`
	State      string `json:"state"`
}

// NodeRegistration is the durable node/inventory fact produced by node
// registration or heartbeat ingestion. It deliberately has no authority
// fields.
type NodeRegistration struct {
	ServerID string `json:"server_id"`
	// Addr is legacy node-level address. DataAddr/CtrlAddr are the
	// explicit block data/control endpoints used by G9F verification.
	Addr     string             `json:"addr,omitempty"`
	DataAddr string             `json:"data_addr,omitempty"`
	CtrlAddr string             `json:"ctrl_addr,omitempty"`
	Labels   map[string]string  `json:"labels,omitempty"`
	Pools    []StoragePool      `json:"pools,omitempty"`
	Replicas []ReplicaInventory `json:"replicas,omitempty"`
	SeenAt   time.Time          `json:"seen_at"`
}

// NodeInventoryStore persists one JSON registration record per server.
type NodeInventoryStore struct {
	mu                   sync.Mutex
	dir                  string
	writeErr             error // failed persistence requires reopen before another mutation
	onPersistenceFailure PersistenceFailureHandler
	records              map[string]NodeRegistration
	published            sync.Map     // committed NodeRegistration values; holder host checks never take mu (INV-WS-RENEW-NONBLOCKING-001)
	failWrite            func() error // tests: a non-nil error fails the next record write or removal
}

// SetPersistHookForTest installs (nil clears) a callback that each later
// record write or removal of this store runs under the store mutex first. A
// non-nil error fails that change with nothing changed. Tests only.
func (s *NodeInventoryStore) SetPersistHookForTest(hook func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failWrite = hook
}

// SetPersistenceFailureHandler installs the process host policy before serving.
// The callback runs under the writer mutex and must not reenter the store.
func (s *NodeInventoryStore) SetPersistenceFailureHandler(handler PersistenceFailureHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onPersistenceFailure = handler
}

// OpenNodeInventoryStore opens or creates a node inventory store.
func OpenNodeInventoryStore(dir string) (*NodeInventoryStore, error) {
	if dir == "" {
		return nil, fmt.Errorf("%w: empty dir", ErrInvalidNodeRegistration)
	}
	dir, err := filepath.Abs(filepath.Clean(dir))
	if err != nil {
		return nil, fmt.Errorf("lifecycle: resolve store path: %w", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("lifecycle: mkdir node inventory %q: %w", dir, err)
	}
	// INV-LIFECYCLE-STORE-DURABLE-001: existence does not prove durability.
	// Every open syncs the full ancestor chain, also after a failed first open.
	for parent := filepath.Dir(dir); ; parent = filepath.Dir(parent) {
		if err := syncBindingParent(parent); err != nil {
			log.Printf("lifecycle: could not sync %s (%v): the store directory entry may not survive a crash right after its creation", parent, err)
		}
		if parent == filepath.Dir(parent) {
			break
		}
	}

	s := &NodeInventoryStore{
		dir:     dir,
		records: make(map[string]NodeRegistration),
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	// Loaded names may come from a failed rename/barrier attempt. Establish
	// their durability before exposing them or taking an equality shortcut.
	if err := syncRecordDirectory(dir); err != nil {
		return nil, &RecordPersistenceError{Store: dir, Record: "<recovery>", Err: err}
	}
	for id, rec := range s.records {
		s.published.Store(id, copyNodeRegistration(rec))
	}
	return s, nil
}

// GetNodeSnapshot returns the last committed registration of serverID without taking the store mutex, which writers
// hold across file I/O: a lease renewal's holder host check never waits behind a registration write. The result is a
// copy (INV-WS-RENEW-NONBLOCKING-001, INV-AUTH-HOLDER-IDENTITY-001).
func (s *NodeInventoryStore) GetNodeSnapshot(serverID string) (NodeRegistration, bool) {
	v, ok := s.published.Load(serverID)
	if !ok {
		return NodeRegistration{}, false
	}
	return copyNodeRegistration(v.(NodeRegistration)), true
}

// HoldWritesForTest takes the mutex a registration write holds across file I/O and returns its release (idempotent):
// a held registration write, for controls that a reader (the holder host check) never waits on it. Tests only.
func (s *NodeInventoryStore) HoldWritesForTest() (release func()) {
	s.mu.Lock()
	var once sync.Once
	return func() { once.Do(s.mu.Unlock) }
}

// RegisterNode records the latest observed inventory for a server.
// Changed registration replaces observation fields, but still does not
// publish authority or readiness. A declaration without SeenAt retains the
// stored one (INV-NODE-REGISTRATION-FRESHNESS-001); only a heartbeat adds fresh evidence.
func (s *NodeInventoryStore) RegisterNode(reg NodeRegistration) (NodeRegistration, error) {
	if err := validateNodeRegistration(reg); err != nil {
		return NodeRegistration{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := recoveryRequired(s.writeErr); err != nil {
		return NodeRegistration{}, err
	}
	reg, changed := s.registrationLocked(reg)
	if !changed {
		return copyNodeRegistration(reg), nil
	}
	if err := s.putLocked(reg); err != nil {
		latchPersistenceFailure(err, &s.writeErr, s.onPersistenceFailure)
		return NodeRegistration{}, err
	}
	s.records[reg.ServerID] = reg
	s.published.Store(reg.ServerID, copyNodeRegistration(reg)) // committed: the file is in place
	return copyNodeRegistration(reg), nil
}

// RemoveNode deletes one registration record. Missing nodes are a
// successful no-op so cleanup is retry-safe.
func (s *NodeInventoryStore) RemoveNode(serverID string) error {
	if err := validateServerID(serverID); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := recoveryRequired(s.writeErr); err != nil {
		return err
	}
	if s.failWrite != nil {
		if err := s.failWrite(); err != nil {
			return fmt.Errorf("lifecycle: remove node %s: %w", serverID, err)
		}
	}
	if err := os.Remove(s.path(serverID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lifecycle: remove node %s: %w", serverID, err)
	}
	delete(s.records, serverID)
	s.published.Delete(serverID) // committed: the file is gone
	return nil
}

// GetNode returns a copy of one registration record.
func (s *NodeInventoryStore) GetNode(serverID string) (NodeRegistration, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[serverID]
	return copyNodeRegistration(rec), ok
}

// ListNodes returns registration records ordered by ServerID.
func (s *NodeInventoryStore) ListNodes() []NodeRegistration {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.records))
	for k := range s.records {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]NodeRegistration, 0, len(keys))
	for _, k := range keys {
		out = append(out, copyNodeRegistration(s.records[k]))
	}
	return out
}

func (s *NodeInventoryStore) load() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("lifecycle: readdir node inventory %q: %w", s.dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(s.dir, entry.Name())
		raw, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("lifecycle: read node %q: %w", path, err)
		}
		var rec NodeRegistration
		if err := json.Unmarshal(raw, &rec); err != nil {
			return fmt.Errorf("lifecycle: parse node %q: %w", path, err)
		}
		if err := validateNodeRegistration(rec); err != nil {
			return fmt.Errorf("lifecycle: invalid node record %q: %w", path, err)
		}
		if filepath.Base(s.path(rec.ServerID)) != entry.Name() {
			return fmt.Errorf("lifecycle: node filename %q does not match server_id %q", entry.Name(), rec.ServerID)
		}
		s.records[rec.ServerID] = normalizeNodeRegistration(rec)
	}
	return nil
}

func (s *NodeInventoryStore) putLocked(rec NodeRegistration) error {
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return fmt.Errorf("lifecycle: marshal node %s: %w", rec.ServerID, err)
	}
	return writeRecordDurably(s.dir, rec.ServerID+".json", raw)
}

func (s *NodeInventoryStore) path(serverID string) string {
	return filepath.Join(s.dir, serverID+".json")
}

func validateNodeRegistration(reg NodeRegistration) error {
	if err := validateServerID(reg.ServerID); err != nil {
		return err
	}
	if reg.Addr == "" && (reg.DataAddr == "" || reg.CtrlAddr == "") {
		return fmt.Errorf("%w: empty address; provide addr or data_addr+ctrl_addr", ErrInvalidNodeRegistration)
	}
	for _, pool := range reg.Pools {
		if pool.PoolID == "" {
			return fmt.Errorf("%w: empty pool id", ErrInvalidNodeRegistration)
		}
		if pool.BlockSize == 0 {
			return fmt.Errorf("%w: pool %s block_size must be > 0", ErrInvalidNodeRegistration, pool.PoolID)
		}
		if pool.FreeBytes > pool.TotalBytes {
			return fmt.Errorf("%w: pool %s free_bytes exceeds total_bytes", ErrInvalidNodeRegistration, pool.PoolID)
		}
	}
	for _, replica := range reg.Replicas {
		if err := validateReplicaInventory(replica); err != nil {
			return err
		}
	}
	return nil
}

func validateReplicaInventory(replica ReplicaInventory) error {
	if err := validateVolumeID(replica.VolumeID); err != nil {
		return err
	}
	if replica.ReplicaID == "" {
		return fmt.Errorf("%w: empty replica id", ErrInvalidNodeRegistration)
	}
	if replica.StoreUUID == "" {
		return fmt.Errorf("%w: empty store uuid", ErrInvalidNodeRegistration)
	}
	if replica.SizeBytes == 0 {
		return fmt.Errorf("%w: replica %s/%s size_bytes must be > 0", ErrInvalidNodeRegistration, replica.VolumeID, replica.ReplicaID)
	}
	if replica.State == "" {
		return fmt.Errorf("%w: replica %s/%s empty state", ErrInvalidNodeRegistration, replica.VolumeID, replica.ReplicaID)
	}
	return nil
}

func validateServerID(serverID string) error {
	if serverID == "" {
		return fmt.Errorf("%w: empty server id", ErrInvalidNodeRegistration)
	}
	if !volumeIDPattern.MatchString(serverID) {
		return fmt.Errorf("%w: invalid server id %q", ErrInvalidNodeRegistration, serverID)
	}
	return nil
}

func normalizeNodeRegistration(reg NodeRegistration) NodeRegistration {
	reg.Labels = copyStringMap(reg.Labels)
	for i := range reg.Pools {
		reg.Pools[i].Labels = copyStringMap(reg.Pools[i].Labels)
	}
	return reg
}

func copyNodeRegistration(reg NodeRegistration) NodeRegistration {
	out := reg
	out.Labels = copyStringMap(reg.Labels)
	out.Pools = append([]StoragePool(nil), reg.Pools...)
	for i := range out.Pools {
		out.Pools[i].Labels = copyStringMap(out.Pools[i].Labels)
	}
	out.Replicas = append([]ReplicaInventory(nil), reg.Replicas...)
	return out
}

func copyStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// ImportDurabilityMode reports the persistence path ImportNodes uses.
func (s *NodeInventoryStore) ImportDurabilityMode() string { return importDurabilityMode(s.dir) }

// ImportNodes replays one startup node step. All changed data is durable before
// rename; one directory barrier precedes publication of the changed snapshots.
func (s *NodeInventoryStore) ImportNodes(nodes []NodeRegistration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := recoveryRequired(s.writeErr); err != nil {
		return err
	}
	changed := make(map[string]NodeRegistration)
	seen := make(map[string]bool)
	order := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if err := validateNodeRegistration(node); err != nil {
			return fmt.Errorf("lifecycle: import node %s: %w", node.ServerID, err)
		}
		reg, differs := s.registrationLocked(node)
		if !seen[reg.ServerID] {
			order = append(order, reg.ServerID)
			seen[reg.ServerID] = true
		}
		if !differs {
			delete(changed, reg.ServerID)
			continue
		}
		changed[reg.ServerID] = reg
	}
	writes := make([]recordWrite, 0, len(order))
	for _, id := range order {
		if _, ok := changed[id]; !ok {
			continue
		}
		if s.failWrite != nil {
			if err := s.failWrite(); err != nil {
				return err
			}
		}
		raw, err := json.MarshalIndent(changed[id], "", "  ")
		if err != nil {
			return fmt.Errorf("lifecycle: marshal node %s: %w", id, err)
		}
		writes = append(writes, recordWrite{name: id + ".json", raw: raw})
	}
	if err := writeRecordBatchDurably(s.dir, writes); err != nil {
		latchPersistenceFailure(err, &s.writeErr, s.onPersistenceFailure)
		return err
	}
	for _, id := range order {
		if _, ok := changed[id]; !ok {
			continue
		}
		reg := changed[id]
		s.records[id] = reg
		s.published.Store(id, copyNodeRegistration(reg))
	}
	return nil
}

func (s *NodeInventoryStore) registrationLocked(reg NodeRegistration) (NodeRegistration, bool) {
	// Retain an independent value: a caller may reuse its pool slices.
	reg = copyNodeRegistration(reg)
	if old, ok := s.records[reg.ServerID]; ok {
		unchanged := reg
		unchanged.SeenAt = old.SeenAt
		if reflect.DeepEqual(old, unchanged) {
			// Declarative replay is not a new observation. Heartbeats supply
			// freshness independently of this durable registration.
			return copyNodeRegistration(old), false
		}
		if reg.SeenAt.IsZero() {
			// A changed declaration is not an observation either.
			reg.SeenAt = old.SeenAt
		}
	}
	if reg.SeenAt.IsZero() {
		reg.SeenAt = time.Now().UTC()
	}
	return reg, true
}
