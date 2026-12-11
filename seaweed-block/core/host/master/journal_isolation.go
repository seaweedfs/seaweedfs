package master

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sort"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/storeident"
)

// journalIsolation tracks nodes whose durable root shares the authority
// store's file system. On one ext4 file system every fsync goes through one
// jbd2 journal: a volume's WAL fsync storm delays every authority write
// (grants, moves, revocations) behind it.
//
// The colocated set is the latest heartbeat fact per server (memory only): a
// node that moves its durable root off the store's file system leaves the set
// on its next heartbeat. What a node serves is never read from here; that is
// decided from durable state (nodeServesVolumes).
type journalIsolation struct {
	mu        sync.Mutex
	self      storeident.Identity
	colocated map[string]storeident.Identity // server id -> its reported identity
	// changes counts changes of colocated (changeCount).
	changes uint64
}

func newJournalIsolation(self storeident.Identity) *journalIsolation {
	return &journalIsolation{self: self, colocated: map[string]storeident.Identity{}}
}

// observe records server's reported identity. It returns whether the node is
// co-located and, on its first detection, the line to log.
func (j *journalIsolation) observe(server string, id storeident.Identity) (bool, string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !j.self.SameFileSystem(id) {
		if _, was := j.colocated[server]; was {
			j.changes++
		}
		delete(j.colocated, server)
		return false, ""
	}
	if _, seen := j.colocated[server]; seen {
		return true, ""
	}
	j.colocated[server] = id
	j.changes++
	return true, fmt.Sprintf("blockmaster: node %s shares the authority store's file system (machine %s, dev %d): its fsyncs share the authority journal", server, id.MachineID, id.Dev)
}

// changeCount is the count of changes of the co-located set.
func (j *journalIsolation) changeCount() uint64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.changes
}

func (j *journalIsolation) isColocated(server string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, ok := j.colocated[server]
	return ok
}

func (j *journalIsolation) count() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.colocated)
}

func (j *journalIsolation) setSelf(id storeident.Identity) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.self = id
}

// nodeServesVolumes reports whether durable state already gives server work:
// a lifecycle placement slot on it, or a current authority line whose source
// host (an issued move's target, the placement, or a static topology slot) is
// it. Both survive a master restart, so a restart never turns a serving node
// into a new one. A heartbeat must not wait behind a slow authority write: it
// takes neither workspaceMu nor the publisher lock (held across authority
// store writes), only the published authority lines and the lifecycle
// stores, whose locks cover only their own file I/O.
func (h *Host) nodeServesVolumes(server string) bool { return len(h.volumesServedBy(server)) > 0 }

// volumesServedBy names, sorted and once each, every volume server holds
// work for: a placement slot whose line no move minted elsewhere (also every
// line it sources), a live line a move issued to it, a static topology volume whose line a move minted on
// it, or a static topology home slot whose line no move minted.
func (h *Host) volumesServedBy(server string) []string {
	candidates := h.candidateVolumesServedBy(server)
	out := candidates[:0]
	for _, v := range candidates {
		if _, noWork := h.noWork.Load(v); !noWork {
			out = append(out, v)
		}
	}
	return out
}

// Keep the raw membership separate so the retire guard can recheck cached
// proof premises without adding publisher locks to heartbeat census reads.
func (h *Host) candidateVolumesServedBy(server string) []string {
	seen := map[string]bool{}
	lines := h.Publisher().PublishedAuthorityLines()
	if h.lifecycle != nil {
		for _, p := range h.lifecycle.Placements.ListPlacements() {
			// A move does not rewrite the placement: once a move minted the
			// volume's line on another host, the old placement slot holds
			// nothing (the owner is counted below).
			if owner, fromMove := lines[p.VolumeID].Owner(); fromMove && owner != server {
				continue
			}
			for _, slot := range p.Slots {
				if slot.ServerID == server {
					seen[p.VolumeID] = true
				}
			}
		}
		for volume, line := range lines {
			if _, live := h.lifecycle.Volumes.GetVolumeSnapshot(volume); live && line.IssuedHost == server {
				seen[volume] = true
			}
		}
	}
	for _, v := range h.topo.Volumes {
		line, ok := lines[v.VolumeID]
		if !ok {
			continue
		}
		// A line a move minted is served on its owner only (counted above
		// when the volume is live); the topology's home slot counts only for
		// a line no move minted, so a clean move away releases the old home.
		if owner, fromMove := line.Owner(); fromMove {
			if owner == server {
				seen[v.VolumeID] = true
			}
			continue
		}
		for _, slot := range v.Slots {
			if slot.ServerID == server && slot.ReplicaID == line.ReplicaID {
				seen[v.VolumeID] = true
			}
		}
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// refuseColocatedHeartbeat is the strict heartbeat rule: a co-located node
// that serves nothing yet is refused; a serving one is only alarmed.
func (h *Host) refuseColocatedHeartbeat(server string, id storeident.Identity) error {
	colocated, note := h.journal.observe(server, id)
	if note != "" {
		h.log.Print(note)
	}
	if !colocated || !h.cfg.StrictJournalIsolation || h.nodeServesVolumes(server) {
		return nil
	}
	return fmt.Errorf("heartbeat: node %s shares the authority store's file system (machine %s, dev %d) and serves no volume; strict journal isolation refuses it", server, id.MachineID, id.Dev)
}

// colocatedTargetRefused reports whether strict isolation refuses new work
// (a placement or move target) on server.
func (h *Host) colocatedTargetRefused(server string) bool {
	return h.cfg.StrictJournalIsolation && h.journal.isColocated(server)
}

// newWorkRefused reports whether server may not be given new work: strict
// isolation refuses a co-located node, and the format gate a node whose
// binary does not read the cluster's format level.
func (h *Host) newWorkRefused(server string) bool {
	return h.colocatedTargetRefused(server) || !h.placementEligible(server)
}

// reconcilePlacements runs the product loop's placement reconcile. Each
// volume plans against the nodes new work may go to (newWorkRefused: not
// co-located under strict isolation, reading the cluster's format level),
// plus the nodes its existing placement already names: such a placement is
// kept (re-planning it away would move a serving volume), and no new
// placement chooses a refused node.
func (h *Host) reconcilePlacements(stores *LifecycleStores, nodes []lifecycle.NodeRegistration) []lifecycle.ReconcileResult {
	if !h.cfg.StrictJournalIsolation && h.formatLevel() == 0 {
		return lifecycle.ReconcilePlacement(h.readyVolumeRecords(stores.liveVolumes()), nodes, stores.Placements)
	}
	var out []lifecycle.ReconcileResult
	for _, v := range h.readyVolumeRecords(stores.liveVolumes()) {
		placed := map[string]bool{}
		if p, ok := stores.Placements.GetPlacement(v.Spec.VolumeID); ok {
			for _, slot := range p.Slots {
				placed[slot.ServerID] = true
			}
		}
		allowed := make([]lifecycle.NodeRegistration, 0, len(nodes))
		for _, n := range nodes {
			if placed[n.ServerID] || !h.newWorkRefused(n.ServerID) {
				allowed = append(allowed, n)
			}
		}
		out = append(out, lifecycle.ReconcilePlacement([]lifecycle.VolumeRecord{v}, allowed, stores.Placements)...)
	}
	return out
}

// ValidateStatusListen accepts "" (disabled) or a loopback host:port
// (127.0.0.0/8, ::1, localhost). The status endpoint is unauthenticated.
func ValidateStatusListen(addr string) error {
	if addr == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("--status-listen %q: %v", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("--status-listen %q must be a loopback address (127.0.0.0/8, ::1 or localhost)", addr)
}

// ValidateControlListen refuses an unauthenticated control listener (the
// plaintext gRPC control API, the runtime HTTP API) on a non-loopback
// address. An empty address is off.
func ValidateControlListen(flag, addr string) error {
	if addr == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("--%s %q: %v", flag, addr, err)
	}
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return fmt.Errorf("--%s %q is not a loopback address: an unauthenticated listener stays on loopback", flag, addr)
}

// WorkspaceLeaseStatus is the GET /status/workspace-lease body: the
// journal-isolation counters. (The lease horizon's headroom, clamp and
// extension-write counters are gone with the horizon: renewals write
// nothing.)
type WorkspaceLeaseStatus struct {
	ColocatedNodes         int  `json:"colocated_nodes"`
	StrictJournalIsolation bool `json:"strict_journal_isolation"`
}

// WorkspaceLeaseStatus returns the journal-isolation counters served by the
// status endpoint.
func (h *Host) WorkspaceLeaseStatus() WorkspaceLeaseStatus {
	return WorkspaceLeaseStatus{ColocatedNodes: h.journal.count(), StrictJournalIsolation: h.cfg.StrictJournalIsolation}
}

func (h *Host) statusHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/status/workspace-lease", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(h.WorkspaceLeaseStatus())
	})
	mux.HandleFunc("/status/audit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		dropped, on := h.cfg.Auth.AuditDropped()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			AuditLog bool `json:"audit_log"`
			Dropped  int  `json:"dropped_or_failed_lines"`
		}{on, dropped})
	})
	return mux
}
