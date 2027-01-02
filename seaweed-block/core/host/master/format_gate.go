package master

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// readsLevels holds the format read level each of a server's processes
// reported (its latest heartbeat's reads_level), in memory only, one entry
// per volume: a server runs one process per volume, so a later report for
// the same volume is that volume's process (restarted or replaced) and
// supersedes the earlier one. A server reads the lowest level of its
// entries. Silence is not proof that a process is gone: an entry whose
// volume the server still serves (a placement, a live line) stays, however
// long its process has been silent; only a silent entry of a volume the
// server no longer serves leaves after the freshness window. A registered
// server with no entry reads level 0: unknown counts as old.
type readsLevels struct {
	mu sync.Mutex
	// changes counts every entry revision bump, across servers (changeCount).
	changes uint64
	window  time.Duration
	now     func() time.Time
	procs   map[string]map[string]procLevel // server -> volume -> report
}

type procLevel struct {
	level    uint32
	process  string
	seen     time.Time
	revision *atomic.Uint64
}

func newReadsLevels(window time.Duration) *readsLevels {
	return &readsLevels{window: window, now: time.Now, procs: map[string]map[string]procLevel{}}
}

// note records the level the process holding volume (on server) reported.
func (r *readsLevels) note(server, volume, process string, level uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.procs[server] == nil {
		r.procs[server] = map[string]procLevel{}
	}
	previous, known := r.procs[server][volume]
	revision := previous.revision
	if revision == nil {
		revision = &atomic.Uint64{}
	}
	if !known || previous.level != level || previous.process != process {
		revision.Add(1)
		r.changes++
	}
	r.procs[server][volume] = procLevel{level: level, process: process, seen: r.now(), revision: revision}
}

// changeCount is the count of entry changes on every server: a new or
// changed report, a forgotten server, a pruned entry.
func (r *readsLevels) changeCount() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changes
}

// nextPrune is the earliest time an entry of servers whose volume its server
// does not serve leaves (its last report plus the window): liveLocked prunes
// it then, with no report. served gives a server's served volumes; it is read
// before the lock, as servedBy takes other locks. Zero: no such entry.
func (r *readsLevels) nextPrune(served func(server string) map[string]bool, servers []string) time.Time {
	byServer := make(map[string]map[string]bool, len(servers))
	for _, server := range servers {
		byServer[server] = served(server)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var at time.Time
	for server, sv := range byServer {
		for v, e := range r.procs[server] {
			if sv[v] {
				continue
			}
			if t := e.seen.Add(r.window); at.IsZero() || t.Before(at) {
				at = t
			}
		}
	}
	return at
}

// forget drops every entry of server (a retired host).
func (r *readsLevels) forget(server string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.procs[server] {
		if e.revision != nil {
			e.revision.Add(1)
			r.changes++
		}
	}
	delete(r.procs, server)
}

// liveLocked returns server's entries that still count: every entry of a
// served volume, and the others reported within the window (a silent
// entry of an unserved volume is dropped).
func (r *readsLevels) liveLocked(server string, served map[string]bool) map[string]procLevel {
	cutoff := r.now().Add(-r.window)
	for v, e := range r.procs[server] {
		if e.seen.Before(cutoff) && !served[v] {
			if e.revision != nil {
				e.revision.Add(1)
				r.changes++
			}
			delete(r.procs[server], v)
		}
	}
	return r.procs[server]
}

// entry is the level the process holding volume on server reported, and
// whether it reported one (a live entry): the holder's own report.
func (r *readsLevels) entry(server, volume string, served map[string]bool) (uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.liveLocked(server, served)[volume]
	return e.level, ok
}

// report is entry plus whether the report is fresh (within the window). A
// kept entry of a served volume whose process has been silent past the
// window is live for the grant and placement checks but stale: the finalize
// lists it rather than blocking on it.
func (r *readsLevels) report(server, volume string, served map[string]bool) (level uint32, ok, fresh bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.liveLocked(server, served)[volume]
	return e.level, ok, ok && !e.seen.Before(r.now().Add(-r.window))
}

// of is the lowest level of server's live entries, and whether it has any.
func (r *readsLevels) of(server string, served map[string]bool) (uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var low uint32
	found := false
	for _, e := range r.liveLocked(server, served) {
		if !found || e.level < low {
			low, found = e.level, true
		}
	}
	return low, found
}

// belowUnserved names server's live entries below level for volumes it does
// not serve, sorted, each as "process P of volume (reads level N)".
func (r *readsLevels) belowUnserved(server string, level uint32, served map[string]bool) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for v, e := range r.liveLocked(server, served) {
		if !served[v] && e.level < level {
			out = append(out, fmt.Sprintf("process %s of %s (reads level %d)", e.process, v, e.level))
		}
	}
	sort.Strings(out)
	return out
}

// servers lists every server with a recorded report, sorted.
func (r *readsLevels) servers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.procs))
	for s := range r.procs {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// noteHeartbeat records reads for every volume a heartbeat reports (each
// slot), naming the reporting process by the slot's incarnation (new on
// every process start), else its data address. A heartbeat with no slot
// is recorded under no volume.
func (r *readsLevels) noteHeartbeat(server string, slots []*control.HeartbeatSlot, reads uint32) {
	if len(slots) == 0 {
		r.note(server, "", "", reads)
		return
	}
	for _, s := range slots {
		process := s.GetIncarnation()
		if process == "" {
			process = s.GetDataAddr()
		}
		r.note(server, s.GetVolumeId(), process, reads)
	}
}

// servedSets keeps the sets servedBy made while the facts they are made from
// stand.
type servedSets struct {
	mu       sync.Mutex
	facts    servedFacts
	byServer map[string]map[string]bool
}

// servedFacts counts the changes of what volumesServedBy reads (the static
// topology has none): the same counts mean the same volumes.
type servedFacts struct{ volumes, placements, lines, noWork uint64 }

// servedBy is the set of volumes server holds work for (volumesServedBy). To
// make one reads every placement and every line, and the promotion gate asks
// several times a tick for each volume: a set is made once, and again after a
// change. It is shared: nobody writes to it.
func (h *Host) servedBy(server string) map[string]bool {
	// Counted before the facts are read. A change in between makes the set
	// newer than its counts, never older, and the next call makes it again.
	facts := servedFacts{lines: h.Publisher().StateRevision(), noWork: h.noWorkChanges.Load()}
	if h.lifecycle != nil {
		facts.volumes, facts.placements = h.lifecycle.Volumes.Revision(), h.lifecycle.Placements.Revision()
	}
	s := &h.served
	s.mu.Lock()
	set, made := s.byServer[server]
	made = made && s.facts == facts
	s.mu.Unlock()
	if made {
		return set
	}
	set = map[string]bool{}
	for _, v := range h.volumesServedBy(server) {
		set[v] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byServer == nil || s.facts != facts {
		s.facts, s.byServer = facts, map[string]map[string]bool{}
	}
	s.byServer[server] = set
	return set
}

// formatLevelState is the cluster's format level in memory: 0 until the
// operator finalizes the v1.1 format.
type formatLevelState struct{ v atomic.Uint32 }

// formatLevel is the cluster's format level: 0 until the operator
// finalizes the v1.1 format.
func (h *Host) formatLevel() uint32 { return h.format.v.Load() }

// Admission follows the target level during the in-flight finalize; replies
// and persisted data still use the durable format level until it commits.
func (h *Host) admissionFormatLevel() uint32 {
	if h.formatFinalizing.Load() {
		return 1
	}
	return h.formatLevel()
}

// formatEligible reports whether server may be GRANTED work (an authority
// line published to it, and with it its lease) at the cluster's format
// level: its own report says its binary reads that level; no report means
// no grant (NoStrand holds at the grant). At level 0 every server is.
func (h *Host) formatEligible(server string) bool {
	level := h.admissionFormatLevel()
	if level == 0 {
		return true
	}
	reads, ok := h.reads.of(server, h.servedBy(server))
	return ok && reads >= level
}

// awaitingFirstReport reports whether server has reported no read level
// since this master started while the cluster's level is above 0: a status
// state (it gets no grant until it reports), never a placement refusal.
func (h *Host) awaitingFirstReport(server string) bool {
	if h.formatLevel() == 0 {
		return false
	}
	_, ok := h.reads.of(server, h.servedBy(server))
	return !ok
}

// grantStartupWindow is how long a placed volume may wait for its grant on a
// host that has not reported before the status calls it late: the master's
// freshness window (a started holder reports within it).
func (h *Host) grantStartupWindow() time.Duration {
	return h.cfg.Freshness.EffectiveFreshnessWindow()
}

// grantWaitEntry is a placed volume whose holder process on a server has
// not reported (no serving grant before its report), even if a line was placed.
type grantWaitEntry struct {
	volume string
	waited time.Duration
	late   bool // waited past the startup window
}

// grantWaits computes, once per status snapshot, the complete set of
// (server, volume) grant waits at a level above 0: every placed slot without
// a report from its own process on its server. A placed line is not a serving grant;
// it waits on the line's owner only (a move leaves the placement). The
// first-seen times are reconciled against that one set: an entry that left
// it (reported, moved, unplaced, removed) is dropped, a new one starts
// now. The key is server and volume, so waits on different servers never
// reset each other.
func (h *Host) grantWaits(now time.Time) map[string][]grantWaitEntry {
	out := map[string][]grantWaitEntry{}
	live := map[string]bool{}
	// One snapshot at a time reads the placements, computes the set and
	// reconciles against it: the read is under the lock, so a snapshot that
	// read older placements never reconciles after a newer one and drops an
	// entry it started.
	h.grantWaitMu.Lock()
	defer h.grantWaitMu.Unlock()
	if h.grantWait == nil {
		h.grantWait = map[string]time.Time{}
	}
	var placements []lifecycle.PlacementIntent
	if stores := h.Lifecycle(); stores != nil {
		placements = stores.Placements.ListPlacements()
	}
	if hook := h.testGrantWaitsRead; hook != nil {
		hook()
	}
	if h.formatLevel() > 0 {
		window := h.grantStartupWindow()
		for _, p := range placements {
			var servers []string
			if line, ok := h.Publisher().PublishedAuthorityLine(p.VolumeID); ok {
				// A move does not rewrite the placement: a line waits on its owner.
				servers = []string{h.workspaceLineOwner(line, p.VolumeID, line.ReplicaID, line.Epoch)}
			} else {
				for _, slot := range p.Slots {
					servers = append(servers, slot.ServerID)
				}
			}
			for _, server := range servers {
				if server == "" {
					continue
				}
				if _, reported := h.reads.entry(server, p.VolumeID, h.servedBy(server)); reported {
					continue
				}
				key := server + "\x00" + p.VolumeID
				live[key] = true
				first, seen := h.grantWait[key]
				if !seen {
					first = now
					h.grantWait[key] = now
				}
				waited := now.Sub(first)
				if waited < 0 { // a caller's now taken before another snapshot started this wait
					waited = 0
				}
				out[server] = append(out[server], grantWaitEntry{volume: p.VolumeID, waited: waited, late: waited > window})
			}
		}
	}
	for k := range h.grantWait {
		if !live[k] {
			delete(h.grantWait, k)
		}
	}
	for server := range out {
		sort.Slice(out[server], func(i, j int) bool { return out[server][i].volume < out[server][j].volume })
	}
	return out
}

// placementTooOld names why server may not be chosen as a placement target
// (create, move, restore target, a failover candidate), or "" when it may:
// only a KNOWN-old report refuses. An unknown server is placeable,
// since with one process per volume and create-then-start a placement target
// cannot have reported yet; a serving deadline still needs its own report.
func (h *Host) placementTooOld(server string) string {
	level := h.admissionFormatLevel()
	if level == 0 {
		return ""
	}
	reads, ok := h.reads.of(server, h.servedBy(server))
	if !ok || reads >= level {
		return ""
	}
	return fmt.Sprintf("node %q reads format level %d (the lowest of its processes); the cluster's format level is %d (binary_too_old)", server, reads, level)
}

// placementEligible: server may be chosen as a placement target.
func (h *Host) placementEligible(server string) bool { return h.placementTooOld(server) == "" }

// formatRefusal is placementTooOld as an RPC error, typed binary_too_old.
func (h *Host) formatRefusal(prefix, server string) error {
	why := h.placementTooOld(server)
	if why == "" {
		return nil
	}
	return lifecycleclient.WithReason(status.New(codes.FailedPrecondition, prefix+why), lifecycleclient.ReasonBinaryTooOld).Err()
}

// formatTooOld names why server is not format-eligible, or "" when it is.
func (h *Host) formatTooOld(server string) string {
	if h.formatEligible(server) {
		return ""
	}
	reads, ok := h.reads.of(server, h.servedBy(server))
	if !ok {
		return fmt.Sprintf("node %q has not reported its format read level; the cluster's format level is %d", server, h.formatLevel())
	}
	return fmt.Sprintf("node %q reads format level %d (the lowest of its processes); the cluster's format level is %d (binary_too_old)", server, reads, h.formatLevel())
}

// hostBelow is one server below a format level and what it reported.
type hostBelow struct{ server, detail string }

// formatTooOldReason is the typed reason of formatTooOld: ReasonBinaryTooOld
// when server reported a read level below the cluster's, "" when it is
// eligible or has not reported one (its binary is then unknown).
func (h *Host) formatTooOldReason(server string) string {
	if h.formatEligible(server) {
		return ""
	}
	if _, ok := h.reads.of(server, h.servedBy(server)); !ok {
		return ""
	}
	return lifecycleclient.ReasonBinaryTooOld
}

// finalizeCheck judges the finalize at level. Only a process that holds work
// and freshly reports a lower level blocks it (blocking: "volume v reads
// level 0"). Every host it cannot confirm is listed, not blocking
// (unconfirmed): a held volume with no report or only a stale one, a host
// with no live report at all, an old process that holds no volume. Safety
// stays with the grant gate, which refuses an old binary at grant and still
// reads a stale kept entry. Both lists are sorted by server.
func (h *Host) finalizeCheck(level uint32) (blocking, unconfirmed []hostBelow) {
	candidates := map[string]bool{}
	for _, s := range h.reads.servers() {
		candidates[s] = true
	}
	if h.lifecycle != nil {
		for _, n := range h.lifecycle.Nodes.ListNodes() {
			candidates[n.ServerID] = true
		}
		for _, p := range h.lifecycle.Placements.ListPlacements() {
			for _, slot := range p.Slots {
				candidates[slot.ServerID] = true
			}
		}
	}
	for _, line := range h.Publisher().PublishedAuthorityLines() {
		if line.IssuedHost != "" {
			candidates[line.IssuedHost] = true
		}
	}
	for _, v := range h.topo.Volumes {
		for _, slot := range v.Slots {
			candidates[slot.ServerID] = true
		}
	}
	servers := make([]string, 0, len(candidates))
	for s := range candidates {
		servers = append(servers, s)
	}
	sort.Strings(servers)
	for _, s := range servers {
		vols := h.volumesServedBy(s)
		served := make(map[string]bool, len(vols))
		for _, v := range vols {
			served[v] = true
		}
		var block, note []string
		for _, v := range vols {
			switch reads, ok, fresh := h.reads.report(s, v, served); {
			case !ok:
				note = append(note, fmt.Sprintf("volume %s: no report", v))
			case !fresh:
				note = append(note, fmt.Sprintf("volume %s: stale report (reads level %d)", v, reads))
			case reads < level:
				block = append(block, fmt.Sprintf("volume %s reads level %d", v, reads))
			}
		}
		for _, p := range h.reads.belowUnserved(s, level, served) {
			note = append(note, p+", holds no volume")
		}
		if _, live := h.reads.of(s, served); len(vols) == 0 && !live {
			note = append(note, "no report")
		}
		if len(block) > 0 {
			blocking = append(blocking, hostBelow{s, strings.Join(block, "; ")})
		}
		if len(note) > 0 {
			unconfirmed = append(unconfirmed, hostBelow{s, strings.Join(note, "; ")})
		}
	}
	return blocking, unconfirmed
}

// errFormatHostsTooOld is a finalize refused for processes that hold work and
// report a lower level; errHostHoldsWork a retire refused for a host that
// holds work. Both name what refused them.
type errFormatHostsTooOld struct{ hosts, unconfirmed []hostBelow }

func (e errFormatHostsTooOld) Error() string {
	named := make([]string, len(e.hosts))
	for i, b := range e.hosts {
		named[i] = fmt.Sprintf("%s (%s)", b.server, b.detail)
	}
	return fmt.Sprintf("format finalize refused: processes holding volumes have not reported reading level 1: %s; upgrade each named volume process to v1.1.x and let it report, or move/release its volumes, then retry", strings.Join(named, ", "))
}

// metadata keys each refused host, and each host not confirmed, for the
// refusal's typed detail.
func (e errFormatHostsTooOld) metadata() map[string]string {
	md := make(map[string]string, len(e.hosts)+len(e.unconfirmed))
	for _, b := range e.hosts {
		md[lifecycleclient.HostMetadataPrefix+b.server] = b.detail
	}
	for _, u := range e.unconfirmed {
		md[lifecycleclient.UnconfirmedMetadataPrefix+u.server] = u.detail
	}
	return md
}

type errHostHoldsWork struct {
	server  string
	volumes []string
}

func (e errHostHoldsWork) Error() string {
	return fmt.Sprintf("retire refused: host %q holds a lease or an assignment for volumes %s; move them first", e.server, strings.Join(e.volumes, ", "))
}

// errRetireStorage is a retire that failed to remove the host's record: a
// storage failure, not a refusal (the host may still be registered).
type errRetireStorage struct{ err error }

func (e errRetireStorage) Error() string { return "retire: " + e.err.Error() }
func (e errRetireStorage) Unwrap() error { return e.err }

// metadata keys each held volume for the refusal's typed detail.
func (e errHostHoldsWork) metadata() map[string]string {
	md := make(map[string]string, len(e.volumes))
	for _, v := range e.volumes {
		md[lifecycleclient.VolumeMetadataPrefix+v] = e.server
	}
	return md
}

// FinalizeFormat raises the cluster's format level to 1 (FormatGate:
// Finalize; FormatGateMaster: the one durable step). The existing known-old
// work check remains; a possibly-serving current lease also needs its own
// level-1 report. An admission intent closes level-0 grants during the store
// write without holding either publisher grant lock. Otherwise, in order: the
// attestation envelope is written durably (the level, and the fence against
// v1.0.x masters, in one write); the publisher switches to level 1 under its
// locks; then the answer. At level 1 it writes nothing (already).
func (h *Host) FinalizeFormat(level uint32) (already bool, unconfirmed []hostBelow, err error) {
	if level != 1 {
		return false, nil, fmt.Errorf("format finalize: level %d; the only level to finalize is 1", level)
	}
	// Match RetireHost's lock order. Wait for serialization without holding
	// workspaceMu, so another finalize cannot block publications over this I/O.
	// Release workspaceMu before the store
	// write; the intent then makes every serving deadline use the level-1 gate.
	h.finalizeMu.Lock()
	defer h.finalizeMu.Unlock()
	h.workspaceMu.Lock()
	if h.formatLevel() >= 1 {
		h.workspaceMu.Unlock()
		return true, nil, nil
	}
	blocking, unconfirmed := h.finalizeCheck(1)
	byServer := map[string][]string{}
	for _, b := range h.Publisher().BeginFormatFinalize(h.finalizeReadProofs(), len(blocking) == 0) {
		byServer[b.Server] = append(byServer[b.Server], b.Detail)
	}
	servers := make([]string, 0, len(byServer))
	for server := range byServer {
		servers = append(servers, server)
	}
	sort.Strings(servers)
	for _, server := range servers {
		merged := false
		for i := range blocking {
			if blocking[i].server == server {
				blocking[i].detail += "; " + strings.Join(byServer[server], "; ")
				merged = true
				break
			}
		}
		if !merged {
			blocking = append(blocking, hostBelow{server, strings.Join(byServer[server], "; ")})
		}
	}
	sort.Slice(blocking, func(i, j int) bool { return blocking[i].server < blocking[j].server })
	if len(blocking) > 0 {
		h.workspaceMu.Unlock()
		return false, unconfirmed, errFormatHostsTooOld{hosts: blocking, unconfirmed: unconfirmed}
	}
	h.formatFinalizing.Store(true)
	h.workspaceMu.Unlock()
	if _, err := h.attest.finalize(); err != nil {
		var uncertain *attestationWriteUncertain
		if errors.As(err, &uncertain) {
			h.failUncertainFormatFinalize(err)
		}
		h.Publisher().CancelFormatFinalize()
		h.formatFinalizing.Store(false)
		return false, unconfirmed, fmt.Errorf("format finalize: %w", err)
	}
	h.Publisher().FinalizeFormatLevel()
	h.format.v.Store(1)
	h.formatFinalizing.Store(false)
	h.log.Printf("blockmaster: cluster format level finalized at 1 (%d hosts unconfirmed, not blocking)", len(unconfirmed))
	return false, unconfirmed, nil
}

// failUncertainFormatFinalize never reopens level-0 grants over a file whose
// rename may already have raised the durable level. Arm exit before logging:
// diagnostic delivery is best effort if the sink or its output lock is blocked.
func (h *Host) failUncertainFormatFinalize(err error) {
	time.AfterFunc(time.Second, func() { os.Exit(authority.ExitDurabilityUnknown) })
	h.log.Printf("ERROR format finalize persistence failure store=%q error=%q; exiting so the supervisor restarts from durable state", h.attest.path, err)
	os.Exit(authority.ExitDurabilityUnknown)
}

// RetireHost removes server from the node inventory, so it no longer counts
// for the format finalize or for placement. It is refused while server
// holds a lease or an assignment for any volume (FormatGate r2: a retire
// of a holding host breaks OneServer). A retired host that returns
// registers again (the spec import) and is judged at its reported level.
func (h *Host) RetireHost(server, confirm string) error {
	if server == "" || confirm != server {
		return fmt.Errorf("retire refused: confirm must repeat the server id %q", server)
	}
	if h.lifecycle == nil {
		return fmt.Errorf("retire refused: this master keeps no node inventory")
	}
	h.finalizeMu.Lock()
	defer h.finalizeMu.Unlock()
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	if _, ok := h.lifecycle.Nodes.GetNode(server); !ok {
		return fmt.Errorf("retire refused: host %q is not registered", server)
	}
	var work []string
	for _, id := range h.candidateVolumesServedBy(server) {
		proof, ok := h.noWork.Load(id)
		if ok && (proof == layout.StateDeleting || proof == layout.StateDeleted) && h.lifecycle.Deletions.CommittedSnapshot(id) && h.Publisher().NoLiveWorkspaceLease(context.Background(), id) == nil {
			continue
		}
		work = append(work, id)
	}
	if len(work) > 0 {
		return errHostHoldsWork{server: server, volumes: work}
	}
	if err := h.lifecycle.Nodes.RemoveNode(server); err != nil {
		return errRetireStorage{err}
	}
	h.reads.forget(server)
	h.log.Printf("blockmaster: host %s retired from the node inventory", server)
	return nil
}

// FinalizeFormat is the RPC of Host.FinalizeFormat.
func (s *services) FinalizeFormat(ctx context.Context, req *control.FinalizeFormatRequest) (*control.FinalizeFormatResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	already, unconfirmed, err := s.host.FinalizeFormat(req.GetLevel())
	var old errFormatHostsTooOld
	switch {
	case errors.As(err, &old):
		return nil, lifecycleclient.WithReasonMetadata(status.New(codes.FailedPrecondition, err.Error()), lifecycleclient.ReasonFormatHostsTooOld, old.metadata()).Err()
	case err != nil && req.GetLevel() != 1:
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case err != nil:
		// The attestation write failed: not a transient answer, the level
		// is unchanged and the operator must look at the master's store.
		return nil, status.Error(codes.Internal, err.Error())
	}
	resp := &control.FinalizeFormatResponse{FormatLevel: s.host.formatLevel(), Already: already}
	for _, u := range unconfirmed {
		resp.Unconfirmed = append(resp.Unconfirmed, &control.FormatHostNote{ServerId: u.server, Detail: u.detail})
	}
	return resp, nil
}

// FormatLevel is the cluster's format level, read-only.
func (s *services) FormatLevel(ctx context.Context, _ *control.FormatLevelRequest) (*control.FormatLevelResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &control.FormatLevelResponse{FormatLevel: s.host.formatLevel()}, nil
}

// RetireHost is the RPC of Host.RetireHost. The host method holds the workspace
// lock across its check and removal, after acquiring finalize serialization.
func (s *services) RetireHost(ctx context.Context, req *control.RetireHostRequest) (*control.RetireHostResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.GetServerId() != "" && req.GetConfirm() == req.GetServerId() {
		if err := s.host.refreshHostDeletionProofs(ctx, req.GetServerId()); err != nil {
			return nil, workspaceError(err)
		}
	}
	err := s.host.RetireHost(req.GetServerId(), req.GetConfirm())
	var holds errHostHoldsWork
	var storage errRetireStorage
	switch {
	case errors.As(err, &holds):
		return nil, lifecycleclient.WithReasonMetadata(status.New(codes.FailedPrecondition, err.Error()), lifecycleclient.ReasonHostHoldsWork, holds.metadata()).Err()
	case errors.As(err, &storage):
		return nil, status.Error(codes.Internal, err.Error())
	case err != nil:
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &control.RetireHostResponse{ServerId: req.GetServerId()}, nil
}

// formatReadProof is captured before the publisher's grant locks. A concurrent
// process/read-level change invalidates it through the atomic revision.
func (h *Host) formatReadProof(volume, replica, server string, epoch uint64) authority.FormatReadProof {
	h.reads.mu.Lock()
	defer h.reads.mu.Unlock()
	entry, ok := h.reads.procs[server][volume]
	return authority.FormatReadProof{Server: server, Process: entry.process, Replica: replica, Epoch: epoch, Reads: entry.level, Reported: ok, Revision: entry.revision, Version: formatReportVersion(entry)}
}

func (h *Host) finalizeReadProofs() map[string]authority.FormatReadProof {
	out := map[string]authority.FormatReadProof{}
	// workspaceMu is held, so placement and line-owner changes cannot race this
	// projection. Publisher validates the current line and lease under its locks.
	h.reads.mu.Lock()
	defer h.reads.mu.Unlock()
	for volume, line := range h.Publisher().PublishedAuthorityLines() {
		server := h.workspaceLineOwner(line, volume, line.ReplicaID, line.Epoch)
		e, ok := h.reads.procs[server][volume]
		out[volume] = authority.FormatReadProof{Server: server, Process: e.process, Replica: line.ReplicaID, Epoch: line.Epoch, Reads: e.level, Reported: ok, Revision: e.revision, Version: formatReportVersion(e)}
	}
	return out
}

func formatReportVersion(e procLevel) uint64 {
	if e.revision == nil {
		return 0
	}
	return e.revision.Load()
}
