package master

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
	mu     sync.Mutex
	window time.Duration
	now    func() time.Time
	procs  map[string]map[string]procLevel // server -> volume -> report
	// last: each server's level when it last reported (the lowest of its live
	// processes then), kept when its entries leave the freshness window; a
	// retire forgets it. The node record keeps it across restarts.
	last map[string]uint32
}

type procLevel struct {
	level   uint32
	process string
	seen    time.Time
}

func newReadsLevels(window time.Duration) *readsLevels {
	return &readsLevels{window: window, now: time.Now, procs: map[string]map[string]procLevel{}, last: map[string]uint32{}}
}

// note records the level the process holding volume (on server) reported.
func (r *readsLevels) note(server, volume, process string, level uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.procs[server] == nil {
		r.procs[server] = map[string]procLevel{}
	}
	r.procs[server][volume] = procLevel{level: level, process: process, seen: r.now()}
}

// servers lists every server with a last reported level, sorted.
func (r *readsLevels) servers() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.last))
	for s := range r.last {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// settle records server's last level: the lowest of its live processes now.
func (r *readsLevels) settle(server string, served map[string]bool) (uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var low uint32
	found := false
	for _, e := range r.liveLocked(server, served) {
		if !found || e.level < low {
			low, found = e.level, true
		}
	}
	if found {
		r.last[server] = low
	}
	return low, found
}

// lastOf is server's last reported level since this master started.
func (r *readsLevels) lastOf(server string) (uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	l, ok := r.last[server]
	return l, ok
}

// belowExcept is below for the volumes not in except.
func (r *readsLevels) belowExcept(server string, level uint32, served, except map[string]bool) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for v, e := range r.liveLocked(server, served) {
		if !except[v] && e.level < level {
			out = append(out, fmt.Sprintf("process %s of %s (reads level %d)", e.process, v, e.level))
		}
	}
	sort.Strings(out)
	return out
}

// forget drops every entry of server (a retired host).
func (r *readsLevels) forget(server string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.procs, server)
	delete(r.last, server)
}

// liveLocked returns server's entries that still count: every entry of a
// served volume, and the others reported within the window (a silent
// entry of an unserved volume is dropped).
func (r *readsLevels) liveLocked(server string, served map[string]bool) map[string]procLevel {
	cutoff := r.now().Add(-r.window)
	for v, e := range r.procs[server] {
		if e.seen.Before(cutoff) && !served[v] {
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

// servedBy is the set of volumes server holds work for (volumesServedBy).
func (h *Host) servedBy(server string) map[string]bool {
	out := map[string]bool{}
	for _, v := range h.volumesServedBy(server) {
		out[v] = true
	}
	return out
}

// formatLevelState is the cluster's format level in memory: 0 until the
// operator finalizes the v1.1 format.
type formatLevelState struct{ v atomic.Uint32 }

// formatLevel is the cluster's format level: 0 until the operator
// finalizes the v1.1 format.
func (h *Host) formatLevel() uint32 { return h.format.v.Load() }

// formatEligible reports whether server may be GRANTED work (an authority
// line published to it, and with it its lease) at the cluster's format
// level: its own report says its binary reads that level; no report means
// no grant (r2.875: NoStrand holds at grant). At level 0 every server is.
func (h *Host) formatEligible(server string) bool {
	level := h.formatLevel()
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
// not reported (no grant before its report) and that has no line yet.
type grantWaitEntry struct {
	volume string
	waited time.Duration
	late   bool // waited past the startup window
}

// grantWaits computes, once per status snapshot, the complete set of
// (server, volume) grant waits at a level above 0: every placed slot without
// an authority line whose own process on its server has not reported. The
// first-seen times are reconciled against that one set: an entry that left
// it (granted, reported, unplaced, removed) is dropped, a new one starts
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
			if _, granted := h.Publisher().VolumeAuthorityLine(p.VolumeID); granted {
				continue
			}
			for _, slot := range p.Slots {
				if slot.ServerID == "" {
					continue
				}
				if _, reported := h.reads.entry(slot.ServerID, p.VolumeID, h.servedBy(slot.ServerID)); reported {
					continue
				}
				key := slot.ServerID + "\x00" + p.VolumeID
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
				out[slot.ServerID] = append(out[slot.ServerID], grantWaitEntry{volume: p.VolumeID, waited: waited, late: waited > window})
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
// only a KNOWN-old report refuses (r2.875). An unknown server is placeable,
// since with one process per volume and create-then-start a placement target
// cannot have reported yet; the grant (formatTooOld) still needs its report.
func (h *Host) placementTooOld(server string) string {
	level := h.formatLevel()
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

// grantTooOld names why the process that will serve volume on server may not
// be granted its line, or "" when it may: the grant reads that process's own
// report (the (server, volume) entry), never a sibling process's, since
// with one process per volume a sibling's report says nothing about this
// one's binary. No report means no grant; a lower one is binary_too_old.
func (h *Host) grantTooOld(server, volume string) string {
	level := h.formatLevel()
	if level == 0 {
		return ""
	}
	reads, ok := h.reads.entry(server, volume, h.servedBy(server))
	if !ok {
		return fmt.Sprintf("node %q has not reported the format read level of its process for volume %q; the cluster's format level is %d (no grant before that process's report)", server, volume, level)
	}
	if reads < level {
		return fmt.Sprintf("node %q's process for volume %q reads format level %d; the cluster's format level is %d (binary_too_old)", server, volume, reads, level)
	}
	return ""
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

// finalizeBelow judges the finalize per process: for each counted server,
// every volume it serves needs that volume's own live report at level or
// above ("volume v: no report", "volume v reads level 0"); a process it
// reports for any other volume must read the level too; and an idle server
// with no live report is judged by its last reported level ("last reported
// level 0"). It returns each server that fails, with what failed, sorted.
func (h *Host) finalizeBelow(servers []string, level uint32) []hostBelow {
	var out []hostBelow
	for _, s := range servers {
		vols := h.volumesServedBy(s)
		served := make(map[string]bool, len(vols))
		for _, v := range vols {
			served[v] = true
		}
		var failed []string
		for _, v := range vols {
			switch reads, ok := h.reads.entry(s, v, served); {
			case !ok:
				failed = append(failed, fmt.Sprintf("volume %s: no report", v))
			case reads < level:
				failed = append(failed, fmt.Sprintf("volume %s reads level %d", v, reads))
			}
		}
		failed = append(failed, h.reads.belowExcept(s, level, served, served)...)
		// An idle host with no live report is judged by its last level.
		if _, live := h.reads.of(s, served); len(vols) == 0 && !live {
			if last, known := h.lastReadsLevel(s); known && last < level {
				failed = append(failed, fmt.Sprintf("last reported level %d", last))
			}
		}
		if h.readsLevelUnkept(s) {
			failed = append(failed, "read level not kept durably")
		}
		if len(failed) > 0 {
			out = append(out, hostBelow{s, strings.Join(failed, "; ")})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].server < out[j].server })
	return out
}

// errFormatHostsTooOld is a finalize refused for hosts (with work or a report) that do
// not read the new level; errHostHoldsWork a retire refused for a host that
// holds work. Both name what refused them.
type errFormatHostsTooOld struct{ hosts []hostBelow }

func (e errFormatHostsTooOld) Error() string {
	named := make([]string, len(e.hosts))
	for i, b := range e.hosts {
		named[i] = fmt.Sprintf("%s (%s)", b.server, b.detail)
	}
	return fmt.Sprintf("format finalize refused: hosts with a volume or a report do not read format level 1: %s; upgrade each one, or retire it (sw-block cluster retire-host)", strings.Join(named, ", "))
}

// metadata keys each refused host for the refusal's typed detail.
func (e errFormatHostsTooOld) metadata() map[string]string {
	md := make(map[string]string, len(e.hosts))
	for _, b := range e.hosts {
		md[lifecycleclient.HostMetadataPrefix+b.server] = b.detail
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
// Finalize; FormatGateMaster: the one durable step). It is refused while a
// host of finalizeHosts (one that holds work or has reported) does not read
// level 1; an idle host with no report does not block it. Otherwise, in order: the attestation envelope is written durably
// (the level, and the fence against v1.0.x masters, in one write); the
// publisher switches to level 1 under its locks; then the answer. At level
// 1 it writes nothing (already).
func (h *Host) FinalizeFormat(level uint32) (already bool, err error) {
	if level != 1 {
		return false, fmt.Errorf("format finalize: level %d; the only level to finalize is 1", level)
	}
	h.finalizeMu.Lock()
	defer h.finalizeMu.Unlock()
	if h.formatLevel() >= 1 {
		return true, nil
	}
	counted := h.finalizeHosts()
	if below := h.finalizeBelow(counted, 1); len(below) > 0 {
		return false, errFormatHostsTooOld{hosts: below}
	}
	if _, err := h.attest.finalize(); err != nil {
		return false, fmt.Errorf("format finalize: %w", err)
	}
	h.Publisher().FinalizeFormatLevel()
	h.format.v.Store(1)
	h.log.Printf("blockmaster: cluster format level finalized at 1 (%d hosts with work or a report read it)", len(counted))
	return false, nil
}

// recordReadsLevel keeps server's last reported level after a heartbeat: in
// memory, and on its node record when it changed, so an idle host is judged
// by it across restarts. Settling and writing happen under readsKeepMu, so
// two heartbeats cannot leave the older level on disk. A failed write fails
// closed without refusing anything: the host is marked unkept (the finalize
// refuses it, its status shows read_level_not_kept) until a later write
// succeeds; the error is returned for the log.
func (h *Host) recordReadsLevel(server string) error {
	h.readsKeepMu.Lock()
	defer h.readsKeepMu.Unlock()
	level, ok := h.reads.settle(server, h.servedBy(server))
	if !ok || h.lifecycle == nil {
		return nil
	}
	if hook := h.testAfterReadsSettle; hook != nil {
		hook()
	}
	if _, err := h.lifecycle.Nodes.RecordReadsLevel(server, level); err != nil {
		if h.readsUnkept == nil {
			h.readsUnkept = map[string]bool{}
		}
		h.readsUnkept[server] = true
		return fmt.Errorf("node %s: keeping its read level %d: %w", server, level, err)
	}
	delete(h.readsUnkept, server)
	return nil
}

// readsLevelUnkept says server's last read level failed to be kept durably.
func (h *Host) readsLevelUnkept(server string) bool {
	h.readsKeepMu.Lock()
	defer h.readsKeepMu.Unlock()
	return h.readsUnkept[server]
}

// lastReadsLevel is server's last reported level: from this master's
// reports, else from its node record (a report before a restart).
func (h *Host) lastReadsLevel(server string) (uint32, bool) {
	if l, ok := h.reads.lastOf(server); ok {
		return l, true
	}
	if h.lifecycle != nil {
		if rec, ok := h.lifecycle.Nodes.GetNode(server); ok && rec.ReadsLevel != nil {
			return *rec.ReadsLevel, true
		}
	}
	return 0, false
}

// finalizeHosts are the hosts the finalize must find at the new level: every
// host that holds a placement, a lease or an assignment, and every host with
// a last reported level. A registered host with neither (an idle spare that
// never reported: with one process per volume it may never) does not block
// the finalize; if it later runs an old binary the grant gate refuses it.
func (h *Host) finalizeHosts() []string {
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
	var out []string
	for s := range candidates {
		if _, known := h.lastReadsLevel(s); known || h.readsLevelUnkept(s) || len(h.volumesServedBy(s)) > 0 {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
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
	if _, ok := h.lifecycle.Nodes.GetNode(server); !ok {
		return fmt.Errorf("retire refused: host %q is not registered", server)
	}
	if vols := h.volumesServedBy(server); len(vols) > 0 {
		return errHostHoldsWork{server: server, volumes: vols}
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
	already, err := s.host.FinalizeFormat(req.GetLevel())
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
	return &control.FinalizeFormatResponse{FormatLevel: s.host.formatLevel(), Already: already}, nil
}

// FormatLevel is the cluster's format level, read-only.
func (s *services) FormatLevel(ctx context.Context, _ *control.FormatLevelRequest) (*control.FormatLevelResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &control.FormatLevelResponse{FormatLevel: s.host.formatLevel()}, nil
}

// RetireHost is the RPC of Host.RetireHost. It holds the workspace lock, as
// a placement does, so no placement onto the host lands between its check
// and the removal.
func (s *services) RetireHost(ctx context.Context, req *control.RetireHostRequest) (*control.RetireHostResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.host.workspaceMu.Lock()
	defer s.host.workspaceMu.Unlock()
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
