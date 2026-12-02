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

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// readsLevels holds the format read level each reporting process of a
// server sent (its latest heartbeat's reads_level), in memory only. One
// server id is shared by its per-volume processes, which may run different
// binaries, so a server reads the lowest level any of its processes reported
// within the freshness window (a process silent longer has gone). A
// registered server with no such report reads level 0: unknown counts as
// old, so a silent host never lets the format be finalized past it.
type readsLevels struct {
	mu     sync.Mutex
	window time.Duration
	now    func() time.Time
	procs  map[string]map[string]procLevel // server -> process -> report
}

type procLevel struct {
	level uint32
	seen  time.Time
}

func newReadsLevels(window time.Duration) *readsLevels {
	return &readsLevels{window: window, now: time.Now, procs: map[string]map[string]procLevel{}}
}

// note records the level process (of server) reported now.
func (r *readsLevels) note(server, process string, level uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.procs[server] == nil {
		r.procs[server] = map[string]procLevel{}
	}
	r.procs[server][process] = procLevel{level: level, seen: r.now()}
}

// of is the lowest level server's processes reported within the window,
// and whether any did.
func (r *readsLevels) of(server string) (uint32, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cutoff := r.now().Add(-r.window)
	var low uint32
	found := false
	for p, e := range r.procs[server] {
		if e.seen.Before(cutoff) {
			delete(r.procs[server], p)
			continue
		}
		if !found || e.level < low {
			low, found = e.level, true
		}
	}
	return low, found
}

// below names server's processes that reported a level below level within
// the window, sorted, each as "process (reads level N)".
func (r *readsLevels) below(server string, level uint32) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	cutoff := r.now().Add(-r.window)
	var out []string
	for p, e := range r.procs[server] {
		if !e.seen.Before(cutoff) && e.level < level {
			out = append(out, fmt.Sprintf("%s (reads level %d)", p, e.level))
		}
	}
	sort.Strings(out)
	return out
}

// heartbeatProcess names the reporting process of a heartbeat: its slot's
// incarnation (new on every process start), else its slot's data address.
func heartbeatProcess(slots []*control.HeartbeatSlot) string {
	for _, s := range slots {
		if s.GetIncarnation() != "" {
			return s.GetIncarnation()
		}
	}
	for _, s := range slots {
		if s.GetDataAddr() != "" {
			return s.GetDataAddr()
		}
	}
	return ""
}

// formatLevelState is the cluster's format level in memory: 0 until the
// operator finalizes the v1.1 format.
type formatLevelState struct{ v atomic.Uint32 }

// formatLevel is the cluster's format level: 0 until the operator
// finalizes the v1.1 format.
func (h *Host) formatLevel() uint32 { return h.format.v.Load() }

// formatEligible reports whether server may be given new work (placement, a
// move, a failover) at the cluster's format level: its binary reads that
// level. At level 0 every server is.
func (h *Host) formatEligible(server string) bool {
	level := h.formatLevel()
	if level == 0 {
		return true
	}
	reads, ok := h.reads.of(server)
	return ok && reads >= level
}

// formatTooOld names why server is not format-eligible, or "" when it is.
func (h *Host) formatTooOld(server string) string {
	if h.formatEligible(server) {
		return ""
	}
	reads, ok := h.reads.of(server)
	if !ok {
		return fmt.Sprintf("node %q has not reported its format read level; the cluster's format level is %d", server, h.formatLevel())
	}
	return fmt.Sprintf("node %q reads format level %d (the lowest of its processes); the cluster's format level is %d (binary_too_old)", server, reads, h.formatLevel())
}

// belowLevel lists the given servers whose reported read level is below
// level, or that have not reported, sorted, each with what it reported.
func (h *Host) belowLevel(servers []string, level uint32) []string {
	var out []string
	for _, s := range servers {
		reads, ok := h.reads.of(s)
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("%s (no report)", s))
		case reads < level:
			out = append(out, fmt.Sprintf("%s (process %s)", s, strings.Join(h.reads.below(s, level), ", ")))
		}
	}
	sort.Strings(out)
	return out
}

// errFormatHostsTooOld is a finalize refused for registered hosts that do
// not read the new level; errHostHoldsWork a retire refused for a host that
// holds work. Both name what refused them.
type errFormatHostsTooOld struct{ hosts []string }

func (e errFormatHostsTooOld) Error() string {
	return fmt.Sprintf("format finalize refused: registered hosts do not read format level 1: %s; upgrade each one, or retire it (sw-block cluster retire-host)", strings.Join(e.hosts, ", "))
}

type errHostHoldsWork struct {
	server  string
	volumes []string
}

func (e errHostHoldsWork) Error() string {
	return fmt.Sprintf("retire refused: host %q holds a lease or an assignment for volumes %s; move them first", e.server, strings.Join(e.volumes, ", "))
}

// FinalizeFormat raises the cluster's format level to 1 (FormatGate:
// Finalize; FormatGateMaster: the one durable step). It is refused while any
// registered host has not reported reads_level >= 1 since this master
// started. Otherwise, in order: the attestation envelope is written durably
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
	var registered []string
	if h.lifecycle != nil {
		for _, n := range h.lifecycle.Nodes.ListNodes() {
			registered = append(registered, n.ServerID)
		}
	}
	if below := h.belowLevel(registered, 1); len(below) > 0 {
		return false, errFormatHostsTooOld{hosts: below}
	}
	if _, err := h.attest.finalize(); err != nil {
		return false, fmt.Errorf("format finalize: %w", err)
	}
	h.Publisher().FinalizeFormatLevel()
	h.format.v.Store(1)
	h.log.Printf("blockmaster: cluster format level finalized at 1 (%d registered hosts read it)", len(registered))
	return false, nil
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
		return fmt.Errorf("retire: %w", err)
	}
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
		return nil, lifecycleclient.WithReason(status.New(codes.FailedPrecondition, err.Error()), lifecycleclient.ReasonFormatHostsTooOld).Err()
	case err != nil && req.GetLevel() != 1:
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case err != nil:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	return &control.FinalizeFormatResponse{FormatLevel: s.host.formatLevel(), Already: already}, nil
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
	switch {
	case errors.As(err, &holds):
		return nil, lifecycleclient.WithReason(status.New(codes.FailedPrecondition, err.Error()), lifecycleclient.ReasonHostHoldsWork).Err()
	case err != nil:
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &control.RetireHostResponse{ServerId: req.GetServerId()}, nil
}
