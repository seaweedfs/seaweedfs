package nvme

// NVMe-oF target — listener + accept loop.
//
// Symmetric with core/frontend/iscsi/target.go: one Target per
// volume, opens a frontend.Backend per session via the supplied
// frontend.Provider.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// ProbeBackendProvider supplies a borrowed backend for metadata-only ANA path
// probing when the write-ready Provider.Open path is not available.
type ProbeBackendProvider interface {
	ProbeBackend(ctx context.Context, volumeID string) (frontend.Backend, error)
}

// TargetConfig configures an NVMe-oF Target.
type TargetConfig struct {
	// Transport selects the NVMe-oF listener. Empty means TCP. RDMA is a
	// reserved seam and currently returns ErrTransportUnsupported.
	Transport Transport

	// Listen address (":0" for tests).
	Listen string

	// SubsysNQN is the subsystem NVMe Qualified Name advertised
	// to hosts. Currently informational — T2 minimal Connect
	// accepts any SubNQN; will be enforced when discovery / multi-
	// subsystem support lands.
	SubsysNQN string

	// VolumeID handed to Provider.Open.
	VolumeID string

	// Provider supplies the frontend.Backend per session.
	Provider frontend.Provider

	// ProbeProvider is optional. If Provider.Open returns ErrNotReady and ANA
	// reports a non-optimized path, the target uses this backend for admin
	// connect / Identify / ANA log visibility. Data commands remain rejected
	// by a metadata-only IOHandler.
	ProbeProvider ProbeBackendProvider

	// ControllerID is the first CNTLID allocated by this target. Zero uses 1.
	// Multi-path deployments must configure distinct values per target serving
	// the same SubsysNQN; Linux rejects duplicate controller IDs inside one
	// subsystem.
	ControllerID uint16

	// IO handler tunables (block size, volume size, NSID).
	// Zero values pick T2 defaults.
	Handler HandlerConfig

	// FaultGate, if set, is asked before each answer of an I/O queue.
	FaultGate *frontend.FaultGate

	// MaxH2CDataLength is the NVMe/TCP H2C data cap advertised in ICResp and
	// mirrored by Identify IOCCSZ/MDTS. Zero preserves the 32KiB default.
	MaxH2CDataLength uint32

	// Logger (nil → log.Default).
	Logger *log.Logger

	// ListenerFactory is test/future-transport injection. Nil uses the built-in
	// TCP listener and explicit RDMA unsupported boundary.
	ListenerFactory ListenerFactory
}

// Target is an NVMe-oF target.
type Target struct {
	cfg TargetConfig

	mu       sync.Mutex
	ln       net.Listener
	sessions sync.WaitGroup
	logger   Logger
	closed   chan struct{}
	conns    map[net.Conn]struct{} // every open connection; guarded by mu
	cut      bool                  // CutConnections was called; guarded by mu
	// Shared by all connections of this volume; guarded by mu.
	nextWriteFailureLog time.Time

	// Admin controller registry — populated on admin-queue
	// Connect (§3.1 A10.5 + R3), looked up on IO-queue Connect
	// to validate the host's CNTLID claim. One host at a time: it holds at
	// most one controller, which stays until its last session has ended.
	ctrlMu     sync.Mutex // also guards closing and sessions of a controller
	ctrls      map[uint16]*adminController
	nextCntlID uint16 // monotonic allocator; with a login newCntlID goes round
	// reserved are the numbers of open logins, notIn the connections that are
	// not in yet (openLogin). None of them is a session.
	reserved map[uint16]struct{}
	notIn    int
	// testBeforeLoginLate, test-only, runs when the time of a login is over and
	// before that counts.
	testBeforeLoginLate func()
	// testBeforeEntry, test-only, runs in a Connect of queue qid right before
	// the one step that checks and enters its session.
	testBeforeEntry func(qid uint16)
	// rights, if set, lets only the host in that an attach named; set before
	// Start, its state guarded by ctrlMu.
	rights *hostRights

	stats targetStats
}

// Retryable failures can arrive on many connections at once. Keep the first
// cause immediately, then emit at most one diagnostic per second per target.
func (t *Target) allowWriteFailureLog(now time.Time) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if now.Before(t.nextWriteFailureLog) {
		return false
	}
	t.nextWriteFailureLog = now.Add(time.Second)
	return true
}

// NewTarget builds a Target. Provider must be non-nil.
func NewTarget(cfg TargetConfig) *Target {
	if cfg.Provider == nil {
		panic("nvme: NewTarget: Provider required")
	}
	if err := ValidateMaxH2CDataLength(cfg.MaxH2CDataLength); err != nil {
		panic("nvme: NewTarget: invalid MaxH2CDataLength: " + err.Error())
	}
	lg := cfg.Logger
	if lg == nil {
		lg = log.Default()
	}
	nextCntlID := cfg.ControllerID
	if nextCntlID == 0 || nextCntlID == 0xffff {
		nextCntlID = 1
	}
	return &Target{
		cfg:        cfg,
		logger:     stdlogAdapter{l: lg},
		closed:     make(chan struct{}),
		ctrls:      map[uint16]*adminController{},
		reserved:   map[uint16]struct{}{},
		nextCntlID: nextCntlID, // 0 is reserved; 0xFFFF is "request new" on Connect.
	}
}

// maxCntlID is the last number of a controller; those above have meanings of their
// own, and 0 is none.
const maxCntlID = 0xFFEF

// newCntlID returns the next number that no session and no open login has. There
// is one: at most maxNotIn are reserved. Numbers come again, so it is only for
// logins: their data queues enter the very login that they named (enterIO). The
// caller holds ctrlMu.
func (t *Target) newCntlID() uint16 {
	for {
		if t.nextCntlID == 0 || t.nextCntlID > maxCntlID {
			t.nextCntlID = 1
		}
		id := t.nextCntlID
		t.nextCntlID++
		_, reserved := t.reserved[id]
		if !reserved && t.ctrls[id] == nil {
			return id
		}
	}
}

// allocAdminController allocates a fresh CNTLID and registers
// an admin controller for it. Returns the new controller with register
// state initialized per NVMe 1.3 boot semantics. The caller holds ctrlMu.
func (t *Target) allocAdminController(subNQN, hostNQN, volumeID string) *adminController {
	id := t.nextCntlID
	t.nextCntlID++
	return t.addAdminController(id, subNQN, hostNQN, volumeID)
}

func (t *Target) addAdminController(id uint16, subNQN, hostNQN, volumeID string) *adminController {
	ctrl := newAdminController(id, subNQN, hostNQN, volumeID)
	t.ctrls[id] = ctrl
	return ctrl
}

// lookupAdminController returns nil if no such controller exists. The caller
// holds ctrlMu.
func (t *Target) lookupAdminController(id uint16) *adminController {
	return t.ctrls[id]
}

// releaseAdminController removes a controller from the registry
// when its last session has ended. The caller holds ctrlMu.
func (t *Target) releaseAdminController(ctrl *adminController) {
	if t.ctrls[ctrl.cntlID] == ctrl {
		delete(t.ctrls, ctrl.cntlID)
	}
}

// loginWait is how long a login waits for the sessions of the login that it
// replaces: a write ends within its budget, plus one second. It ends the wait
// only; the old login stays closing until its sessions have ended.
const loginWait = frontend.WriteCommandBudget + time.Second

// enterAdmin makes s the admin queue of a new controller, or returns nil and the
// status of the refusal: its host does not have the right (hostRights), or the
// target is busy: another host is connected, or the sessions of this host's
// login before have not ended in time. The same host is the same name and
// identifier; its new login ends the old one.
func (t *Target) enterAdmin(ctx context.Context, s *Session, cd *ConnectData) (*adminController, uint16) {
	// No Do Not Retry: the host that is connected now may go.
	busy := MakeStatusField(SCTCommandSpecific, SCConnectControllerBusy, false)
	ctx, cancel := context.WithTimeout(ctx, loginWait)
	defer cancel()
	for waited := false; ; waited = true {
		if hook := t.testBeforeEntry; hook != nil {
			hook(0)
		}
		ctrl, old, refused := t.tryEnterAdmin(ctx, s, cd)
		if refused != 0 {
			return nil, refused
		}
		if ctrl != nil {
			return ctrl, 0
		}
		if old == nil {
			return nil, busy
		}
		// A login found after the wait is not the one waited for: another
		// waiter was first, and this one must not push it out.
		if waited || old.hostNQN != cd.HostNQN || old.hostID != cd.HostID {
			return nil, busy
		}
		t.logger.Printf("nvme: a new login of %s ends its login cntlid=%d", t.hostText(cd), old.cntlID)
		t.endLogin(old, nil)
		select {
		case <-old.ended:
		case <-ctx.Done():
			return nil, busy
		}
	}
}

// tryEnterAdmin checks and enters in one step: it returns the new controller,
// or the one that is there. A login whose time is over gets neither: old.ended
// can come together with the end of ctx, and an expired login never gets in.
// The right is compared in the same step, so also after every wait.
func (t *Target) tryEnterAdmin(ctx context.Context, s *Session, cd *ConnectData) (ctrl, old *adminController, refused uint16) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	if ctx.Err() != nil {
		return nil, nil, 0
	}
	if refused := t.rights.refuse(cd); refused != 0 {
		return nil, nil, refused
	}
	for _, old := range t.ctrls {
		return nil, old, 0
	}
	if s.login != nil {
		ctrl = t.addAdminController(s.login.number, cd.SubNQN, cd.HostNQN, t.cfg.VolumeID)
	} else {
		ctrl = t.allocAdminController(cd.SubNQN, cd.HostNQN, t.cfg.VolumeID)
	}
	ctrl.hostID = cd.HostID
	ctrl.sessions[s] = struct{}{}
	t.leavePlace(s.login)
	return ctrl, nil, 0
}

// enterIO checks the claim of an I/O Connect and enters s in one step: a login
// that is closing takes nobody in. Numbers are used again, so a proof enters only
// the login that had the place at its Connect.
func (t *Target) enterIO(s *Session, cd *ConnectData) (*adminController, uint16, string) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	ctrl, refused, reason := t.claimed(cd)
	if ctrl == nil {
		return nil, refused, reason
	}
	if s.login != nil && s.login.ctrl != ctrl {
		return nil, 0, "belongs to a newer login"
	}
	ctrl.sessions[s] = struct{}{}
	t.leavePlace(s.login)
	return ctrl, 0, ""
}

// claimed returns the controller that an I/O Connect names, or why not and the
// status of the refusal: 0 when the claim fits no login (connectDataCNTLID). The
// caller holds ctrlMu.
func (t *Target) claimed(cd *ConnectData) (*adminController, uint16, string) {
	if refused := t.rights.refuse(cd); refused != 0 {
		return nil, refused, "refused: its host does not have the right to the volume now"
	}
	ctrl := t.lookupAdminController(cd.CNTLID)
	switch {
	case ctrl == nil:
		return nil, 0, "not found"
	case ctrl.closing:
		return nil, 0, "is closing"
	case cd.SubNQN != ctrl.subNQN:
		return nil, 0, fmt.Sprintf("SubNQN mismatch: got %q want %q", cd.SubNQN, ctrl.subNQN)
	case cd.HostNQN != ctrl.hostNQN:
		return nil, 0, fmt.Sprintf("HostNQN mismatch: got %q want %q", cd.HostNQN, ctrl.hostNQN)
	case cd.HostID != ctrl.hostID:
		return nil, 0, "HostID mismatch"
	}
	return ctrl, 0, ""
}

// endLogin marks the login of ctrl closing and closes its connections. It does
// not wait: each session leaves when its commands have ended. answering, if any,
// still sends the answer to its Disconnect and then closes by itself.
func (t *Target) endLogin(ctrl *adminController, answering *Session) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	ctrl.endLogin(answering)
}

// endLogin: the caller holds the target's ctrlMu.
func (c *adminController) endLogin(answering *Session) {
	c.closing = true
	for s := range c.sessions {
		if s != answering {
			_ = s.conn.Close()
		}
	}
}

// leave takes s off its controller after serve has returned, so none of its
// commands runs any more. The last one releases the controller.
func (t *Target) leave(s *Session) {
	if s.ctrl == nil {
		return
	}
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	delete(s.ctrl.sessions, s)
	if len(s.ctrl.sessions) == 0 {
		t.releaseAdminController(s.ctrl)
		close(s.ctrl.ended)
	}
}

// ConnectedHosts is how many hosts are connected now, 0 or 1: a host counts
// until the last command of its last session has ended.
func (t *Target) ConnectedHosts() int {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	return len(t.ctrls)
}

// Start binds and spawns the accept loop. Returns the bound addr.
func (t *Target) Start() (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ln != nil {
		return "", fmt.Errorf("nvme: Target already started")
	}
	listen := defaultListenerFactory
	if t.cfg.ListenerFactory != nil {
		listen = t.cfg.ListenerFactory
	}
	transport := normalizeTransport(t.cfg.Transport)
	ln, err := listen(transport, t.cfg.Listen)
	if err != nil {
		return "", fmt.Errorf("nvme: listen transport=%s addr=%q: %w", transport, t.cfg.Listen, err)
	}
	t.ln = ln
	go t.acceptLoop(ln)
	return ln.Addr().String(), nil
}

// Addr is the address that the target listens on, "" before Start.
func (t *Target) Addr() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ln == nil {
		return ""
	}
	return t.ln.Addr().String()
}

// CutConnections closes the listener and every connection, and waits for nobody:
// it is for the end of a process whose workers may hang.
func (t *Target) CutConnections() {
	t.mu.Lock()
	t.cut = true
	ln, conns := t.ln, slices.Collect(maps.Keys(t.conns))
	t.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

// enter keeps conn for CutConnections; false: that was before.
func (t *Target) enter(conn net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.cut {
		return false
	}
	if t.conns == nil {
		t.conns = map[net.Conn]struct{}{}
	}
	t.conns[conn] = struct{}{}
	return true
}

func (t *Target) forget(conn net.Conn) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.conns, conn)
}

// Close stops the accept loop and drains active sessions.
func (t *Target) Close() error {
	t.mu.Lock()
	select {
	case <-t.closed:
		t.mu.Unlock()
		return nil
	default:
		close(t.closed)
	}
	ln := t.ln
	t.mu.Unlock()
	t.logger.Printf("nvme: the target closes") // before the wait, which may have no end
	if ln != nil {
		_ = ln.Close()
	}
	t.sessions.Wait()
	st := t.Stats()
	t.logger.Printf("nvme: stats sessions=%d admin_connects=%d io_connects=%d reads=%d writes=%d flushes=%d inline_writes=%d inline_bytes=%d r2t_writes=%d r2t_bytes=%d h2c_pdus=%d h2c_bytes=%d c2h_pdus=%d c2h_bytes=%d",
		st.SessionsAccepted, st.AdminConnects, st.IOConnects,
		st.ReadCommands, st.WriteCommands, st.FlushCommands,
		st.InlineWriteCommands, st.InlineWriteBytes,
		st.R2TWriteCommands, st.R2TWriteBytes,
		st.H2CDataPDUs, st.H2CDataBytes,
		st.C2HDataPDUs, st.C2HDataBytes)
	return nil
}

// Stats returns a point-in-time transport counter snapshot.
func (t *Target) Stats() Stats {
	if t == nil {
		return Stats{}
	}
	return t.stats.snapshot()
}

func (t *Target) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-t.closed:
				return
			default:
				t.logger.Printf("nvme: accept: %v", err)
				if errors.Is(err, net.ErrClosed) {
					return // CutConnections closed it
				}
				// Out of file descriptors or of memory, for example. The next call can
				// succeed, and nobody would start this loop again.
				time.Sleep(time.Second)
				continue
			}
		}
		if err := frontend.EndIfHostVanishes(conn); err != nil {
			t.logger.Printf("nvme: a host that vanishes will keep its place: %v", err)
		}
		if !t.addSession() {
			_ = conn.Close()
			return
		}
		login, ok := t.takePlace()
		if !ok {
			t.sessions.Done()
			_ = conn.Close() // without an answer: a real host tries again
			continue
		}
		go t.handleConn(conn, login)
	}
}

// addSession counts a session that Close waits for; false: Close was before.
func (t *Target) addSession() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.closed:
		return false
	default:
		t.sessions.Add(1)
		return true
	}
}

func (t *Target) handleConn(conn net.Conn, login *openLogin) {
	defer t.sessions.Done()
	defer t.endOpenLogin(login, conn)
	defer conn.Close()
	if !t.enter(conn) {
		return
	}
	defer t.forget(conn)
	t.stats.sessionsAccepted.Add(1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		var late <-chan time.Time
		if login != nil {
			timer := time.NewTimer(time.Until(login.until))
			defer timer.Stop()
			late = timer.C
		}
		for {
			select {
			case <-t.closed:
			case <-late:
				if !t.loginLate(login) {
					late = nil
					continue
				}
			case <-ctx.Done():
				return
			}
			// The socket first: a write that cancel stops would else be answered
			// as failed for good. Open can still be waiting for provider readiness
			// before a session starts, and closing the socket cannot wake that wait.
			_ = conn.Close()
			cancel()
			return
		}
	}()

	metadataOnly := false
	backend, err := t.cfg.Provider.Open(ctx, t.cfg.VolumeID)
	if err != nil {
		var ok bool
		backend, metadataOnly, ok = t.tryProbeBackend(ctx, err)
		if !ok {
			t.logger.Printf("nvme: Provider.Open(%s): %v", t.cfg.VolumeID, err)
			return
		}
	}
	// BUG-005 fix (2026-04-22): do NOT close the Backend here.
	// The Provider owns Backend lifecycle — `DurableProvider`
	// caches one Backend per volumeID so multiple sessions share
	// the underlying LogicalStorage handle. Closing from the
	// per-session path would mark the cached Backend closed,
	// breaking the next session's I/O with ErrBackendClosed.
	// See sw-block/design/bugs/005_backend_close_cross_session.md.

	hcfg := t.cfg.Handler
	hcfg.Backend = backend
	hcfg.MetadataOnly = metadataOnly
	handler := NewIOHandler(hcfg)

	sess := newSession(conn, handler, t, t.cfg.SubsysNQN, t.logger)
	sess.login = login
	err = sess.serve(ctx)
	t.leave(sess)
	if err != nil && !errors.Is(err, net.ErrClosed) {
		t.logger.Printf("nvme: session error (%s): %v", conn.RemoteAddr(), err)
	}
}

func (t *Target) tryProbeBackend(ctx context.Context, openErr error) (frontend.Backend, bool, bool) {
	if t.cfg.ProbeProvider == nil || !errors.Is(openErr, frontend.ErrNotReady) {
		return nil, false, false
	}
	ana := t.cfg.Handler.ANA
	if ana == nil {
		return nil, false, false
	}
	switch ana.ANAState() {
	case ANAOptimized, ANAInaccessible:
		return nil, false, false
	}
	backend, err := t.cfg.ProbeProvider.ProbeBackend(ctx, t.cfg.VolumeID)
	if err != nil {
		t.logger.Printf("nvme: ProbeBackend(%s): %v", t.cfg.VolumeID, err)
		return nil, false, false
	}
	t.logger.Printf("nvme: Provider.Open(%s): %v; using ANA metadata probe backend", t.cfg.VolumeID, openErr)
	return backend, true, true
}

type stdlogAdapter struct{ l *log.Logger }

func (a stdlogAdapter) Printf(format string, args ...interface{}) {
	a.l.Printf(format, args...)
}
