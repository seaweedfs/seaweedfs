package nvme_test

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// One host at a time. The tests run in a synctest bubble over in-memory
// connections: after settle every goroutine of the target is blocked, so "not
// answered" is a fact and not a time that passed.

const (
	oneHostSubsys = "nqn.2026-04.example.v3:subsys"
	hostA         = "nqn.2026-12.example.host:a"
	hostB         = "nqn.2026-12.example.host:b"
	oneHostLimit  = 10 * time.Second // the bubble's clock, no real time

	statusBusy    = 0x0302 // Connect: Controller Busy (81h), no Do Not Retry
	statusInvalid = 0x8304 // Connect: 82h, Do Not Retry
)

// storeLog is the store: it records each write that it finished, and can hold
// writes of one LBA inside. A held write does not end when it is cancelled.
type storeLog struct {
	frontend.Backend
	mu      sync.Mutex
	done    []string
	inside  int
	holdLBA int64
	release chan struct{}   // nil: nothing is held
	durable []string        // what the last sync that succeeded covers
	onSync  func() error    // inside a sync, before it covers anything
	openErr error           // of every later opening
	parks   bool            // every write waits until it is cancelled
	waiting context.Context // of such a write

	cancelledFirst atomic.Bool // it was cancelled before its connection closed

	// onOpen, if set, runs in every later opening.
	onOpen func(context.Context) error
}

func (s *storeLog) opened(ctx context.Context) error {
	if s.onOpen != nil {
		if err := s.onOpen(ctx); err != nil {
			return err
		}
	}
	return s.openErr
}

// Sync covers the writes that had ended when it was called.
func (s *storeLog) Sync(context.Context) error {
	covered := s.writes()
	s.mu.Lock()
	onSync := s.onSync
	s.mu.Unlock()
	if onSync != nil {
		if err := onSync(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.durable = covered
	return nil
}

// powerLoss is what the store has after a loss of power now.
func (s *storeLog) powerLoss() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.durable...)
}

func (s *storeLog) Write(ctx context.Context, offset int64, p []byte) (int, error) {
	lba := offset / int64(nvme.DefaultBlockSize)
	s.mu.Lock()
	s.inside++
	if s.parks {
		s.waiting = ctx
		s.mu.Unlock()
		<-ctx.Done()
		return 0, ctx.Err()
	}
	hold := s.release
	if lba != s.holdLBA {
		hold = nil
	}
	s.mu.Unlock()
	if hold != nil {
		<-hold
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inside--
	s.done = append(s.done, writeName(lba, p[0]))
	return len(p), nil
}

func writeName(lba int64, tag byte) string { return fmt.Sprintf("%c@%d", tag, lba) }

// has says if the write came to its end in the store; writes lists all of them.
func (s *storeLog) has(lba int64, tag byte) bool {
	for _, w := range s.writes() {
		if w == writeName(lba, tag) {
			return true
		}
	}
	return false
}

func (s *storeLog) writes() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.done...)
}

func (s *storeLog) held() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inside
}

type oneHostRig struct {
	t      *testing.T
	store  *storeLog
	target *nvme.Target
	conns  chan net.Conn
	logs   *logText
}

// logText keeps what the target logs.
type logText struct {
	mu   sync.Mutex
	text strings.Builder
}

func (l *logText) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logText) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

func newOneHostRig(t *testing.T, prepare func(*nvme.Target)) *oneHostRig {
	t.Helper()
	store := &storeLog{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})}
	listener := &cancelTestListener{conns: make(chan net.Conn), done: make(chan struct{})}
	logs := &logText{}
	target := nvme.NewTarget(nvme.TargetConfig{
		SubsysNQN: oneHostSubsys, VolumeID: "v1", Logger: log.New(logs, "", 0),
		Provider:        cancelProviderFunc(func(ctx context.Context, _ string) (frontend.Backend, error) { return store, store.opened(ctx) }),
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return listener, nil },
	})
	if prepare != nil {
		prepare(target)
	}
	if _, err := target.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	return &oneHostRig{t: t, store: store, target: target, conns: listener.conns, logs: logs}
}

// settle returns when every goroutine of the target waits for something that
// only the test can give.
func (r *oneHostRig) settle() { synctest.Wait() }

// answer is one response on the wire, or the end of the connection.
type answer struct {
	resp nvme.CapsuleResponse
	err  error
}

func (a answer) String() string {
	if a.err != nil {
		return fmt.Sprintf("no answer, the connection ended (%v)", a.err)
	}
	return fmt.Sprintf("status 0x%04x (SCT=%d SC=0x%02x)", a.resp.Status, a.resp.Status>>9&7, a.resp.Status>>1&0xff)
}

func (a answer) success() bool { return a.err == nil && a.resp.Status == 0 }

// is says if the answer is that status, all bits of it.
func (a answer) is(status uint16) bool { return a.err == nil && a.resp.Status == status }

// queue is one connection of a host.
type queue struct {
	rig     *oneHostRig
	conn    net.Conn
	w       *nvme.Writer
	answers chan answer
	cid     uint16
}

func (r *oneHostRig) dial() *queue {
	r.t.Helper()
	client, server := net.Pipe()
	r.t.Cleanup(func() { _ = client.Close() })
	if r.store.parks {
		server = &orderConn{Conn: server, store: r.store}
	}
	select {
	case r.conns <- server:
	case <-time.After(oneHostLimit):
		r.t.Fatal("the target did not accept a connection")
	}
	q := &queue{rig: r, conn: client, w: nvme.NewWriter(client), answers: make(chan answer, 8)}
	if err := q.w.SendHeaderOnly(0x0, &nvme.ICRequest{PDUMaxR2T: 1}, 120); err != nil {
		r.t.Fatalf("send ICReq: %v", err)
	}
	rd := nvme.NewReader(client)
	var ic nvme.ICResponse
	if ch, err := rd.Dequeue(); err != nil || ch.Type != 0x1 {
		r.t.Fatalf("no ICResp: type 0x%x, %v", ch.Type, err)
	}
	if err := rd.Receive(&ic); err != nil {
		r.t.Fatalf("ICResp: %v", err)
	}
	go func() {
		for {
			ch, err := rd.Dequeue()
			if err == nil && ch.Type != 0x5 {
				err = fmt.Errorf("PDU type 0x%x, want a response", ch.Type)
			}
			var resp nvme.CapsuleResponse
			if err == nil {
				err = rd.Receive(&resp)
			}
			q.answers <- answer{resp, err}
			if err != nil {
				return
			}
		}
	}()
	return q
}

// got returns the answer that is there now, if any.
func (q *queue) got() (answer, bool) {
	q.rig.settle()
	select {
	case a := <-q.answers:
		return a, true
	default:
		return answer{}, false
	}
}

// must waits for the answer, and fails with what when the limit is reached.
func (q *queue) must(what string) answer {
	q.rig.t.Helper()
	select {
	case a := <-q.answers:
		return a
	case <-time.After(oneHostLimit):
		q.rig.t.Fatalf("%s: neither an answer nor the end of the connection within %v", what, oneHostLimit)
		return answer{}
	}
}

// send puts a command with its data on the wire. A connection that the target
// has ended gives its error through answers.
func (q *queue) send(cmd nvme.CapsuleCommand, data []byte) {
	q.cid++
	cmd.CID = q.cid
	_ = q.conn.SetWriteDeadline(time.Now().Add(oneHostLimit))
	_ = q.w.SendWithData(0x4, 0, &cmd, 64, data)
}

func (q *queue) connect(host string, qid, cntlID uint16) {
	q.connectAs(host, host[len(host)-1], qid, cntlID)
}

func (q *queue) connectAs(host string, id byte, qid, cntlID uint16) {
	q.connectFull(host, [16]byte{id}, qid, cntlID)
}

func (q *queue) connectFull(host string, id [16]byte, qid, cntlID uint16) {
	data := make([]byte, 1024)
	(&nvme.ConnectData{HostID: id, CNTLID: cntlID, SubNQN: oneHostSubsys, HostNQN: host}).Marshal(data)
	q.send(nvme.CapsuleCommand{OpCode: 0x7f, FCType: 0x01, D10: uint32(qid) << 16}, data)
}

func (q *queue) write(lba int64, tag byte) {
	data := make([]byte, nvme.DefaultBlockSize)
	for i := range data {
		data[i] = tag
	}
	q.send(nvme.CapsuleCommand{OpCode: 0x01, NSID: 1, D10: uint32(lba)}, data)
}

// login connects the admin queue of host, and returns its controller.
func (r *oneHostRig) login(host string) (*queue, uint16) {
	r.t.Helper()
	q := r.dial()
	q.connect(host, 0, 0xffff)
	a := q.must("admin connect of " + host)
	if !a.success() {
		r.t.Fatalf("admin connect of %s: %v; want success", host, a)
	}
	return q, uint16(a.resp.DW0)
}

func (r *oneHostRig) dataQueue(host string, cntlID uint16) *queue {
	r.t.Helper()
	q := r.dial()
	q.connect(host, 1, cntlID)
	if a := q.must("data connect of " + host); !a.success() {
		r.t.Fatalf("data connect of %s: %v; want success", host, a)
	}
	return q
}

func (r *oneHostRig) mustWrite(q *queue, lba int64, tag byte) {
	r.t.Helper()
	q.write(lba, tag)
	if a := q.must(fmt.Sprintf("write %c", tag)); !a.success() || !r.store.has(lba, tag) {
		r.t.Fatalf("write %c: %v, in the store: %v; want success and in the store", tag, a, r.store.has(lba, tag))
	}
}

// While host A is connected, host B gets an error on the wire, and A writes on.
func TestOneHostSecondHostIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		_, ctrlA := r.login(hostA)
		dataA := r.dataQueue(hostA, ctrlA)
		r.mustWrite(dataA, 1, 'a')

		adminB := r.dial()
		adminB.connect(hostB, 0, 0xffff)
		got := adminB.must("admin connect of host B")
		if got.success() {
			dataB := r.dataQueue(hostB, uint16(got.resp.DW0))
			r.mustWrite(dataB, 1, 'b')
			r.mustWrite(dataA, 1, 'c')
			t.Fatalf("host B was let in while host A is connected: admin connect %v; both wrote LBA 1, the store has %v", got, r.store.writes())
		}
		if !got.is(statusBusy) {
			t.Fatalf("host B: %v; want busy without Do Not Retry, 0x%04x", got, statusBusy)
		}
		r.mustWrite(dataA, 2, 'd')
	})
}

// Writes that wait when the target stops get no answer: the host sends them
// again after a planned restart. A status would tell the guest that they failed.
func TestOneHostAStopDoesNotFailWaitingWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		_, ctrl := r.login(hostA)
		r.store.parks = true
		q := r.dataQueue(hostA, ctrl)
		q.write(1, 'x')
		r.settle()
		if n := r.store.held(); n != 1 {
			t.Fatalf("setup: %d writes wait, want 1", n)
		}
		_ = r.target.Close()
		if a := q.must("the end of the connection"); a.err == nil {
			t.Fatalf("the waiting write was answered at the stop: %v", a)
		}
		if r.store.cancelledFirst.Load() {
			t.Fatal("the write was cancelled while its connection was open: its failure can reach the host")
		}
	})
}

// orderConn sees at its first Close whether the waiting write was cancelled before.
type orderConn struct {
	net.Conn
	store *storeLog
	once  sync.Once
}

func (c *orderConn) Close() error {
	c.once.Do(func() {
		c.store.mu.Lock()
		defer c.store.mu.Unlock()
		c.store.cancelledFirst.Store(c.store.waiting != nil && c.store.waiting.Err() != nil)
	})
	return c.Conn.Close()
}

// When the admin connection of a host has ended, its data connection cannot
// write any more, and ends.
func TestOneHostDataEndsWithAdmin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		admin, ctrl := r.login(hostA)
		data := r.dataQueue(hostA, ctrl)
		r.mustWrite(data, 1, 'a')

		_ = admin.conn.Close()
		r.settle()
		if n := r.target.ConnectedHosts(); n != 0 {
			t.Fatalf("the admin connection is closed, but %d hosts are connected", n)
		}
		data.write(2, 'x')
		got := data.must("write after the admin connection ended")
		r.settle() // a write without an answer could still be on its way
		if r.store.has(2, 'x') {
			t.Fatalf("a write after the end of the admin connection reached the store: %v, the store has %v", got, r.store.writes())
		}
		if got.err == nil {
			got = data.must("end of the data connection")
		}
		if got.err == nil {
			t.Fatalf("the data connection goes on after its admin connection ended: %v", got)
		}
	})
}

// A new login waits until a write of the connection before it has left the store.
func TestOneHostLoginWaitsForHeldWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		release := sync.OnceFunc(func() { close(r.store.release) })
		r.store.holdLBA, r.store.release = 7, make(chan struct{})
		t.Cleanup(release)
		admin, ctrl := r.login(hostA)
		data := r.dataQueue(hostA, ctrl)
		data.write(7, 'x')
		r.settle()
		if r.store.held() != 1 {
			t.Fatalf("%d writes are inside the store, want the held one", r.store.held())
		}
		_ = data.conn.Close()
		_ = admin.conn.Close()
		r.settle()

		again := r.dial()
		again.connect(hostA, 0, 0xffff)
		got, answered := again.got()
		if answered && got.success() {
			t.Fatalf("the new login was answered with %v while %d write of the old connection was still inside the store", got, r.store.held())
		}
		release()
		if !answered {
			got = again.must("the new login after the held write returned")
		} else {
			if !got.is(statusBusy) {
				t.Fatalf("the new login: %v; want it to wait, or busy, 0x%04x", got, statusBusy)
			}
			again = r.dial()
			again.connect(hostA, 0, 0xffff)
			got = again.must("the second new login")
		}
		if !got.success() {
			t.Fatalf("the held write has returned, but the new login got %v", got)
		}
		r.mustWrite(r.dataQueue(hostA, uint16(got.resp.DW0)), 7, 'y')
		if w := r.store.writes(); len(w) != 2 || w[1] != writeName(7, 'y') {
			t.Fatalf("the store has %v; want the old write first and the new one last", w)
		}
	})
}

// A data connect that found its controller, and then stands still while that
// controller ends and the host logs in again, is refused. The new login may wait
// for it. It never goes on beside the new login.
func TestOneHostStoppedDataConnectIsNotLeftOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		goOn := make(chan struct{})
		release := sync.OnceFunc(func() { close(goOn) })
		stopped := make(chan struct{}, 1)
		var first atomic.Bool
		r := newOneHostRig(t, func(tg *nvme.Target) {
			nvme.SetTestBeforeEntry(tg, func(qid uint16) {
				if qid != 0 && first.CompareAndSwap(false, true) {
					stopped <- struct{}{}
					<-goOn
				}
			})
		})
		t.Cleanup(release)
		admin, ctrl := r.login(hostA)
		old := r.dial()
		old.connect(hostA, 1, ctrl)
		select {
		case <-stopped:
		case <-time.After(oneHostLimit):
			t.Fatal("the data connect did not reach the stop after the lookup")
		}
		_ = admin.conn.Close()
		again := r.dial()
		again.connect(hostA, 0, 0xffff)
		early, answered := again.got()

		release()
		got := old.must("the stopped data connect")
		login := early
		if !answered {
			login = again.must("the new login after the stopped connect went on")
		}
		if login.is(statusBusy) {
			again = r.dial()
			again.connect(hostA, 0, 0xffff)
			login = again.must("the second new login")
		}
		if !login.success() {
			t.Fatalf("the new login got %v; want success", login)
		}
		if got.success() {
			old.write(3, 'x')
			after := old.must("write on the stopped data connection")
			r.settle()
			t.Fatalf("the stopped data connect went on under the ended controller %d (%v) beside the new login as controller %d (answered before it: %v), and wrote: %v, the store has %v",
				ctrl, got, uint16(login.resp.DW0), answered, after, r.store.writes())
		}
		if !got.is(statusInvalid) {
			t.Fatalf("the stopped data connect: %v; want 0x%04x", got, statusInvalid)
		}
	})
}

// mustEnd requires that the target ends the connection, without an answer.
func (q *queue) mustEnd(what string) {
	q.rig.t.Helper()
	if a := q.must(what); a.err == nil {
		q.rig.t.Fatalf("%s: %v; want the end of the connection", what, a)
	}
}

// The new login of the same host ends the old one, which looks alive.
func TestOneHostNewLoginReplacesTheOld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		oldAdmin, oldCtrl := r.login(hostA)
		oldData := r.dataQueue(hostA, oldCtrl)
		r.mustWrite(oldData, 1, 'a')

		_, ctrl := r.login(hostA)
		oldData.write(2, 'x')
		oldData.mustEnd("write on the old data connection")
		oldAdmin.mustEnd("the old admin connection")
		r.settle()
		r.mustWrite(r.dataQueue(hostA, ctrl), 3, 'b')
		if r.store.has(2, 'x') || r.target.ConnectedHosts() != 1 {
			t.Fatalf("after the new login the store has %v and %d hosts are connected; want no x@2 and 1 host", r.store.writes(), r.target.ConnectedHosts())
		}
	})
}

// The same host has the same name AND the same identifier.
func TestOneHostNameAndIdentifierBothCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		_, ctrl := r.login(hostA)
		data := r.dataQueue(hostA, ctrl)
		for _, other := range []struct {
			what, name string
			id         byte
		}{{"the same name, another identifier", hostA, 'b'}, {"another name, the same identifier", hostB, 'a'}} {
			q := r.dial()
			q.connectAs(other.name, other.id, 0, 0xffff)
			if got := q.must("login"); !got.is(statusBusy) {
				t.Fatalf("login with %s: %v; want 0x%04x", other.what, got, statusBusy)
			}
			q = r.dial()
			q.connectAs(other.name, other.id, 1, ctrl)
			if got := q.must("data connect"); !got.is(statusInvalid) {
				t.Fatalf("data connect with %s: %v; want 0x%04x", other.what, got, statusInvalid)
			}
		}
		r.mustWrite(data, 1, 'a')
	})
}

// A write of the old login that does not end in time: the new login gets busy,
// and nobody gets in, however often they try, until the write has ended.
func TestOneHostBusyWhileTheOldWriteIsHeld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		release := sync.OnceFunc(func() { close(r.store.release) })
		r.store.holdLBA, r.store.release = 7, make(chan struct{})
		t.Cleanup(release)
		_, ctrl := r.login(hostA)
		data := r.dataQueue(hostA, ctrl)
		data.write(7, 'x')
		r.settle()

		for try := 1; try <= 2; try++ {
			start := time.Now()
			again := r.dial()
			again.connect(hostA, 0, 0xffff)
			got := again.must("a new login while the write is held")
			if took := time.Since(start); !got.is(statusBusy) || took != 5*time.Second {
				t.Fatalf("new login %d while %d write is held: %v after %v; want 0x%04x after 5s", try, r.store.held(), got, took, statusBusy)
			}
			start = time.Now()
			b := r.dial()
			b.connect(hostB, 0, 0xffff)
			got = b.must("host B while the write is held")
			if took := time.Since(start); !got.is(statusBusy) || took != 0 {
				t.Fatalf("host B while the old login is closing: %v after %v; want 0x%04x at once", got, took, statusBusy)
			}
			late := r.dial()
			late.connect(hostA, 1, ctrl)
			if got := late.must("data connect to the closing login"); !got.is(statusInvalid) {
				t.Fatalf("data connect to the closing login: %v; want 0x%04x", got, statusInvalid)
			}
		}
		release()
		r.settle()
		_, ctrl = r.login(hostA)
		r.mustWrite(r.dataQueue(hostA, ctrl), 7, 'y')
		if w := r.store.writes(); len(w) != 2 || w[0] != writeName(7, 'x') || w[1] != writeName(7, 'y') {
			t.Fatalf("the store has %v; want the old write, then the new one", w)
		}
	})
}

// The old login ends in time, but the new one is held up until its own time is
// over: it gets busy and does not get in.
func TestOneHostExpiredLoginDoesNotGetIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var stall atomic.Bool
		gate := make(chan struct{})
		r := newOneHostRig(t, func(tg *nvme.Target) {
			nvme.SetTestBeforeEntry(tg, func(uint16) {
				if stall.Load() {
					<-gate
				}
			})
		})
		release := sync.OnceFunc(func() { close(r.store.release) })
		r.store.holdLBA, r.store.release = 7, make(chan struct{})
		t.Cleanup(release)
		_, ctrl := r.login(hostA)
		r.dataQueue(hostA, ctrl).write(7, 'x')
		r.settle()

		again := r.dial()
		again.connect(hostA, 0, 0xffff)
		r.settle() // it waits for the held write
		stall.Store(true)
		release()
		select {
		case a := <-again.answers:
			t.Fatalf("the new login was answered before it was let go on: %v", a)
		case <-time.After(6 * time.Second): // its 5 s are over
		}
		close(gate)
		got := again.must("a new login that was held up past its time")
		stall.Store(false)
		r.settle()
		if n := r.target.ConnectedHosts(); !got.is(statusBusy) || n != 0 {
			t.Fatalf("a login whose time was over: %v, %d hosts connected; want 0x%04x and none", got, n, statusBusy)
		}
		_, ctrl = r.login(hostA)
		r.mustWrite(r.dataQueue(hostA, ctrl), 7, 'y')
	})
}

// Two new logins of the host wait for the same old one: one gets in, and the
// other does not push it out.
func TestOneHostTwoNewLoginsOneGetsIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		release := sync.OnceFunc(func() { close(r.store.release) })
		r.store.holdLBA, r.store.release = 7, make(chan struct{})
		t.Cleanup(release)
		_, ctrl := r.login(hostA)
		r.dataQueue(hostA, ctrl).write(7, 'x')
		r.settle()

		var in, busy int
		logins := []*queue{r.dial(), r.dial()}
		for _, q := range logins {
			q.connect(hostA, 0, 0xffff)
			if got, answered := q.got(); answered {
				t.Fatalf("a new login was answered while the old write is held: %v", got)
			}
		}
		release()
		for _, q := range logins {
			switch got := q.must("a new login"); {
			case got.success():
				in++
				ctrl = uint16(got.resp.DW0)
			case got.is(statusBusy):
				busy++
			default:
				t.Fatalf("a new login: %v; want success or 0x%04x", got, statusBusy)
			}
		}
		r.settle()
		if n := r.target.ConnectedHosts(); in != 1 || busy != 1 || n != 1 {
			t.Fatalf("%d logins got in, %d busy, %d hosts connected; want 1, 1, 1", in, busy, n)
		}
		r.mustWrite(r.dataQueue(hostA, ctrl), 1, 'y')
	})
}
