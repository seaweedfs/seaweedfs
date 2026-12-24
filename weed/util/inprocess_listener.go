package util

import (
	"context"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// An in-process listener lets a client in the same process reach a server
// through memory instead of the loopback network stack, which saves the two
// socket copies every request and response body would take.
var inProcessListeners sync.Map // address -> *inProcessListener

type inProcessListener struct {
	address string
	addr    *net.TCPAddr
	named   bool
	// unbound is where a TCP dial to addr that leaves its source to the OS
	// comes from, or nil when that is not known.
	unbound *net.TCPAddr
	timeout time.Duration
	admits  func(host string) bool
	conns   chan *inProcessConn
	done    chan struct{}
	once    sync.Once
}

// NewInProcessListener returns a listener that serves the dials this process
// makes to address, until it is closed. Each connection reports the host a TCP
// connection of the same dial would come from, and admits, if set, is asked at
// each dial whether a client from that host may connect. With a timeout, a
// connection whose server end waits to read or write with no activity for
// that long is closed, as a Listener's connection would time out. When the
// host of address does not resolve to exactly one IP, which IP a TCP dial
// reaches is not known, and the listener serves no dials; a host name is
// resolved again at each dial, which goes to the network once the name no
// longer resolves to the listener's IP alone.
func NewInProcessListener(address string, timeout time.Duration, admits func(host string) bool) net.Listener {
	addr, resolved := inProcessAddr(context.Background(), address)
	host, _, _ := net.SplitHostPort(address)
	l := &inProcessListener{
		address: address,
		addr:    addr,
		named:   net.ParseIP(host) == nil,
		timeout: timeout,
		admits:  admits,
		conns:   make(chan *inProcessConn),
		done:    make(chan struct{}),
	}
	if resolved {
		l.unbound = unboundSource(addr)
		inProcessListeners.Store(address, l)
	}
	return l
}

func (l *inProcessListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		if c.idle != nil {
			c.idle.begin()
		}
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *inProcessListener) Close() error {
	l.once.Do(func() {
		inProcessListeners.CompareAndDelete(l.address, l)
		close(l.done)
	})
	return nil
}

func (l *inProcessListener) Addr() net.Addr {
	return l.addr
}

// DialInProcess connects to the in-process listener serving address. from is
// the source address the dial would bind over TCP, or nil when it leaves that
// to the OS, and then the source is the one the OS picks for address. ok is
// false when there is no listener, the source is not known or the listener
// does not admit it, and the caller dials the network instead.
func DialInProcess(ctx context.Context, address string, from *net.TCPAddr) (conn net.Conn, ok bool, err error) {
	v, found := inProcessListeners.Load(address)
	if !found {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	l := v.(*inProcessListener)
	if l.named {
		if addr, resolved := inProcessAddr(ctx, address); !resolved || !addr.IP.Equal(l.addr.IP) {
			return nil, false, nil
		}
	}
	source := l.unbound
	if from != nil {
		source = &net.TCPAddr{IP: from.IP, Port: l.addr.Port}
	}
	if source == nil || (l.admits != nil && !l.admits(source.IP.String())) {
		return nil, false, nil
	}
	server, client := net.Pipe()
	sc := &inProcessConn{Conn: server, local: l.addr, remote: source, server: true}
	cc := &inProcessConn{Conn: client, local: source, remote: l.addr}
	if l.timeout > 0 {
		sc.idle = &idleWatch{timeout: l.timeout, start: time.Now(), conn: server}
		sc.idle.spill.pipe = client
		sc.idle.spill.cond.L = &sc.idle.spill.mu
		cc.idle = sc.idle
	}
	select {
	case l.conns <- sc:
		return cc, true, nil
	case <-l.done:
		server.Close()
		client.Close()
		return nil, false, nil
	case <-ctx.Done():
		server.Close()
		client.Close()
		return nil, true, ctx.Err()
	}
}

type inProcessConn struct {
	net.Conn
	local, remote *net.TCPAddr
	server        bool
	idle          *idleWatch
}

func (c *inProcessConn) LocalAddr() net.Addr  { return c.local }
func (c *inProcessConn) RemoteAddr() net.Addr { return c.remote }

func (c *inProcessConn) Read(b []byte) (int, error) {
	if c.idle == nil {
		return c.Conn.Read(b)
	}
	if !c.server {
		return c.idle.spill.read(b, c.idle.touch)
	}
	c.idle.wait(&c.idle.reading, 1)
	defer c.idle.wait(&c.idle.reading, -1)
	return c.Conn.Read(b)
}

func (c *inProcessConn) Write(b []byte) (int, error) {
	if c.idle == nil || !c.server {
		return c.Conn.Write(b)
	}
	c.idle.wait(&c.idle.writing, 1)
	defer c.idle.wait(&c.idle.writing, -1)
	return c.Conn.Write(b)
}

func (c *inProcessConn) idleTimeout() time.Duration {
	if c.idle == nil || !c.server {
		return 0
	}
	return c.idle.timeout
}

func (c *inProcessConn) pauseIdleTimeout() {
	c.idle.handling.Add(1)
}

func (c *inProcessConn) resumeIdleTimeout() {
	c.idle.touch()
	c.idle.handling.Add(-1)
}

func (c *inProcessConn) SetDeadline(t time.Time) error {
	if c.idle == nil || c.server {
		return c.Conn.SetDeadline(t)
	}
	c.idle.spill.setReadDeadline(t)
	return c.Conn.SetWriteDeadline(t)
}

func (c *inProcessConn) SetReadDeadline(t time.Time) error {
	if c.idle == nil || c.server {
		return c.Conn.SetReadDeadline(t)
	}
	c.idle.spill.setReadDeadline(t)
	return nil
}

func (c *inProcessConn) Close() error {
	if c.idle != nil {
		if c.server {
			c.idle.stop()
		} else {
			c.idle.spill.close()
		}
	}
	return c.Conn.Close()
}

// idleWatch closes a connection once its server end has waited to read or
// write for timeout with no activity, which the client end reading also is:
// the rule a Conn keeps with deadlines over TCP, checked by one timer instead
// of a deadline set for each read and write. While a handler works on a
// request it has read in full, reading does not count (see pauseIdleTimeout).
// A write that waits that long first gets the buffer a TCP connection would
// have had (see spill), and only a write that still waits that long once the
// buffer is full ends the connection.
type idleWatch struct {
	timeout                    time.Duration
	start                      time.Time
	conn                       net.Conn
	reading, writing, handling atomic.Int32
	active                     atomic.Int64 // time since start at the last activity

	mu      sync.Mutex
	timer   *time.Timer
	stopped bool
	spill   spill
}

func (w *idleWatch) touch() {
	w.active.Store(int64(time.Since(w.start)))
}

func (w *idleWatch) wait(n *atomic.Int32, delta int32) {
	w.touch()
	n.Add(delta)
}

func (w *idleWatch) begin() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.stopped {
		w.timer = time.AfterFunc(w.timeout, w.check)
	}
}

func (w *idleWatch) check() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return
	}
	waiting := w.writing.Load() > 0 || (w.reading.Load() > 0 && w.handling.Load() == 0)
	idle := time.Since(w.start) - time.Duration(w.active.Load())
	if idle < w.timeout {
		w.timer.Reset(w.timeout - idle)
		return
	}
	if !waiting || (w.writing.Load() > 0 && w.spill.start(w.touch)) {
		w.timer.Reset(w.timeout)
		return
	}
	w.stopped = true
	_ = w.conn.Close()
}

func (w *idleWatch) stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = true
	if w.timer != nil {
		w.timer.Stop()
	}
}

// spillLimit is about as much of a response as loopback TCP holds while its
// client does not read.
const spillLimit = 4 << 20

// spill reads the client end of a connection for its client once the server
// end has waited to write for the idle timeout, into a buffer of up to
// spillLimit, so the server can finish a response that its client reads
// later, such as a chunk fetched ahead of its turn, as it could over TCP.
type spill struct {
	pipe     net.Conn
	mu       sync.Mutex
	cond     sync.Cond
	reading  int // client Reads on the pipe
	started  bool
	ring     []byte
	head, n  int // n bytes buffered from ring[head], wrapping around
	err      error
	deadline time.Time
	timer    *time.Timer
}

func (s *spill) read(b []byte, touch func()) (int, error) {
	s.mu.Lock()
	if !s.started {
		s.reading++
		s.mu.Unlock()
		n, err := s.pipe.Read(b)
		touch()
		s.mu.Lock()
		s.reading--
		s.mu.Unlock()
		return n, err
	}
	defer s.mu.Unlock()
	for {
		if s.err == io.ErrClosedPipe {
			return 0, s.err
		}
		if !s.deadline.IsZero() && !time.Now().Before(s.deadline) {
			return 0, os.ErrDeadlineExceeded
		}
		if s.n > 0 {
			break
		}
		if s.err != nil {
			return 0, s.err
		}
		s.cond.Wait()
	}
	k := copy(b, s.ring[s.head:min(s.head+s.n, len(s.ring))])
	s.head = (s.head + k) % len(s.ring)
	s.n -= k
	s.cond.Broadcast()
	return k, nil
}

// start begins spilling, unless it has begun already. It reports whether a
// waiting write may keep waiting: spilling just began, or the client is
// reading.
func (s *spill) start(touch func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reading > 0 {
		return true
	}
	if s.started || s.err != nil {
		return false
	}
	s.started = true
	s.ring = make([]byte, spillLimit)
	_ = s.pipe.SetReadDeadline(time.Time{})
	s.armDeadline()
	go s.fill(touch)
	return true
}

// fill reads the pipe into the free part of the ring that follows the
// buffered bytes, which a client Read leaves alone.
func (s *spill) fill(touch func()) {
	for {
		s.mu.Lock()
		for s.n == len(s.ring) && s.err == nil {
			s.cond.Wait()
		}
		if s.err != nil {
			s.mu.Unlock()
			return
		}
		if s.n == 0 {
			s.head = 0
		}
		tail, end := (s.head+s.n)%len(s.ring), len(s.ring)
		if tail < s.head {
			end = s.head
		}
		s.mu.Unlock()
		k, err := s.pipe.Read(s.ring[tail:end])
		touch()
		s.mu.Lock()
		s.n += k
		if err != nil && s.err == nil {
			s.err = err
		}
		s.cond.Broadcast()
		s.mu.Unlock()
		if err != nil {
			return
		}
	}
}

func (s *spill) setReadDeadline(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadline = t
	if !s.started {
		_ = s.pipe.SetReadDeadline(t)
		return
	}
	s.armDeadline()
}

func (s *spill) armDeadline() {
	if s.timer != nil {
		s.timer.Stop()
	}
	s.cond.Broadcast()
	if !s.deadline.IsZero() {
		s.timer = time.AfterFunc(time.Until(s.deadline), func() {
			s.mu.Lock()
			s.cond.Broadcast()
			s.mu.Unlock()
		})
	}
}

func (s *spill) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = io.ErrClosedPipe
	if s.timer != nil {
		s.timer.Stop()
	}
	s.cond.Broadcast()
}

var lookupInProcessIP = net.DefaultResolver.LookupIP

func inProcessAddr(ctx context.Context, address string) (addr *net.TCPAddr, resolved bool) {
	host, port, _ := net.SplitHostPort(address)
	p, _ := strconv.Atoi(port)
	ip := net.ParseIP(host)
	if ip == nil {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		ips, err := lookupInProcessIP(ctx, "ip", host)
		if err != nil || len(ips) != 1 {
			return &net.TCPAddr{Port: p}, false
		}
		ip = ips[0]
	}
	return &net.TCPAddr{IP: ip, Port: p}, true
}

// unboundSource asks the OS which source address it gives a dial to addr. A
// UDP connect makes the same route lookup as a TCP one, without sending.
func unboundSource(addr *net.TCPAddr) *net.TCPAddr {
	c, err := net.DialUDP("udp", nil, &net.UDPAddr{IP: addr.IP, Port: addr.Port})
	if err != nil {
		return nil
	}
	defer c.Close()
	return &net.TCPAddr{IP: c.LocalAddr().(*net.UDPAddr).IP, Port: addr.Port}
}
