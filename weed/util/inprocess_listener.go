package util

import (
	"context"
	"net"
	"strconv"
	"sync"
	"time"
)

// An in-process listener lets a client in the same process reach a server
// through memory instead of the loopback network stack, which saves the two
// socket copies every request and response body would take.
var inProcessListeners sync.Map // address -> *inProcessListener

type inProcessListener struct {
	address string
	addr    *net.TCPAddr
	// unbound is where a TCP dial to addr that leaves its source to the OS
	// comes from, or nil when that is not known.
	unbound *net.TCPAddr
	admits  func(host string) bool
	conns   chan net.Conn
	done    chan struct{}
	once    sync.Once
}

// NewInProcessListener returns a listener that serves the dials this process
// makes to address, until it is closed. Each connection reports the host a TCP
// connection of the same dial would come from, and admits, if set, is asked at
// each dial whether a client from that host may connect. When the host of
// address does not resolve, that host is unknown and the listener serves no
// dials.
func NewInProcessListener(address string, admits func(host string) bool) net.Listener {
	addr, resolved := inProcessAddr(address)
	l := &inProcessListener{
		address: address,
		addr:    addr,
		admits:  admits,
		conns:   make(chan net.Conn),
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
	source := l.unbound
	if from != nil {
		source = &net.TCPAddr{IP: from.IP, Port: l.addr.Port}
	}
	if source == nil || (l.admits != nil && !l.admits(source.IP.String())) {
		return nil, false, nil
	}
	server, client := net.Pipe()
	select {
	case l.conns <- &inProcessConn{Conn: server, local: l.addr, remote: source}:
		return &inProcessConn{Conn: client, local: source, remote: l.addr}, true, nil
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
}

func (c *inProcessConn) LocalAddr() net.Addr  { return c.local }
func (c *inProcessConn) RemoteAddr() net.Addr { return c.remote }

func inProcessAddr(address string) (addr *net.TCPAddr, resolved bool) {
	host, port, _ := net.SplitHostPort(address)
	p, _ := strconv.Atoi(port)
	ip := net.ParseIP(host)
	if ip == nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		ips, err := net.DefaultResolver.LookupIP(ctx, "ip", host)
		if err != nil || len(ips) == 0 {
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
