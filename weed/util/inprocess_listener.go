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
	admits  func(host string) bool
	conns   chan net.Conn
	done    chan struct{}
	once    sync.Once
}

// NewInProcessListener returns a listener that serves the dials this process
// makes to address, until it is closed. Each connection reports the host a TCP
// connection of the same dial would come from, and admits, if set, is asked at
// each dial whether a client from that host may connect.
func NewInProcessListener(address string, admits func(host string) bool) net.Listener {
	l := &inProcessListener{
		address: address,
		addr:    inProcessAddr(address),
		admits:  admits,
		conns:   make(chan net.Conn),
		done:    make(chan struct{}),
	}
	inProcessListeners.Store(address, l)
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
// to the OS, which picks the listener's own IP for a local address. ok is
// false when there is no listener or it does not admit that host, and the
// caller dials the network instead.
func DialInProcess(ctx context.Context, address string, from *net.TCPAddr) (conn net.Conn, ok bool, err error) {
	v, found := inProcessListeners.Load(address)
	if !found {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	l := v.(*inProcessListener)
	source := l.addr
	if from != nil {
		source = &net.TCPAddr{IP: from.IP, Port: l.addr.Port}
	}
	if l.admits != nil && !l.admits(source.IP.String()) {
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

func inProcessAddr(address string) *net.TCPAddr {
	host, port, _ := net.SplitHostPort(address)
	ip := net.ParseIP(host)
	if ip == nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if ips, err := net.DefaultResolver.LookupIP(ctx, "ip", host); err == nil && len(ips) > 0 {
			ip = ips[0]
		} else {
			ip = net.IPv4(127, 0, 0, 1)
		}
	}
	p, _ := strconv.Atoi(port)
	return &net.TCPAddr{IP: ip, Port: p}
}
