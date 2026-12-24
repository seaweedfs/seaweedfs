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
// makes to address, until it is closed. Its connections report the host a
// loopback connection to address would come from, and admits, if set, is
// asked at each dial whether a client from that host may connect this way.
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

// DialInProcess connects to the in-process listener serving address. ok is
// false when there is none, and the caller dials the network instead.
func DialInProcess(ctx context.Context, address string) (conn net.Conn, ok bool, err error) {
	v, found := inProcessListeners.Load(address)
	if !found {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	l := v.(*inProcessListener)
	if l.admits != nil && !l.admits(l.addr.IP.String()) {
		return nil, false, nil
	}
	server, client := net.Pipe()
	select {
	case l.conns <- &inProcessConn{Conn: server, addr: l.addr}:
		return &inProcessConn{Conn: client, addr: l.addr}, true, nil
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

// inProcessConn reports the listener's address for both ends, as a loopback
// connection to it would show the same host on both.
type inProcessConn struct {
	net.Conn
	addr *net.TCPAddr
}

func (c *inProcessConn) LocalAddr() net.Addr  { return c.addr }
func (c *inProcessConn) RemoteAddr() net.Addr { return c.addr }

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
