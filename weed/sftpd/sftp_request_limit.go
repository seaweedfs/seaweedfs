package sftpd

import (
	"encoding/binary"
	"io"
	"sync"
)

const (
	// maxUnanswered is how many requests of a session may wait for their reply;
	// OpenSSH's client sends as many by default.
	maxUnanswered = 64
	// maxSessions is how many sessions a connection may have, as in sshd.
	maxSessions = 10
	// maxPathLength is PATH_MAX on Linux.
	maxPathLength = 4096
)

// requestLimiter reads the next request of an SFTP session only while fewer
// than maxUnanswered are without a reply. pkg/sftp itself reads on, and keeps
// the replies to what was sent after a slow request in memory.
type requestLimiter struct {
	io.ReadWriteCloser
	unanswered chan struct{}
	closed     chan struct{}
	closeOnce  sync.Once
	in, out    packetPosition
}

func newRequestLimiter(rw io.ReadWriteCloser) *requestLimiter {
	return &requestLimiter{
		ReadWriteCloser: rw,
		unanswered:      make(chan struct{}, maxUnanswered),
		closed:          make(chan struct{}),
	}
}

func (l *requestLimiter) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if l.in.atStart() {
		select {
		case l.unanswered <- struct{}{}:
		case <-l.closed:
			return 0, io.EOF
		}
	}
	n, err := l.ReadWriteCloser.Read(p[:min(len(p), l.in.left())])
	l.in.advance(p[:n])
	return n, err
}

// Write gets a reply in one call or in two.
func (l *requestLimiter) Write(p []byte) (int, error) {
	n, err := l.ReadWriteCloser.Write(p)
	if err != nil {
		// the rest of this reply is not sent
		l.out = packetPosition{}
	} else {
		for rest := p; len(rest) > 0; {
			k := min(len(rest), l.out.left())
			l.out.advance(rest[:k])
			rest = rest[k:]
		}
	}
	if l.out.atStart() {
		select {
		case <-l.unanswered:
		default:
		}
	}
	return n, err
}

func (l *requestLimiter) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.ReadWriteCloser.Close()
}

// packetPosition follows a stream of packets, each behind its length.
type packetPosition struct {
	size [4]byte
	n    int // bytes of size that are there
	body int // bytes of the packet still to come
}

func (p *packetPosition) atStart() bool { return p.n == 0 }

func (p *packetPosition) left() int {
	if p.n < len(p.size) {
		return len(p.size) - p.n
	}
	return p.body
}

// advance takes at most left bytes.
func (p *packetPosition) advance(b []byte) {
	if p.n < len(p.size) {
		p.n += copy(p.size[p.n:], b)
		if p.n < len(p.size) {
			return
		}
		p.body = int(binary.BigEndian.Uint32(p.size[:]))
	} else {
		p.body -= len(b)
	}
	if p.body == 0 {
		p.n = 0
	}
}
