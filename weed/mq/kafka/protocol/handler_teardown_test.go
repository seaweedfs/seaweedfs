package protocol

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// unreadConn delivers one request, then reports end of input once the server is writing
// a response that the peer never reads, or once the test is done.
type unreadConn struct {
	net.Conn
	request io.Reader
	writing chan struct{}
	done    chan struct{}
	once    sync.Once
}

func (c *unreadConn) Read(p []byte) (int, error) {
	n, err := c.request.Read(p)
	if err == io.EOF {
		select {
		case <-c.writing:
		case <-c.done:
		}
	}
	return n, err
}

func (c *unreadConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

// SetWriteDeadline brings a deadline within the WriteTimeout in, so the test does not
// wait it out. A zero or later deadline is kept and leaves the write blocked.
func (c *unreadConn) SetWriteDeadline(t time.Time) error {
	if t.IsZero() || t.After(time.Now().Add(DefaultTimeoutConfig().WriteTimeout)) {
		return c.Conn.SetWriteDeadline(t)
	}
	return c.Conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
}

func TestHandleConnReturnsWhileAResponseWriteIsBlocked(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	conn := &unreadConn{
		Conn:    server,
		request: bytes.NewReader([]byte{0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 1, 0, 0}),
		writing: make(chan struct{}),
		done:    make(chan struct{}),
	}
	h := NewTestHandlerWithMock(&FastMockHandler{})
	defer h.Close()

	done := make(chan error, 1)
	go func() { done <- h.HandleConn(context.Background(), conn) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("HandleConn: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(conn.done)
		client.Close()
		<-done
		t.Fatal("HandleConn did not return while its response write was blocked")
	}
	select {
	case <-conn.writing:
	default:
		t.Fatal("HandleConn returned before it wrote a response")
	}
}
