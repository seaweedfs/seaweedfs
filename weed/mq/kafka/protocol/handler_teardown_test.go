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
// a response that the peer never reads.
type unreadConn struct {
	net.Conn
	request io.Reader
	writing chan struct{}
	once    sync.Once
}

func (c *unreadConn) Read(p []byte) (int, error) {
	n, err := c.request.Read(p)
	if err == io.EOF {
		<-c.writing
	}
	return n, err
}

func (c *unreadConn) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}

func TestHandleConnReturnsWhileAResponseWriteIsBlocked(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	conn := &unreadConn{
		Conn:    server,
		request: bytes.NewReader([]byte{0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 1, 0, 0}),
		writing: make(chan struct{}),
	}

	done := make(chan error, 1)
	go func() { done <- NewTestHandlerWithMock(&FastMockHandler{}).HandleConn(context.Background(), conn) }()

	select {
	case <-done:
	case <-time.After(DefaultTimeoutConfig().WriteTimeout + 10*time.Second):
		t.Fatal("HandleConn did not return while its response write was blocked")
	}
}
