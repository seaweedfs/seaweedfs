package protocol

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestHandleConnAnswersApiVersionsWithShortClientFields(t *testing.T) {
	for name, frame := range map[string][]byte{
		"null client_id":   {0, 0, 0, 14, 0, 18, 0, 3, 0, 0, 0, 1, 0xff, 0xff, 0, 1, 1, 0},
		"overlong name":    {0, 0, 0, 9, 0, 18, 0, 3, 0, 0, 0, 1, 0xff},
		"overlong version": {0, 0, 0, 11, 0, 18, 0, 3, 0, 0, 0, 1, 2, 'a', 0x7f},
	} {
		t.Run(name, func(t *testing.T) {
			h := NewTestHandlerWithMock(&FastMockHandler{})
			server, client := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- h.HandleConn(context.Background(), server) }()
			defer func() {
				client.Close()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("HandleConn did not return after the client closed")
				}
			}()

			client.SetDeadline(time.Now().Add(5 * time.Second))
			if _, err := client.Write(frame); err != nil {
				t.Fatalf("write frame: %v", err)
			}
			var head [8]byte
			if _, err := io.ReadFull(client, head[:]); err != nil {
				t.Fatalf("read response: %v", err)
			}
			if got := binary.BigEndian.Uint32(head[4:]); got != 1 {
				t.Fatalf("correlation id = %d, want 1", got)
			}
		})
	}
}
