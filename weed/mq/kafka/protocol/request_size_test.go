package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"runtime"
	"testing"
	"time"
)

// A producer with a raised message.max.bytes sends requests above 1 MB; they are answered, not cut off.
func TestHandleConnRequestSize(t *testing.T) {
	for name, tc := range map[string]struct {
		size     uint32
		answered bool
	}{
		"5 MB":            {5 << 20, true},
		"above the limit": {maxRequestSize + 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			h := NewTestHandlerWithMock(&FastMockHandler{})
			server, client := net.Pipe()
			defer client.Close()
			done := make(chan error, 1)
			go func() { done <- h.HandleConn(context.Background(), server) }()
			client.SetDeadline(time.Now().Add(10 * time.Second))

			frame := binary.BigEndian.AppendUint32(nil, tc.size)
			if tc.answered {
				// ApiVersions v0 with correlation id 1, padded to the frame size
				body := make([]byte, tc.size)
				copy(body, []byte{0, 18, 0, 0, 0, 0, 0, 1, 0xff, 0xff})
				frame = append(frame, body...)
			}
			go client.Write(frame)
			var head [8]byte
			if _, err := io.ReadFull(client, head[:]); err != nil {
				t.Fatalf("read response: %v", err)
			}
			if got := binary.BigEndian.Uint32(head[4:]); tc.answered && got != 1 {
				t.Fatalf("correlation id = %d, want 1", got)
			}
			if !tc.answered {
				go io.Copy(io.Discard, client)
				select {
				case err := <-done:
					if err == nil {
						t.Fatal("an oversized request must end the connection with an error")
					}
				case <-time.After(5 * time.Second):
					t.Fatal("HandleConn kept the connection of an oversized request")
				}
			}
		})
	}
}

func TestReadRequestAllocatesAsBytesArrive(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := readRequest(bytes.NewReader(make([]byte, 10)), maxRequestSize)
	runtime.ReadMemStats(&after)
	if err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 4<<20 {
		t.Fatalf("a 10-byte frame allocated %d bytes", allocated)
	}

	want := bytes.Repeat([]byte{7}, 5<<20+3)
	got, err := readRequest(bytes.NewReader(want), len(want))
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read %d bytes, err %v; want the %d bytes sent", len(got), err, len(want))
	}
}
