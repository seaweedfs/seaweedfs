package protocol

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"runtime"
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

func TestDecodeTaggedFieldsRejectsCountBeyondData(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _, err := DecodeTaggedFields([]byte{0xff, 0xff, 0xff, 0xff, 0x0f})
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("expected an error for a tagged field count larger than the data")
	}
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 1<<20 {
		t.Fatalf("allocated %d bytes for a 5 byte input", grown)
	}
}

func TestDecodeTaggedFieldsAcceptsEmptyFields(t *testing.T) {
	fields, consumed, err := DecodeTaggedFields([]byte{2, 0, 0, 1, 1, 'x'})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if consumed != 6 || len(fields.Fields) != 2 || string(fields.Fields[1].Data) != "x" {
		t.Fatalf("consumed=%d fields=%+v", consumed, fields.Fields)
	}
}
