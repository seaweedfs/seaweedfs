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

func allocatedBytes(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestParseGroupRequestsBoundCountsByData(t *testing.T) {
	h := &Handler{}
	hugeCount := []byte{0xff, 0xff, 0xff, 0xff}

	if grown := allocatedBytes(func() {
		if _, err := h.parseDescribeGroupsRequest(hugeCount, 0); err == nil {
			t.Error("expected an error for a group count larger than the request")
		}
	}); grown > 1<<20 {
		t.Fatalf("DescribeGroups allocated %d bytes for a 4 byte body", grown)
	}

	var req *ListGroupsRequest
	if grown := allocatedBytes(func() {
		req, _ = h.parseListGroupsRequest(append(hugeCount, 0, 6, 'S', 't', 'a', 'b', 'l', 'e'), 4)
	}); grown > 1<<20 {
		t.Fatalf("ListGroups allocated %d bytes for a 12 byte body", grown)
	}
	if req == nil || len(req.StatesFilter) == 0 || req.StatesFilter[0] != "Stable" {
		t.Fatalf("unexpected states filter: %+v", req)
	}
}

func TestParseFetchRequestBoundsCountsByData(t *testing.T) {
	h := &Handler{}
	fixed := make([]byte, 12) // replica_id, max_wait, min_bytes
	hugeTopics := append(append([]byte{}, fixed...), 0xff, 0xff, 0xff, 0xff)
	hugePartitions := append(append([]byte{}, fixed...), 0, 0, 0, 1, 0, 1, 't', 0xff, 0xff, 0xff, 0xff)

	for name, body := range map[string][]byte{"topics": hugeTopics, "partitions": hugePartitions} {
		if grown := allocatedBytes(func() {
			if _, err := h.parseFetchRequest(0, body); err == nil {
				t.Errorf("%s: expected an error for a count larger than the request", name)
			}
		}); grown > 1<<20 {
			t.Fatalf("%s: allocated %d bytes for a %d byte body", name, grown, len(body))
		}
	}
}

func TestParseOffsetFetchRequestIgnoresWireCountForCapacity(t *testing.T) {
	h := &Handler{}
	// a topic count of -1 would be a null array, so the huge count here is the largest positive one
	body := []byte{0, 1, 'g', 0x7f, 0xff, 0xff, 0xff, 0, 1, 't', 0xff, 0xff, 0xff, 0xff, 0, 0, 0, 7}
	var req *OffsetFetchRequest
	if grown := allocatedBytes(func() {
		req, _ = h.parseOffsetFetchRequest(body)
	}); grown > 1<<20 {
		t.Fatalf("allocated %d bytes for a %d byte body", grown, len(body))
	}
	if req == nil || len(req.Topics) != 1 || req.Topics[0].Name != "t" || len(req.Topics[0].Partitions) != 1 || req.Topics[0].Partitions[0] != 7 {
		t.Fatalf("unexpected request: %+v", req)
	}
}

func TestParseMetadataTopicsIgnoresWireCountForCapacity(t *testing.T) {
	h := &Handler{}
	body := []byte{0x00, 0x0f, 0x42, 0x40, 0, 1, 't'}
	var topics []string
	if grown := allocatedBytes(func() {
		topics = h.parseMetadataTopics(body)
	}); grown > 1<<20 {
		t.Fatalf("allocated %d bytes for a %d byte body", grown, len(body))
	}
	if len(topics) != 1 || topics[0] != "t" {
		t.Fatalf("unexpected topics: %v", topics)
	}
}
