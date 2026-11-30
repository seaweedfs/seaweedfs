package broker

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/buffered_queue"
)

// Keep the first flushed batch queued while subsequent flushes can reuse the
// log buffer's pooled storage.
func TestFollowerQueuedBufferRetainsBytes(t *testing.T) {
	queue := buffered_queue.NewBufferedQueue[memBuffer](4)
	broker := &MessageQueueBroker{}
	lb := broker.buildFollowerLogBuffer(queue)
	defer func() { lb.ShutdownLogBuffer(); lb.WaitForShutdown(); queue.CloseInput() }()
	if err := lb.InitializeOffsetFromExistingData(func() (int64, error) { return 99, nil }); err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{'A'}, 64)
	var original []byte
	for i := 0; i < 8; i++ {
		data := bytes.Repeat([]byte{byte('A' + i)}, 64)
		if err := lb.AddDataToBuffer([]byte("key"), data, 1_000_000_000+int64(i)*100_000_000); err != nil {
			t.Fatal(err)
		}
		lb.ForceFlush()
		first, ok := queue.PeekHead()
		if !ok {
			t.Fatal("completed flush did not queue follower data")
		}
		if i == 0 {
			original = bytes.Clone(first.buf)
		}
		if !bytes.Equal(first.buf, original) {
			var entry filer_pb.LogEntry
			var decodeErr error
			if len(first.buf) < 4 {
				decodeErr = fmt.Errorf("short header")
			} else {
				size := int(binary.BigEndian.Uint32(first.buf[:4]))
				if size+4 > len(first.buf) {
					decodeErr = fmt.Errorf("truncated frame: announced=%d slice=%d", size, len(first.buf))
				} else {
					decodeErr = entry.UnmarshalVT(first.buf[4 : 4+size])
				}
			}
			t.Fatalf("queued first buffer changed after later flush %d: want_data=%q actual_data=%q decode_error=%v first_offset=%d", i, want, entry.Data, decodeErr, entry.Offset)
		}
	}
}
