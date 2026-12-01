package log_buffer

import (
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestReadMessagesAtOffset_EmptyBuffer(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = 0
	lb.offset = 0 // Empty buffer

	messages, nextOffset, hwm, endOfPartition, err := lb.ReadMessagesAtOffset(100, 10, 1024)

	// Reading from future offset (100) when buffer is at 0
	// Should return empty, no error
	if err != nil {
		t.Errorf("Expected no error for future offset, got %v", err)
	}
	if len(messages) != 0 {
		t.Errorf("Expected 0 messages, got %d", len(messages))
	}
	if nextOffset != 100 {
		t.Errorf("Expected nextOffset=100, got %d", nextOffset)
	}
	if !endOfPartition {
		t.Error("Expected endOfPartition=true for future offset")
	}
	if hwm != 0 {
		t.Errorf("Expected highWaterMark=0, got %d", hwm)
	}
}

func TestReadMessagesAtOffset_SingleMessage(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add a message
	entry := &filer_pb.LogEntry{
		TsNs:   time.Now().UnixNano(),
		Key:    []byte("key1"),
		Data:   []byte("value1"),
		Offset: 0,
	}
	if err := lb.AddLogEntryToBuffer(entry); err != nil {
		t.Fatalf("Failed to add log entry to buffer: %v", err)
	}

	// Read from offset 0
	messages, nextOffset, _, endOfPartition, err := lb.ReadMessagesAtOffset(0, 10, 1024)

	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}
	if len(messages) != 1 {
		t.Errorf("Expected 1 message, got %d", len(messages))
	}
	if nextOffset != 1 {
		t.Errorf("Expected nextOffset=1, got %d", nextOffset)
	}
	if !endOfPartition {
		t.Error("Expected endOfPartition=true after reading all messages")
	}
	if messages[0].Offset != 0 {
		t.Errorf("Expected message offset=0, got %d", messages[0].Offset)
	}
	if string(messages[0].Key) != "key1" {
		t.Errorf("Expected key='key1', got '%s'", string(messages[0].Key))
	}
}

func TestReadMessagesAtOffset_MultipleMessages(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add 5 messages
	for i := 0; i < 5; i++ {
		entry := &filer_pb.LogEntry{
			TsNs:   time.Now().UnixNano(),
			Key:    []byte("key"),
			Data:   []byte("value"),
			Offset: int64(i),
		}
		if err := lb.AddLogEntryToBuffer(entry); err != nil {
			t.Fatalf("Failed to add log entry to buffer: %v", err)
		}
	}

	// Read from offset 0, max 3 messages
	messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(0, 3, 10240)

	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}
	if len(messages) != 3 {
		t.Errorf("Expected 3 messages, got %d", len(messages))
	}
	if nextOffset != 3 {
		t.Errorf("Expected nextOffset=3, got %d", nextOffset)
	}

	// Verify offsets are sequential
	for i, msg := range messages {
		if msg.Offset != int64(i) {
			t.Errorf("Message %d: expected offset=%d, got %d", i, i, msg.Offset)
		}
	}
}

func TestReadMessagesAtOffset_StartFromMiddle(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add 10 messages (0-9)
	for i := 0; i < 10; i++ {
		entry := &filer_pb.LogEntry{
			TsNs:   time.Now().UnixNano(),
			Key:    []byte("key"),
			Data:   []byte("value"),
			Offset: int64(i),
		}
		if err := lb.AddLogEntryToBuffer(entry); err != nil {
			t.Fatalf("Failed to add log entry to buffer: %v", err)
		}
	}

	// Read from offset 5
	messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(5, 3, 10240)

	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}
	if len(messages) != 3 {
		t.Errorf("Expected 3 messages, got %d", len(messages))
	}
	if nextOffset != 8 {
		t.Errorf("Expected nextOffset=8, got %d", nextOffset)
	}

	// Verify we got messages 5, 6, 7
	expectedOffsets := []int64{5, 6, 7}
	for i, msg := range messages {
		if msg.Offset != expectedOffsets[i] {
			t.Errorf("Message %d: expected offset=%d, got %d", i, expectedOffsets[i], msg.Offset)
		}
	}
}

func TestReadMessagesAtOffset_MaxBytesLimit(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add messages with 100 bytes each
	for i := 0; i < 10; i++ {
		entry := &filer_pb.LogEntry{
			TsNs:   time.Now().UnixNano(),
			Key:    []byte("key"),
			Data:   make([]byte, 100), // 100 bytes
			Offset: int64(i),
		}
		if err := lb.AddLogEntryToBuffer(entry); err != nil {
			t.Fatalf("Failed to add log entry to buffer: %v", err)
		}
	}

	// Request with max 250 bytes (should get ~2 messages)
	messages, _, _, _, err := lb.ReadMessagesAtOffset(0, 100, 250)

	if err != nil {
		t.Errorf("Expected no error, got %v", err)
	}

	// Should get at least 1 message, but likely 2
	if len(messages) == 0 {
		t.Error("Expected at least 1 message")
	}
	if len(messages) > 3 {
		t.Errorf("Expected max 3 messages with 250 byte limit, got %d", len(messages))
	}
}

func TestReadMessagesAtOffset_ConcurrentReads(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add 100 messages
	for i := 0; i < 100; i++ {
		entry := &filer_pb.LogEntry{
			TsNs:   time.Now().UnixNano(),
			Key:    []byte("key"),
			Data:   []byte("value"),
			Offset: int64(i),
		}
		if err := lb.AddLogEntryToBuffer(entry); err != nil {
			t.Fatalf("Failed to add log entry to buffer: %v", err)
		}
	}

	// Start 10 concurrent readers at different offsets
	done := make(chan bool, 10)

	for reader := 0; reader < 10; reader++ {
		startOffset := int64(reader * 10)
		go func(offset int64) {
			messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(offset, 5, 10240)

			if err != nil {
				t.Errorf("Reader at offset %d: unexpected error: %v", offset, err)
			}
			if len(messages) != 5 {
				t.Errorf("Reader at offset %d: expected 5 messages, got %d", offset, len(messages))
			}
			if nextOffset != offset+5 {
				t.Errorf("Reader at offset %d: expected nextOffset=%d, got %d", offset, offset+5, nextOffset)
			}

			// Verify sequential offsets
			for i, msg := range messages {
				expectedOffset := offset + int64(i)
				if msg.Offset != expectedOffset {
					t.Errorf("Reader at offset %d: message %d has offset %d, expected %d",
						offset, i, msg.Offset, expectedOffset)
				}
			}

			done <- true
		}(startOffset)
	}

	// Wait for all readers
	for i := 0; i < 10; i++ {
		<-done
	}
}

func TestReadMessagesAtOffset_FutureOffset(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add 5 messages (0-4)
	for i := 0; i < 5; i++ {
		entry := &filer_pb.LogEntry{
			TsNs:   time.Now().UnixNano(),
			Key:    []byte("key"),
			Data:   []byte("value"),
			Offset: int64(i),
		}
		if err := lb.AddLogEntryToBuffer(entry); err != nil {
			t.Fatalf("Failed to add log entry to buffer: %v", err)
		}
	}

	// Try to read from offset 10 (future)
	messages, nextOffset, _, endOfPartition, err := lb.ReadMessagesAtOffset(10, 10, 10240)

	if err != nil {
		t.Errorf("Expected no error for future offset, got %v", err)
	}
	if len(messages) != 0 {
		t.Errorf("Expected 0 messages for future offset, got %d", len(messages))
	}
	if nextOffset != 10 {
		t.Errorf("Expected nextOffset=10, got %d", nextOffset)
	}
	if !endOfPartition {
		t.Error("Expected endOfPartition=true for future offset")
	}
}

func TestWaitForDataWithTimeout_DataAvailable(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Add message at offset 0
	entry := &filer_pb.LogEntry{
		TsNs:   time.Now().UnixNano(),
		Key:    []byte("key"),
		Data:   []byte("value"),
		Offset: 0,
	}
	if err := lb.AddLogEntryToBuffer(entry); err != nil {
		t.Fatalf("Failed to add log entry to buffer: %v", err)
	}

	// Wait for data at offset 0 (should return immediately)
	dataAvailable := lb.WaitForDataWithTimeout(0, 100)

	if !dataAvailable {
		t.Error("Expected data to be available at offset 0")
	}
}

func TestWaitForDataWithTimeout_NoData(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = 0
	lb.offset = 0

	// Don't add any messages, wait for offset 10

	// Wait for data at offset 10 with short timeout
	start := time.Now()
	dataAvailable := lb.WaitForDataWithTimeout(10, 50)
	elapsed := time.Since(start)

	if dataAvailable {
		t.Error("Expected no data to be available")
	}
	// Note: Actual wait time may be shorter if subscriber mechanism
	// returns immediately. Just verify no data was returned.
	t.Logf("Waited %v for timeout", elapsed)
}

func TestWaitForDataWithTimeout_DataArrives(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Start waiting in background
	done := make(chan bool)
	var dataAvailable bool

	go func() {
		dataAvailable = lb.WaitForDataWithTimeout(0, 500)
		done <- true
	}()

	// Add data after 50ms
	time.Sleep(50 * time.Millisecond)
	entry := &filer_pb.LogEntry{
		TsNs:   time.Now().UnixNano(),
		Key:    []byte("key"),
		Data:   []byte("value"),
		Offset: 0,
	}
	if err := lb.AddLogEntryToBuffer(entry); err != nil {
		t.Fatalf("Failed to add log entry to buffer: %v", err)
	}

	// Wait for result
	<-done

	if !dataAvailable {
		t.Error("Expected data to become available after being added")
	}
}

func TestGetHighWaterMark(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true

	// Initially should be 0
	hwm := lb.GetHighWaterMark()
	if hwm != 0 {
		t.Errorf("Expected initial HWM=0, got %d", hwm)
	}

	// Add messages (offsets 0-4)
	for i := 0; i < 5; i++ {
		entry := &filer_pb.LogEntry{
			TsNs:   time.Now().UnixNano(),
			Key:    []byte("key"),
			Data:   []byte("value"),
			Offset: int64(i),
		}
		if err := lb.AddLogEntryToBuffer(entry); err != nil {
			t.Fatalf("Failed to add log entry to buffer: %v", err)
		}
	}

	// HWM should be 5 (next offset to write, not last written offset)
	// This matches Kafka semantics where HWM = last offset + 1
	hwm = lb.GetHighWaterMark()
	if hwm != 5 {
		t.Errorf("Expected HWM=5 after adding 5 messages (0-4), got %d", hwm)
	}
}

func TestGetLogStartOffset(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = 10
	lb.offset = 20

	// offsets below the in-memory window are still on disk
	if lso := lb.GetLogStartOffset(); lso != 0 {
		t.Errorf("Expected LSO=0, got %d", lso)
	}

	lb.SetLogStartOffset(7)
	lb.SetLogStartOffset(3)
	if lso := lb.GetLogStartOffset(); lso != 7 {
		t.Errorf("Expected LSO=7 after it was raised to 7, got %d", lso)
	}
	if _, _, _, _, err := lb.ReadMessagesAtOffset(6, 10, 1024); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Errorf("read below the log start: %v, want ErrOffsetOutOfRange", err)
	}
}

// Once older files are purged, a disk chunk starts above its aligned start, so
// a read must find its offset by value rather than by position in the chunk.
func TestReadMessagesAtOffset_DiskChunkStartingAboveItsAlignedStart(t *testing.T) {
	const earliest, end = 1500, 3000
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = end
	lb.offset = end
	lb.ReadFromDiskFn = func(start MessagePosition, stopTsNs int64, eachLogEntryFn EachLogEntryFuncType) (MessagePosition, bool, error) {
		for offset := max(start.Offset, earliest); offset < end; offset++ {
			if done, err := eachLogEntryFn(&filer_pb.LogEntry{Offset: offset, Data: []byte("v")}); done || err != nil {
				return start, false, err
			}
		}
		return start, false, nil
	}

	for _, startOffset := range []int64{1600, 1501, 2400} {
		messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(startOffset, 5, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(messages) != 5 || messages[0].Offset != startOffset || messages[4].Offset != startOffset+4 || nextOffset != startOffset+5 {
			t.Fatalf("read at %d: %d messages from %v, next %d", startOffset, len(messages), messages, nextOffset)
		}
	}
}

// Files whose names sort out of offset order hand a disk read its entries out of
// order; each read must still return the messages at the offsets it asked for.
func TestReadMessagesAtOffset_DiskEntriesOutOfOrder(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = 300
	lb.offset = 300
	order := append([]int64{256, 257}, make([]int64, 0, 256)...)
	for offset := int64(0); offset < 256; offset++ {
		order = append(order, offset)
	}
	for offset := int64(258); offset < 300; offset++ {
		order = append(order, offset)
	}
	lb.ReadFromDiskFn = func(start MessagePosition, stopTsNs int64, eachLogEntryFn EachLogEntryFuncType) (MessagePosition, bool, error) {
		for _, offset := range order {
			if offset < start.Offset {
				continue
			}
			if done, err := eachLogEntryFn(&filer_pb.LogEntry{Offset: offset, Data: []byte("v")}); done || err != nil {
				return start, false, err
			}
		}
		return start, false, nil
	}

	for _, startOffset := range []int64{0, 255, 256, 3} {
		messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(startOffset, 3, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if len(messages) != 3 || messages[0].Offset != startOffset || messages[2].Offset != startOffset+2 || nextOffset != startOffset+3 {
			t.Fatalf("read at %d: %v, next %d", startOffset, messages, nextOffset)
		}
	}
}

// diskReadFrom serves offset-based disk reads from runs of offsets delivered in turn,
// as a reader that goes through the log files and then the parquet files does.
func diskReadFrom(runs ...[2]int64) LogReadFromDiskFuncType {
	return func(start MessagePosition, stopTsNs int64, eachLogEntryFn EachLogEntryFuncType) (MessagePosition, bool, error) {
		for _, run := range runs {
			for offset := max(run[0], start.Offset); offset <= run[1]; offset++ {
				if done, err := eachLogEntryFn(&filer_pb.LogEntry{Offset: offset, Data: []byte("v")}); done || err != nil {
					return start, false, err
				}
			}
		}
		return start, false, nil
	}
}

// A chunk cached while its later offsets were still in memory must not hide
// them once they are flushed and the memory has moved on.
func TestReadMessagesAtOffset_CachedChunkPrefix(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = 300
	lb.offset = 300
	lb.ReadFromDiskFn = diskReadFrom([2]int64{0, 99})
	if messages, _, _, _, err := lb.ReadMessagesAtOffset(50, 5, 1<<20); err != nil || len(messages) != 5 {
		t.Fatalf("read at 50: %d messages, %v", len(messages), err)
	}

	lb.ReadFromDiskFn = diskReadFrom([2]int64{0, 299})
	messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(150, 5, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) != 5 || messages[0].Offset != 150 || nextOffset != 155 {
		t.Fatalf("read at 150 past the cached prefix: %v, next %d", messages, nextOffset)
	}
}

// Log files and a parquet file compacted from them both hold offsets 1000-1499;
// each offset is returned once.
func TestReadMessagesAtOffset_DiskOffsetsInLogsAndParquet(t *testing.T) {
	lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
	lb.hasOffsets = true
	lb.bufferStartOffset = 1500
	lb.offset = 1500
	lb.ReadFromDiskFn = diskReadFrom([2]int64{1000, 1499}, [2]int64{0, 1499})

	for _, startOffset := range []int64{1100, 0} {
		messages, nextOffset, _, _, err := lb.ReadMessagesAtOffset(startOffset, 5, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for i, m := range messages {
			if m.Offset != startOffset+int64(i) {
				t.Fatalf("read at %d: message %d has offset %d", startOffset, i, m.Offset)
			}
		}
		if len(messages) != 5 || nextOffset != startOffset+5 {
			t.Fatalf("read at %d: %d messages, next %d", startOffset, len(messages), nextOffset)
		}
	}
}
