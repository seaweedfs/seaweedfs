package sub_coordinator

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

type InflightMessageTracker struct {
	messages   map[string]int64
	mu         sync.Mutex
	timestamps *RingBuffer
	// acked is broadcast whenever a message leaves the tracker
	acked util.Signal
}

func NewInflightMessageTracker(capacity int) *InflightMessageTracker {
	return &InflightMessageTracker{
		messages:   make(map[string]int64),
		timestamps: NewRingBuffer(capacity),
	}
}

// EnflightMessage tracks the message with the key and timestamp.
// These messages are sent to the consumer group instances and waiting for ack.
func (imt *InflightMessageTracker) EnflightMessage(key []byte, tsNs int64) {
	// fmt.Printf("EnflightMessage(%s,%d)\n", string(key), tsNs)
	imt.mu.Lock()
	defer imt.mu.Unlock()
	k := string(key)
	imt.messages[k] = tsNs
	imt.timestamps.EnflightTimestamp(k, tsNs)
}

// AcknowledgeMessage acknowledges the message with the key and timestamp.
func (imt *InflightMessageTracker) AcknowledgeMessage(key []byte, tsNs int64) bool {
	// fmt.Printf("AcknowledgeMessage(%s,%d)\n", string(key), tsNs)
	imt.mu.Lock()
	defer imt.mu.Unlock()
	k := string(key)
	// A newer message with the key may have replaced this one after its wait timed out.
	imt.timestamps.AckTimestamp(k, tsNs)
	timestamp, exists := imt.messages[k]
	if !exists || timestamp != tsNs {
		return false
	}
	delete(imt.messages, k)
	imt.acked.Broadcast()
	return true
}

// WaitUntilAcked waits until no message with key is in flight, and reports
// whether that happened before ctx ended or timeout passed.
func (imt *InflightMessageTracker) WaitUntilAcked(ctx context.Context, key []byte, timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		imt.mu.Lock()
		_, found := imt.messages[string(key)]
		acked := imt.acked.Wait()
		imt.mu.Unlock()
		if !found {
			return true
		}
		select {
		case <-acked:
		case <-ctx.Done():
			return false
		case <-timer.C:
			return false
		}
	}
}

func (imt *InflightMessageTracker) GetOldestAckedTimestamp() int64 {
	imt.mu.Lock()
	defer imt.mu.Unlock()
	return imt.timestamps.OldestAckedTimestamp()
}

// IsInflight returns true if the message with the key is inflight.
func (imt *InflightMessageTracker) IsInflight(key []byte) bool {
	imt.mu.Lock()
	defer imt.mu.Unlock()
	_, found := imt.messages[string(key)]
	return found
}

// Cleanup clears all in-flight messages. This should be called when a subscriber disconnects
// to prevent messages from being stuck in the in-flight state indefinitely.
func (imt *InflightMessageTracker) Cleanup() int {
	imt.mu.Lock()
	defer imt.mu.Unlock()
	count := len(imt.messages)
	// Clear all in-flight messages
	imt.messages = make(map[string]int64)
	imt.acked.Broadcast()
	return count
}

type TimestampStatus struct {
	Key       string
	Timestamp int64
	Acked     bool
}

// RingBuffer represents a circular buffer to hold timestamps.
type RingBuffer struct {
	buffer        []*TimestampStatus
	head          int
	size          int
	maxTimestamp  int64
	maxAllAckedTs int64
}

// NewRingBuffer creates a new RingBuffer of the given capacity.
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = 1
	}
	return &RingBuffer{
		buffer: newBuffer(capacity),
	}
}

func newBuffer(capacity int) []*TimestampStatus {
	buffer := make([]*TimestampStatus, capacity)
	for i := range buffer {
		buffer[i] = &TimestampStatus{}
	}
	return buffer
}

// EnflightTimestamp adds a new timestamp to the ring buffer.
func (rb *RingBuffer) EnflightTimestamp(key string, timestamp int64) {
	// Only a backward seek rewinds the timestamps, and it sends the later messages again.
	for rb.size > 0 {
		last := (rb.head + len(rb.buffer) - 1) % len(rb.buffer)
		if rb.buffer[last].Timestamp <= timestamp {
			break
		}
		rb.head = last
		rb.size--
	}
	if rb.size < len(rb.buffer) {
		rb.size++
	} else {
		newCap := 2 * len(rb.buffer)
		if newCap == 0 {
			newCap = 1
		}
		newBuf := newBuffer(newCap)
		for i := 0; i < rb.size; i++ {
			newBuf[i] = rb.buffer[(rb.head+len(rb.buffer)-rb.size+i)%len(rb.buffer)]
		}
		rb.buffer = newBuf
		rb.head = rb.size
		rb.size++
	}
	head := rb.buffer[rb.head]
	head.Key = key
	head.Timestamp = timestamp
	head.Acked = false
	rb.head = (rb.head + 1) % len(rb.buffer)
	if timestamp > rb.maxTimestamp {
		rb.maxTimestamp = timestamp
	}
}

// AckTimestamp removes the message with the key and timestamp from the ring buffer.
func (rb *RingBuffer) AckTimestamp(key string, timestamp int64) {
	if rb.size == 0 {
		return
	}
	bufLen := len(rb.buffer)
	startPos := (rb.head + bufLen - rb.size) % bufLen

	slot := rb.findUnacked(startPos, key, timestamp)
	if slot == nil {
		return
	}
	slot.Acked = true

	// Remove all the continuously acknowledged timestamps from the buffer.
	for rb.size > 0 {
		t := rb.buffer[startPos]
		if !t.Acked {
			break
		}
		if t.Timestamp > rb.maxAllAckedTs {
			rb.maxAllAckedTs = t.Timestamp
		}
		t.Acked = false
		rb.size--
		startPos = (startPos + 1) % bufLen
	}
}

// findUnacked returns the first unacknowledged slot holding the message, or nil.
func (rb *RingBuffer) findUnacked(startPos int, key string, timestamp int64) *TimestampStatus {
	at := func(i int) *TimestampStatus {
		return rb.buffer[(startPos+i)%len(rb.buffer)]
	}
	index := sort.Search(rb.size, func(i int) bool {
		return at(i).Timestamp >= timestamp
	})
	for ; index < rb.size && at(index).Timestamp == timestamp; index++ {
		if slot := at(index); !slot.Acked && slot.Key == key {
			return slot
		}
	}
	return nil
}

// OldestAckedTimestamp returns the oldest that is already acked timestamp in the ring buffer.
func (rb *RingBuffer) OldestAckedTimestamp() int64 {
	return rb.maxAllAckedTs
}
