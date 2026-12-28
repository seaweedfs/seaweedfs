package protocol

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
)

type loggedRecord struct{ offset, ms int64 }

func (r loggedRecord) GetKey() []byte      { return nil }
func (r loggedRecord) GetValue() []byte    { return []byte("v") }
func (r loggedRecord) GetTimestamp() int64 { return r.ms * 1000000 }
func (r loggedRecord) GetOffset() int64    { return r.offset }

// loggedPartition is one partition's log as the brokers serve it.
type loggedPartition struct {
	FastMockHandler
	records []loggedRecord
}

func (p *loggedPartition) GetEarliestOffset(string, int32) (int64, error) {
	if len(p.records) == 0 {
		return 0, nil
	}
	return p.records[0].offset, nil
}

func (p *loggedPartition) GetLatestOffset(string, int32) (int64, error) {
	if len(p.records) == 0 {
		return 0, nil
	}
	return p.records[len(p.records)-1].offset + 1, nil
}

func (p *loggedPartition) GetStoredRecords(_ context.Context, _ string, _ int32, from int64, max int) (records []integration.SMQRecord, err error) {
	for _, record := range p.records {
		if record.offset >= from && len(records) < max {
			records = append(records, record)
		}
	}
	return records, nil
}

func TestListOffsetsByTimestamp(t *testing.T) {
	// a gap in the offsets, as retention or compaction leaves, and two records of the same time,
	// once from offset 0 and once past 2^32
	for _, base := range []int64{0, 1 << 32} {
		log := &loggedPartition{records: []loggedRecord{{base + 5, 1000}, {base + 6, 2000}, {base + 8, 2000}, {base + 9, 4000}}}
		for _, tc := range []struct{ timestamp, offset, ms int64 }{
			{0, base + 5, 1000},
			{1000, base + 5, 1000},
			{1001, base + 6, 2000},
			{2000, base + 6, 2000},
			{2001, base + 9, 4000},
			{4000, base + 9, 4000},
			{4001, -1, -1},
		} {
			testListOffsetsByTimestamp(t, log, tc.timestamp, tc.offset, tc.ms)
		}
	}
	testListOffsetsByTimestamp(t, &loggedPartition{}, 1000, -1, -1)
}

func testListOffsetsByTimestamp(t *testing.T, log *loggedPartition, timestamp, wantOffset, wantMs int64) {
	t.Helper()
	h := &Handler{seaweedMQHandler: log}
	// ListOffsets v1: replica_id, topics[name, partitions[index, timestamp]]
	request := binary.BigEndian.AppendUint32(nil, 0xffffffff)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(len("events")))
	request = append(request, "events"...)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint32(request, 0)
	request = binary.BigEndian.AppendUint64(request, uint64(timestamp))

	response, err := h.handleListOffsets(context.Background(), 1, 1, request)
	if err != nil {
		t.Fatal(err)
	}
	// the partition is last: error(2) timestamp(8) offset(8)
	partition := response[len(response)-18:]
	code := int16(binary.BigEndian.Uint16(partition))
	ms := int64(binary.BigEndian.Uint64(partition[2:]))
	offset := int64(binary.BigEndian.Uint64(partition[10:]))
	if code != ErrorCodeNone || offset != wantOffset || ms != wantMs {
		t.Errorf("timestamp %d: got error %d offset %d time %d, want offset %d time %d", timestamp, code, offset, ms, wantOffset, wantMs)
	}
}

// growingPartition gets a record after each time its end was asked for.
type growingPartition struct{ loggedPartition }

func (p *growingPartition) GetLatestOffset(topic string, partition int32) (int64, error) {
	end, err := p.loggedPartition.GetLatestOffset(topic, partition)
	p.records = append(p.records, loggedRecord{end, 5000})
	return end, err
}

// v0 answers a time no record has reached with the end of the log it searched: a record that
// arrives meanwhile is not skipped.
func TestListOffsetsV0AfterTheLastRecord(t *testing.T) {
	h := &Handler{seaweedMQHandler: &growingPartition{loggedPartition{records: []loggedRecord{{0, 1000}}}}}
	request := binary.BigEndian.AppendUint32(nil, 0xffffffff)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(len("events")))
	request = append(request, "events"...)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint32(request, 0)
	request = binary.BigEndian.AppendUint64(request, 4500)
	request = binary.BigEndian.AppendUint32(request, 1) // max_num_offsets
	response, err := h.handleListOffsets(context.Background(), 1, 0, request)
	if err != nil {
		t.Fatal(err)
	}
	// the partition is last: error(2) offsets count(4) offset(8)
	partition := response[len(response)-14:]
	if code, offset := int16(binary.BigEndian.Uint16(partition)), binary.BigEndian.Uint64(partition[6:]); code != ErrorCodeNone || offset != 1 {
		t.Fatalf("got error %d offset %d, want offset 1", code, offset)
	}
}

// boundedReads is a log that checks every read is bounded, as a broker can stall while still connected.
type boundedReads struct {
	loggedPartition
	t         *testing.T
	deadlines []time.Time
}

func (p *boundedReads) GetStoredRecords(ctx context.Context, topic string, partition int32, from int64, max int) ([]integration.SMQRecord, error) {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > listOffsetsLookupTimeout {
		p.t.Errorf("read at offset %d is not bounded by %v", from, listOffsetsLookupTimeout)
	}
	p.deadlines = append(p.deadlines, deadline)
	return p.loggedPartition.GetStoredRecords(ctx, topic, partition, from, max)
}

func TestListOffsetsByTimestampBoundsTheLookup(t *testing.T) {
	log := &boundedReads{loggedPartition: loggedPartition{records: []loggedRecord{{0, 1000}, {1, 2000}, {2, 3000}, {3, 4000}}}, t: t}
	h := &Handler{seaweedMQHandler: log}
	// one request asking two partitions by time
	request := binary.BigEndian.AppendUint32(nil, 0xffffffff)
	request = binary.BigEndian.AppendUint32(request, 1)
	request = binary.BigEndian.AppendUint16(request, uint16(len("events")))
	request = append(request, "events"...)
	request = binary.BigEndian.AppendUint32(request, 2)
	for partition := uint32(0); partition < 2; partition++ {
		request = binary.BigEndian.AppendUint32(request, partition)
		request = binary.BigEndian.AppendUint64(request, 3500)
	}
	response, err := h.handleListOffsets(context.Background(), 1, 1, request)
	if err != nil {
		t.Fatal(err)
	}
	partition := response[len(response)-18:]
	if code, offset := int16(binary.BigEndian.Uint16(partition)), int64(binary.BigEndian.Uint64(partition[10:])); code != ErrorCodeNone || offset != 3 {
		t.Fatalf("got error %d offset %d, want offset 3", code, offset)
	}
	if len(log.deadlines) < 4 {
		t.Fatalf("the lookups read %d records, want several per partition", len(log.deadlines))
	}
	for _, deadline := range log.deadlines[1:] {
		if !deadline.Equal(log.deadlines[0]) {
			t.Fatalf("reads have deadlines %v, want one for the whole request", log.deadlines)
		}
	}
}

func TestListOffsetsByTimestampStopsAtTheDeadline(t *testing.T) {
	log := &boundedReads{loggedPartition: loggedPartition{records: []loggedRecord{{0, 1000}}}, t: t}
	h := &Handler{seaweedMQHandler: log}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if offset, ms, _, err := h.offsetForTimestamp(ctx, "events", 0, 500); err == nil || offset != -1 || ms != -1 {
		t.Fatalf("got offset %d time %d err %v, want a failed lookup", offset, ms, err)
	}
	if len(log.deadlines) != 0 {
		t.Fatalf("an expired lookup read %d records", len(log.deadlines))
	}
}
