package topictable

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

func putFile(t *testing.T, fs *s3tablestest.MemFiler, dir, name string, minOffset, maxOffset int64, size uint64, crtime time.Time, extended map[string][]byte) {
	t.Helper()
	if extended == nil {
		extended = map[string][]byte{}
	}
	if minOffset >= 0 {
		extended[mq.ExtendedAttrOffsetMin] = binary.BigEndian.AppendUint64(nil, uint64(minOffset))
		extended[mq.ExtendedAttrOffsetMax] = binary.BigEndian.AppendUint64(nil, uint64(maxOffset))
	}
	_, err := fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileSize: size, Crtime: crtime.Unix(), Mtime: crtime.Unix()},
		Extended:   extended,
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func sealedNames(s *Sealed) []string {
	var names []string
	for _, f := range s.Files {
		names = append(names, f.Name)
	}
	return names
}

func TestReadSealedLeavesTheNewestLogFileToTheLeader(t *testing.T) {
	fs := s3tablestest.Start(t)
	tp := topic.NewTopic("ns", "events")
	p := topic.Partition{RangeStart: 0, RangeStop: 4096, RingSize: topic.PartitionCount, UnixTimeNs: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixNano()}
	dir := topic.PartitionDir(tp, p)
	now := time.Now()
	// names out of offset order, as a leader change under clock skew leaves them
	putFile(t, fs, dir, topic.LogFileName(now.Add(-3*time.Minute), 0), 0, 99, 1000, now.Add(-3*time.Minute), nil)
	putFile(t, fs, dir, topic.LogFileName(now.Add(-4*time.Minute), 100), 100, 149, 500, now.Add(-2*time.Minute), nil)
	putFile(t, fs, dir, topic.LogFileName(now.Add(-time.Minute), 150), 150, 199, 500, now.Add(-time.Minute), nil)
	putFile(t, fs, dir, "legacy", -1, -1, 10, now, nil)
	putFile(t, fs, dir, topic.PartitionFenceName, -1, -1, 0, now, map[string][]byte{mq.ExtendedAttrFenceEpoch: []byte("1")})

	sealed, err := ReadSealed(context.Background(), fs.Client, tp, p)
	if err != nil {
		t.Fatal(err)
	}
	if got := sealedNames(sealed); len(got) != 2 || got[0] != topic.LogFileName(now.Add(-3*time.Minute), 0) || got[1] != topic.LogFileName(now.Add(-4*time.Minute), 100) {
		t.Fatalf("sealed files %v, want the two below offset 150", got)
	}
	if sealed.End != 150 {
		t.Fatalf("end %d, want 150", sealed.End)
	}
	if sealed.Name != "v2026-12-01-10-00-00/0000-4096" {
		t.Fatalf("partition name %q", sealed.Name)
	}
	if bytes, oldest := sealed.Pending(100); bytes != 500 || oldest.Unix() != now.Add(-2*time.Minute).Unix() {
		t.Fatalf("pending from 100: %d bytes oldest %v", bytes, oldest)
	}
	if bytes, _ := sealed.Pending(150); bytes != 0 {
		t.Fatalf("pending from 150: %d bytes, want none", bytes)
	}

	// a sealed fence takes no more windows, so its newest file is sealed too
	putFile(t, fs, dir, topic.PartitionFenceName, -1, -1, 0, now, map[string][]byte{mq.ExtendedAttrFenceEpoch: []byte("1"), mq.ExtendedAttrFenceSealed: []byte("true")})
	if sealed, err = ReadSealed(context.Background(), fs.Client, tp, p); err != nil {
		t.Fatal(err)
	}
	if len(sealed.Files) != 3 || sealed.End != 200 {
		t.Fatalf("sealed fence: files %v end %d, want all three and 200", sealedNames(sealed), sealed.End)
	}
}

func TestReadSealedTakesCompactedParquet(t *testing.T) {
	fs := s3tablestest.Start(t)
	tp := topic.NewTopic("ns", "events")
	p := topic.Partition{RangeStart: 0, RangeStop: 4096, RingSize: topic.PartitionCount, UnixTimeNs: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixNano()}
	dir := topic.PartitionDir(tp, p)
	now := time.Now()
	putFile(t, fs, dir, "2026-12-01-10-00-00.parquet", 0, 99, 1000, now, nil)
	putFile(t, fs, dir, topic.LogFileName(now, 100), 100, 149, 500, now, nil)

	sealed, err := ReadSealed(context.Background(), fs.Client, tp, p)
	if err != nil {
		t.Fatal(err)
	}
	if got := sealedNames(sealed); len(got) != 1 || got[0] != "2026-12-01-10-00-00.parquet" || sealed.End != 100 {
		t.Fatalf("sealed %v end %d, want the parquet file to offset 100", got, sealed.End)
	}

	// a partition never written seals nothing
	empty := p
	empty.RangeStart, empty.RangeStop = 4096, 8192
	if sealed, err = ReadSealed(context.Background(), fs.Client, tp, empty); err != nil || sealed.End != 0 || len(sealed.Files) != 0 {
		t.Fatalf("empty partition: %+v %v", sealed, err)
	}
}
