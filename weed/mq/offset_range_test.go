package mq

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func rangeAttrs(min, max int64) map[string][]byte {
	attrs := map[string][]byte{ExtendedAttrOffsetMin: make([]byte, 8), ExtendedAttrOffsetMax: make([]byte, 8)}
	binary.BigEndian.PutUint64(attrs[ExtendedAttrOffsetMin], uint64(min))
	binary.BigEndian.PutUint64(attrs[ExtendedAttrOffsetMax], uint64(max))
	return attrs
}

func TestOffsetRangeBounds(t *testing.T) {
	for _, tc := range []struct {
		name          string
		files         []map[string][]byte
		earliest, hwm int64
	}{
		{"no files", nil, 0, 0},
		{"no ranges", []map[string][]byte{{}}, 0, 0},
		{"one message", []map[string][]byte{rangeAttrs(0, 0)}, 0, 1},
		{"first window", []map[string][]byte{rangeAttrs(0, 199)}, 0, 200},
		{"two windows", []map[string][]byte{rangeAttrs(200, 399), rangeAttrs(0, 199)}, 0, 400},
		{"trimmed head", []map[string][]byte{rangeAttrs(500, 599)}, 500, 600},
	} {
		var r OffsetRange
		for _, f := range tc.files {
			r.Add(&filer_pb.Entry{Extended: f})
		}
		if earliest, hwm := r.Bounds(); earliest != tc.earliest || hwm != tc.hwm {
			t.Errorf("%s: Bounds() = %d, %d; want %d, %d", tc.name, earliest, hwm, tc.earliest, tc.hwm)
		}
	}
}

// A data file that records no range may hold offsets below every recorded one,
// so the earliest offset is not raised past it; a parquet file is covered by its
// sources while they are all present.
func TestOffsetRangeWithUnrangedFiles(t *testing.T) {
	logFile := func(name string, min, max int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Extended: rangeAttrs(min, max)}
	}
	parquet := func(name string, sources ...string) *filer_pb.Entry {
		listed, _ := json.Marshal(sources)
		return &filer_pb.Entry{Name: name + ".parquet", Extended: map[string][]byte{ExtendedAttrSources: listed}}
	}
	first, second, third := "2026-11-30-10-00-00.00000000000000000000", "2026-11-30-10-01-00.00000000000000000100", "2026-11-30-10-02-00.00000000000000000200"
	for _, tc := range []struct {
		name          string
		files         []*filer_pb.Entry
		earliest, hwm int64
	}{
		{"parquet with its sources", []*filer_pb.Entry{logFile(second, 100, 199), logFile(third, 200, 299), parquet(second, second, third)}, 100, 300},
		{"parquet past its purged source", []*filer_pb.Entry{logFile(second, 100, 199), parquet(first, first, second)}, 0, 200},
		{"parquet listing no sources", []*filer_pb.Entry{logFile(second, 100, 199), parquet(first)}, 0, 200},
		{"legacy log file", []*filer_pb.Entry{{Name: "2026-11-30-09-59-00"}, logFile(second, 100, 199)}, 0, 200},
		{"other entries", []*filer_pb.Entry{{Name: ".fence"}, {Name: "group.offset"}, logFile(second, 100, 199)}, 100, 200},
	} {
		var r OffsetRange
		for _, f := range tc.files {
			r.Add(f)
		}
		if earliest, hwm := r.Bounds(); earliest != tc.earliest || hwm != tc.hwm {
			t.Errorf("%s: Bounds() = %d, %d; want %d, %d", tc.name, earliest, hwm, tc.earliest, tc.hwm)
		}
	}
}

// Log files count by their start second under either naming; compacted files,
// the fence and directories do not count.
func TestOffsetRangeNewestLogFileTime(t *testing.T) {
	newest := time.Date(2026, 11, 30, 10, 0, 7, 0, time.UTC)
	var r OffsetRange
	for _, entry := range []*filer_pb.Entry{
		{Name: topic.PartitionFenceName},
		{Name: topic.LogFileName(newest.Add(-2*time.Second), 0)},
		{Name: newest.Format(topic.TIME_FORMAT)},
		{Name: topic.LogFileName(newest.Add(-time.Second), 9)},
		{Name: topic.LogFileName(newest.Add(time.Hour), 20) + ".parquet"},
		{Name: newest.Add(time.Hour).Format(topic.TIME_FORMAT), IsDirectory: true},
	} {
		r.Add(entry)
	}
	if got := r.NewestLogFileTime(); !got.Equal(newest) {
		t.Errorf("NewestLogFileTime() = %v, want %v", got, newest)
	}
}

// A log file written before files recorded message times still bounds the newest
// message by the second it is named by.
func TestOffsetRangeNewestTsNs(t *testing.T) {
	named := time.Date(2026, 11, 30, 10, 0, 7, 0, time.UTC)
	tsMax := func(tsNs int64) map[string][]byte {
		return map[string][]byte{ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(tsNs))}
	}
	var r OffsetRange
	for _, entry := range []*filer_pb.Entry{
		{Name: topic.LogFileName(named.Add(-time.Minute), 0), Extended: tsMax(named.Add(-time.Second).UnixNano())},
		{Name: named.Format(topic.TIME_FORMAT)},
		{Name: topic.LogFileName(named.Add(-time.Hour), 0) + ".parquet"},
	} {
		r.Add(entry)
	}
	if got := r.NewestTsNs(); got != named.UnixNano() {
		t.Errorf("NewestTsNs() = %v, want the legacy file's name %v", time.Unix(0, got).UTC(), named)
	}

	r.Add(&filer_pb.Entry{Name: topic.LogFileName(named, 5), Extended: tsMax(named.Add(time.Hour).UnixNano())})
	if got := r.NewestTsNs(); got != named.Add(time.Hour).UnixNano() {
		t.Errorf("NewestTsNs() = %v, want the recorded %v", time.Unix(0, got).UTC(), named.Add(time.Hour))
	}
}

// listingFiler lists a directory the way the filer does: an unset limit means its
// default page of 1000.
type listingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries []*filer_pb.Entry
}

func (f *listingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	limit := int(req.Limit)
	if limit == 0 {
		limit = 1000
	}
	sent := 0
	for _, e := range f.entries {
		if e.Name < req.StartFromFileName || (e.Name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		if sent == limit {
			break
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: e}); err != nil {
			return err
		}
		sent++
	}
	return nil
}

func TestReadOffsetRangeScansPastTheDefaultPage(t *testing.T) {
	filer := &listingFiler{}
	for i := int64(0); i < 2500; i++ {
		filer.entries = append(filer.entries, &filer_pb.Entry{Name: fmt.Sprintf("2026-11-30-00-00-%06d", i), Extended: rangeAttrs(i*10, i*10+9)})
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	r, err := ReadOffsetRange(context.Background(), filer_pb.NewSeaweedFilerClient(conn), "/topics/test/t/v1/0000-2520")
	if err != nil {
		t.Fatal(err)
	}
	if earliest, hwm := r.Bounds(); earliest != 0 || hwm != 25000 {
		t.Fatalf("ReadOffsetRange = %d, %d; want 0, 25000", earliest, hwm)
	}
}
