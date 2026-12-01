package logstore

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type listingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries   []*filer_pb.Entry
	volumeUrl string
}

func (f *listingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	for _, entry := range f.entries {
		if entry.Name < req.StartFromFileName || (!req.InclusiveStartFrom && entry.Name == req.StartFromFileName) {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *listingFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volumeUrl}}}
	}
	return resp, nil
}

type listingFilerClient struct {
	address pb.ServerAddress
}

func (c listingFilerClient) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcFilerClient(streamingMode, 0, c.address, grpc.WithTransportCredentials(insecure.NewCredentials()), security.FilerAdminToken, fn)
}
func (c listingFilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (c listingFilerClient) GetDataCenter() string                          { return "" }

func logChunk(t *testing.T, tsNs ...int64) []byte {
	var buf []byte
	for _, ts := range tsNs {
		data, err := proto.Marshal(&filer_pb.LogEntry{TsNs: ts, Key: []byte("k")})
		if err != nil {
			t.Fatal(err)
		}
		size := make([]byte, 4)
		util.Uint32toBytes(size, uint32(len(data)))
		buf = append(append(buf, size...), data...)
	}
	return buf
}

// A window flushed in the stop second is named after that second plus its offset,
// and must not be dropped as if it started later; the fence is never read.
func TestReadFromDiskKeepsAFileStartingInTheStopSecond(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	chunks := map[string][]byte{
		"/3,01": logChunk(t, second.Add(-500*time.Millisecond).UnixNano()),
		"/3,02": logChunk(t, second.Add(100*time.Millisecond).UnixNano()),
		"/3,03": logChunk(t, second.Add(1100*time.Millisecond).UnixNano()),
	}
	var fetchedLock sync.Mutex
	fetched := map[string]int{}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetchedLock.Lock()
		fetched[r.URL.Path]++
		fetchedLock.Unlock()
		w.Write(chunks[r.URL.Path])
	}))
	defer volume.Close()

	file := func(name, fileId string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{},
			Chunks: []*filer_pb.FileChunk{{FileId: fileId, Size: uint64(len(chunks["/"+fileId]))}}}
	}
	filer := &listingFiler{volumeUrl: strings.TrimPrefix(volume.URL, "http://"), entries: []*filer_pb.Entry{
		{Name: topic.PartitionFenceName, Attributes: &filer_pb.FuseAttributes{}},
		file("2026-11-30-10-00-04", "3,01"),
		file(topic.LogFileName(second, 5), "3,02"),
		file(topic.LogFileName(second.Add(time.Second), 9), "3,03"),
	}}
	sort.Slice(filer.entries, func(i, j int) bool { return filer.entries[i].Name < filer.entries[j].Name })

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	defer server.Stop()
	client := listingFilerClient{address: pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)}

	read := GenLogOnDiskReadFunc(client, topic.NewTopic("test", "t"), topic.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1})
	var got []int64
	_, _, err = read(log_buffer.NewMessagePosition(second.Add(-10*time.Second).UnixNano(), -2), second.Add(500*time.Millisecond).UnixNano(), func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.TsNs)
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []int64{second.Add(-500 * time.Millisecond).UnixNano(), second.Add(100 * time.Millisecond).UnixNano()}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("read %v, want %v", got, want)
	}
	fetchedLock.Lock()
	defer fetchedLock.Unlock()
	if fetched["/3,03"] != 0 {
		t.Error("read a file starting after the stop second")
	}
}
