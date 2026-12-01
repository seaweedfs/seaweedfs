package logstore

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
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

type chunkServer struct {
	*httptest.Server
	sync.Mutex
	chunks  map[string][]byte
	fetched map[string]int
}

func serveChunks(t *testing.T, chunks map[string][]byte) *chunkServer {
	c := &chunkServer{chunks: chunks, fetched: map[string]int{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.Lock()
		c.fetched[r.URL.Path]++
		c.Unlock()
		w.Write(c.chunks[r.URL.Path])
	}))
	t.Cleanup(c.Close)
	return c
}

func (c *chunkServer) fetchCount(fileId string) int {
	c.Lock()
	defer c.Unlock()
	return c.fetched["/"+fileId]
}

func (c *chunkServer) file(name, fileId string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{},
		Chunks: []*filer_pb.FileChunk{{FileId: fileId, Size: uint64(len(c.chunks["/"+fileId]))}}}
}

func serveFiler(t *testing.T, volume *chunkServer, entries ...*filer_pb.Entry) (*listingFiler, listingFilerClient) {
	filer := &listingFiler{volumeUrl: strings.TrimPrefix(volume.URL, "http://"), entries: entries}
	sort.Slice(filer.entries, func(i, j int) bool { return filer.entries[i].Name < filer.entries[j].Name })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return filer, listingFilerClient{address: pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)}
}

func testPartitionReader(client listingFilerClient) log_buffer.LogReadFromDiskFuncType {
	return GenLogOnDiskReadFunc(client, topic.NewTopic("test", "t"), topic.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1})
}

func readTimestamps(t *testing.T, read log_buffer.LogReadFromDiskFuncType, start log_buffer.MessagePosition, stopTsNs int64) (got []int64) {
	t.Helper()
	if _, _, err := read(start, stopTsNs, func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.TsNs)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

// A window flushed in the stop second is named after that second plus its offset,
// and must not be dropped as if it started later; the fence is never read.
func TestReadFromDiskKeepsAFileStartingInTheStopSecond(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	volume := serveChunks(t, map[string][]byte{
		"/3,01": logChunk(t, second.Add(-500*time.Millisecond).UnixNano()),
		"/3,02": logChunk(t, second.Add(100*time.Millisecond).UnixNano()),
		"/3,03": logChunk(t, second.Add(1100*time.Millisecond).UnixNano()),
	})
	_, client := serveFiler(t, volume,
		&filer_pb.Entry{Name: topic.PartitionFenceName, Attributes: &filer_pb.FuseAttributes{}},
		volume.file("2026-11-30-10-00-04", "3,01"),
		volume.file(topic.LogFileName(second, 5), "3,02"),
		volume.file(topic.LogFileName(second.Add(time.Second), 9), "3,03"),
	)

	got := readTimestamps(t, testPartitionReader(client), log_buffer.NewMessagePosition(second.Add(-10*time.Second).UnixNano(), -2), second.Add(500*time.Millisecond).UnixNano())
	want := []int64{second.Add(-500 * time.Millisecond).UnixNano(), second.Add(100 * time.Millisecond).UnixNano()}
	if !slices.Equal(got, want) {
		t.Errorf("read %v, want %v", got, want)
	}
	if volume.fetchCount("3,03") != 0 {
		t.Error("read a file starting after the stop second")
	}
}

// Resuming inside a window must read the rest of the file that started before the
// resume second, and nothing from files that ended before it.
func TestReadFromDiskResumesInsideAnEarlierFile(t *testing.T) {
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(ms int) int64 { return base.Add(time.Duration(ms) * time.Millisecond).UnixNano() }
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "offset names", true: "legacy names"}[legacy], func(t *testing.T) {
			name := func(sec int, minOffset int64) string {
				if legacy {
					return base.Add(time.Duration(sec) * time.Second).Format(topic.TIME_FORMAT)
				}
				return topic.LogFileName(base.Add(time.Duration(sec)*time.Second), minOffset)
			}
			volume := serveChunks(t, map[string][]byte{
				"/3,01": logChunk(t, at(2100), at(2900)),
				"/3,02": logChunk(t, at(4200), at(4800), at(5300), at(5600), at(6400)),
				"/3,03": logChunk(t, at(7100)),
			})
			_, client := serveFiler(t, volume,
				&filer_pb.Entry{Name: topic.PartitionFenceName, Attributes: &filer_pb.FuseAttributes{}},
				volume.file(name(2, 0), "3,01"),
				volume.file(name(4, 2), "3,02"),
				volume.file(name(7, 7), "3,03"),
			)
			read := testPartitionReader(client)

			// once from cold and once with the reader having listed the partition before
			for range 2 {
				got := readTimestamps(t, read, log_buffer.NewMessagePosition(at(5000), -2), 0)
				if want := []int64{at(5300), at(5600), at(6400), at(7100)}; !slices.Equal(got, want) {
					t.Errorf("resumed at 5.0s, read %v, want %v", got, want)
				}
			}
			if volume.fetchCount("3,01") != 0 {
				t.Error("read a file that ended before the resume point")
			}
		})
	}
}
