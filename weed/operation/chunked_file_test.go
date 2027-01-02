package operation

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fakeVolumeLocationServer struct {
	master_pb.UnimplementedSeaweedServer
	mu    sync.Mutex
	calls int
	urls  []string
}

func (s *fakeVolumeLocationServer) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	resp := &master_pb.LookupVolumeResponse{}
	for _, vid := range req.VolumeOrFileIds {
		var locs []*master_pb.Location
		for _, u := range s.urls {
			locs = append(locs, &master_pb.Location{Url: u})
		}
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: vid,
			Locations:      locs,
		})
	}
	return resp, nil
}

func (s *fakeVolumeLocationServer) lookups() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type chunkReplica struct {
	*httptest.Server
	mu     sync.Mutex
	ranges []string
}

func (c *chunkReplica) host() string {
	return strings.TrimPrefix(c.URL, "http://")
}

func (c *chunkReplica) requests() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.ranges...)
}

// newChunkReplica serves data; with cutAfter >= 0 it announces the full length
// but drops the connection after cutAfter bytes.
func newChunkReplica(t *testing.T, data []byte, cutAfter int) *chunkReplica {
	c := &chunkReplica{}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.ranges = append(c.ranges, r.Header.Get("Range"))
		c.mu.Unlock()
		if cutAfter < 0 {
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		w.Write(data[:cutAfter])
		w.(http.Flusher).Flush()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	t.Cleanup(c.Close)
	return c
}

func deadAddress(t *testing.T) string {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	lis.Close()
	return addr
}

func testChunkData(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 7)
	}
	return data
}

func TestChunkedFileReaderTriesTheNextReplica(t *testing.T) {
	const vid = "91201"
	data := testChunkData(4096)
	healthy := newChunkReplica(t, data, -1)
	fake := &fakeVolumeLocationServer{urls: []string{healthy.host()}}
	master := startFakeMasterServer(t, fake)
	dial := grpc.WithTransportCredentials(insecure.NewCredentials())

	vc.Set(vid, []Location{{Url: deadAddress(t)}, {Url: healthy.host(), DataInRemote: true}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Offset: 0, Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, master, dial)
	reader.Seek(1000, io.SeekStart)
	got, err := io.ReadAll(reader)
	reader.Close()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, data[1000:]) {
		t.Fatalf("read %d bytes, want the last %d bytes of the chunk", len(got), len(data)-1000)
	}
	if r := healthy.requests(); len(r) != 1 || r[0] != "bytes=1000-" {
		t.Fatalf("healthy replica requests = %q, want one from byte 1000", r)
	}
	if _, err := vc.Get(vid); err == nil {
		t.Fatalf("cached locations kept after a replica failed")
	}
	if fake.lookups() != 0 {
		t.Fatalf("master lookups = %d, want 0", fake.lookups())
	}
}

func TestChunkedFileReaderDoesNotContinueAPartlySentChunk(t *testing.T) {
	const vid = "91205"
	data := testChunkData(4096)
	broken := newChunkReplica(t, data, 1000)
	healthy := newChunkReplica(t, data, -1)
	fake := &fakeVolumeLocationServer{urls: []string{healthy.host()}}
	master := startFakeMasterServer(t, fake)
	dial := grpc.WithTransportCredentials(insecure.NewCredentials())

	vc.Set(vid, []Location{{Url: broken.host()}, {Url: healthy.host(), DataInRemote: true}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Offset: 0, Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, master, dial)
	_, err := io.ReadAll(reader)
	reader.Close()
	if err == nil {
		t.Fatalf("read of a chunk cut off mid-body succeeded")
	}
	if r := healthy.requests(); len(r) != 0 {
		t.Fatalf("healthy replica requests = %q, want none", r)
	}

	reader = NewChunkedFileReader(chunks, master, dial)
	got, err := io.ReadAll(reader)
	reader.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("second read: %d bytes, err %v", len(got), err)
	}
	if fake.lookups() != 1 || len(broken.requests()) != 1 {
		t.Fatalf("second read: %d master lookups, %d requests to the broken replica; want 1 and 1", fake.lookups(), len(broken.requests()))
	}
}

func TestChunkedFileReaderAsksMasterWhenCachedReplicasFail(t *testing.T) {
	const vid = "91202"
	first, second := testChunkData(3000), testChunkData(2000)
	healthy := newChunkReplica(t, second, -1)
	fake := &fakeVolumeLocationServer{urls: []string{healthy.host()}}
	master := startFakeMasterServer(t, fake)
	dial := grpc.WithTransportCredentials(insecure.NewCredentials())

	firstReplica := newChunkReplica(t, first, -1)
	const otherVid = "91203"
	vc.Set(otherVid, []Location{{Url: firstReplica.host()}}, time.Minute)
	vc.Set(vid, []Location{{Url: deadAddress(t)}}, time.Minute)
	t.Cleanup(func() {
		InvalidateVolumeIdLocationCache(vid)
		InvalidateVolumeIdLocationCache(otherVid)
	})

	chunks := []*ChunkInfo{
		{Fid: otherVid + ",01637037d6", Offset: 0, Size: int64(len(first))},
		{Fid: vid + ",02637037d6", Offset: int64(len(first)), Size: int64(len(second))},
	}
	reader := NewChunkedFileReader(chunks, master, dial)
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if want := append(append([]byte(nil), first...), second...); !bytes.Equal(got, want) {
		t.Fatalf("read %d bytes, want %d", len(got), len(want))
	}
	if fake.lookups() != 1 {
		t.Fatalf("master lookups = %d, want 1", fake.lookups())
	}
}

func TestChunkedFileReaderTreatsAShortBodyAsFailed(t *testing.T) {
	const vid = "91206"
	data := testChunkData(2048)
	empty := newChunkReplica(t, nil, -1)
	healthy := newChunkReplica(t, data, -1)
	vc.Set(vid, []Location{{Url: empty.host()}, {Url: healthy.host(), DataInRemote: true}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Offset: 0, Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read: %d bytes, err %v; want %d bytes", len(got), err, len(data))
	}
	if len(empty.requests()) != 1 || len(healthy.requests()) != 1 {
		t.Fatalf("requests: empty %d, healthy %d; want 1 and 1", len(empty.requests()), len(healthy.requests()))
	}
}

func TestChunkedFileReaderRequestsTheParsedFid(t *testing.T) {
	const vid = "91207"
	var uris []string
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uris = append(uris, r.RequestURI)
		w.Write([]byte("x"))
	}))
	t.Cleanup(replica.Close)
	vc.Set(vid, []Location{{Url: strings.TrimPrefix(replica.URL, "http://")}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	for _, tc := range []struct{ suffix, uri string }{
		{",01637037d6", ",01637037d6?cm=false"},
		{",00637037d6", ",00637037d6?cm=false"},
		{",01637037d6_1", ",02637037d6?cm=false"},
		{",01637037d6.jpg", ",01637037d6?cm=false"},
		{",01637037d6.?jwt=x#", ",01637037d6?cm=false"},
		{",01637037d6?jwt=x", ""},
		{",01637037d6#", ""},
		{",01637037d6_1?jwt=x", ""},
		{",01637037d6/../../status", ""},
		{"?x=,01637037d6", ""},
	} {
		uris = nil
		reader := NewChunkedFileReader([]*ChunkInfo{{Fid: vid + tc.suffix, Size: 1}}, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		_, err := reader.WriteTo(io.Discard)
		if tc.uri == "" {
			if err == nil || len(uris) != 0 {
				t.Errorf("chunk fid %q: err %v, requests %q, want it refused", vid+tc.suffix, err, uris)
			}
			continue
		}
		if want := "/" + vid + tc.uri; err != nil || len(uris) != 1 || uris[0] != want {
			t.Errorf("chunk fid %q: err %v, requests %q, want %q", vid+tc.suffix, err, uris, want)
		}
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("client gone") }

func TestChunkedFileReaderStopsWhenTheClientGoesAway(t *testing.T) {
	const vid = "91204"
	data := testChunkData(1024)
	a, b := newChunkReplica(t, data, -1), newChunkReplica(t, data, -1)
	vc.Set(vid, []Location{{Url: a.host()}, {Url: b.host()}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Offset: 0, Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if _, err := reader.WriteTo(failingWriter{}); err == nil || err.Error() != "client gone" {
		t.Fatalf("WriteTo error = %v, want the writer's error", err)
	}
	if n := len(a.requests()) + len(b.requests()); n != 1 {
		t.Fatalf("replica requests = %d, want 1", n)
	}
	if _, err := vc.Get(vid); err != nil {
		t.Fatalf("a client write error dropped the cached locations: %v", err)
	}
}

// A reader that has started on a chunk goes back to the exact byte it is asked for.
func TestChunkedFileReaderSeeksWithinAChunk(t *testing.T) {
	const vid = "91211"
	data := testChunkData(200 * 1024)
	replica := newChunkReplica(t, data, -1)
	vc.Set(vid, []Location{{Url: replica.host()}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer reader.Close()
	head := make([]byte, 100)
	if _, err := io.ReadFull(reader, head); err != nil || !bytes.Equal(head, data[:100]) {
		t.Fatalf("first read: %v", err)
	}
	if pos, err := reader.Seek(0, io.SeekCurrent); err != nil || pos != 100 {
		t.Fatalf("position %d, %v; want 100", pos, err)
	}
	for _, start := range []int64{0, 50} {
		if _, err := reader.Seek(start, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(reader); err != nil || !bytes.Equal(got, data[start:]) {
			t.Fatalf("read %d bytes from %d, %v; want %d", len(got), start, err, int64(len(data))-start)
		}
	}
	reader.Seek(0, io.SeekStart)
	io.ReadFull(reader, head)
	var rest bytes.Buffer
	if _, err := reader.WriteTo(&rest); err != nil || !bytes.Equal(rest.Bytes(), data[100:]) {
		t.Fatalf("copied %d bytes, %v; want the %d after the first 100", rest.Len(), err, len(data)-100)
	}
}

func TestChunkedFileReaderReadsEachRangeFromItsStart(t *testing.T) {
	const vid = "91212"
	data := testChunkData(200)
	replica := newChunkReplica(t, data, -1)
	vc.Set(vid, []Location{{Url: replica.host()}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Offset: 0, Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer reader.Close()
	for _, start := range []int64{100, 100, 50} {
		got := make([]byte, 20)
		reader.Seek(start, io.SeekStart)
		if _, err := io.ReadFull(reader, got); err != nil {
			t.Fatalf("read at %d: %v", start, err)
		}
		if want := data[start : start+20]; !bytes.Equal(got, want) {
			t.Fatalf("read at %d = %v, want %v", start, got, want)
		}
	}
}

func TestChunkedFileReaderSeekRejectsInvalidRequests(t *testing.T) {
	chunks := []*ChunkInfo{{Fid: "91213,01637037d6", Offset: 0, Size: 100}}
	reader := NewChunkedFileReader(chunks, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer reader.Close()

	if pos, err := reader.Seek(25, io.SeekStart); err != nil || pos != 25 {
		t.Fatalf("Seek(25, SeekStart) = (%d, %v), want (25, nil)", pos, err)
	}

	for _, tc := range []struct {
		name   string
		offset int64
		whence int
	}{
		{"negative start", -1, io.SeekStart},
		{"negative relative", -26, io.SeekCurrent},
		{"negative from end", -101, io.SeekEnd},
		{"past end", 101, io.SeekStart},
		{"invalid whence", 10, 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pos, err := reader.Seek(tc.offset, tc.whence)
			if err == nil {
				t.Fatalf("Seek(%d, %d) = (%d, nil), want error", tc.offset, tc.whence, pos)
			}
			if pos != 25 {
				t.Fatalf("Seek(%d, %d) changed pos to %d, want 25", tc.offset, tc.whence, pos)
			}
		})
	}
}

func TestChunkedFileReaderReadAtRejectsAnInvalidOffset(t *testing.T) {
	const vid = "91214"
	data := testChunkData(100)
	replica := newChunkReplica(t, data, -1)
	vc.Set(vid, []Location{{Url: replica.host()}}, time.Minute)
	t.Cleanup(func() { InvalidateVolumeIdLocationCache(vid) })

	chunks := []*ChunkInfo{{Fid: vid + ",01637037d6", Size: int64(len(data))}}
	reader := NewChunkedFileReader(chunks, pb.ServerAddress("127.0.0.1:1"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer reader.Close()
	got := make([]byte, 20)
	if n, err := reader.ReadAt(got, 25); err != nil || n != len(got) || !bytes.Equal(got, data[25:45]) {
		t.Fatalf("ReadAt(25) = (%d, %v), got %v, want %v", n, err, got, data[25:45])
	}
	for _, off := range []int64{-1, 101} {
		if n, err := reader.ReadAt(got, off); n != 0 || !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("ReadAt(%d) = (%d, %v), want (0, %v)", off, n, err, ErrInvalidRange)
		}
	}
}
