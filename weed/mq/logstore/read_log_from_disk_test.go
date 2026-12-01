package logstore

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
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
	sync.Mutex
	entries   []*filer_pb.Entry
	volumeUrl string
	listed    int
}

func (f *listingFiler) add(entries ...*filer_pb.Entry) {
	f.Lock()
	defer f.Unlock()
	f.entries = append(f.entries, entries...)
	sort.Slice(f.entries, func(i, j int) bool { return f.entries[i].Name < f.entries[j].Name })
}

func (f *listingFiler) takeListed() int {
	f.Lock()
	defer f.Unlock()
	listed := f.listed
	f.listed = 0
	return listed
}

func (f *listingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.Lock()
	entries := slices.Clone(f.entries)
	f.Unlock()
	for _, entry := range entries {
		if entry.Name < req.StartFromFileName || (!req.InclusiveStartFrom && entry.Name == req.StartFromFileName) {
			continue
		}
		f.Lock()
		f.listed++
		f.Unlock()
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
	var entries []*filer_pb.LogEntry
	for _, ts := range tsNs {
		entries = append(entries, &filer_pb.LogEntry{TsNs: ts, Key: []byte("k")})
	}
	return encodeLogEntries(t, entries...)
}

func encodeLogEntries(t *testing.T, entries ...*filer_pb.LogEntry) []byte {
	var buf []byte
	for _, entry := range entries {
		data, err := proto.Marshal(entry)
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
	filer := &listingFiler{volumeUrl: strings.TrimPrefix(volume.URL, "http://")}
	filer.add(entries...)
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

// A window from a leader with a slower clock is named no earlier than the file before
// it, so it can sort after that file within the resume second's predecessors while
// holding older messages; the earlier file's later messages are still read.
func TestReadFromDiskResumesPastAClampedName(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	timeAttrs := func(minTs, maxTs time.Time, minOffset, maxOffset int64) map[string][]byte {
		return map[string][]byte{
			mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(minTs.UnixNano())),
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(maxTs.UnixNano())),
			mq.ExtendedAttrOffsetMin:    binary.BigEndian.AppendUint64(nil, uint64(minOffset)),
			mq.ExtendedAttrOffsetMax:    binary.BigEndian.AppendUint64(nil, uint64(maxOffset)),
		}
	}
	slow := second.Add(-time.Minute)
	volume := serveChunks(t, map[string][]byte{
		"/3,01": logChunk(t, second.UnixNano(), second.Add(4*time.Second).UnixNano()),
		"/3,02": logChunk(t, slow.UnixNano()),
	})
	a := volume.file(topic.LogFileName(second, 0), "3,01")
	a.Extended = timeAttrs(second, second.Add(4*time.Second), 0, 1)
	b := volume.file(topic.LogFileName(second, 2), "3,02")
	b.Extended = timeAttrs(slow, slow, 2, 2)
	_, client := serveFiler(t, volume, a, b)

	got := readTimestamps(t, testPartitionReader(client), log_buffer.NewMessagePosition(second.Add(2*time.Second).UnixNano(), -2), 0)
	if want := []int64{second.Add(4 * time.Second).UnixNano()}; !slices.Equal(got, want) {
		t.Errorf("resumed at 10:00:02, read %v, want %v", got, want)
	}
	if volume.fetchCount("3,02") != 0 {
		t.Error("read a file whose messages all precede the resume point")
	}
}

// Enough windows sorting after an earlier file push the index's marks past it, while
// it still holds messages after the resume point; a resume still reads it.
func TestReadFromDiskResumesPastManyLaterSortingFiles(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		first time.Time
		// the earlier file predates recorded message times
		older bool
	}{
		{"names clamped to a slow leader's later second", second.Add(-time.Minute), false},
		{"messages overlapping in one second", second.Add(100 * time.Millisecond), false},
		{"names clamped after a file without its message times", second.Add(-time.Minute), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			timeAttrs := func(minTs, maxTs time.Time) map[string][]byte {
				return map[string][]byte{
					mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(minTs.UnixNano())),
					mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(maxTs.UnixNano())),
				}
			}
			volume := serveChunks(t, map[string][]byte{"/3,01": logChunk(t, second.UnixNano(), second.Add(4*time.Second).UnixNano())})
			a := volume.file(topic.LogFileName(second, 0), "3,01")
			if tc.older {
				a.Name = second.Format(topic.TIME_FORMAT)
			} else {
				a.Extended = timeAttrs(second, second.Add(4*time.Second))
			}
			files := []*filer_pb.Entry{a}
			for i := range logFileIndexStride + 6 {
				ts := tc.first.Add(time.Duration(i) * time.Millisecond)
				fileId := fmt.Sprintf("3,1%03x", i)
				volume.chunks["/"+fileId] = logChunk(t, ts.UnixNano())
				file := volume.file(topic.LogFileName(second, int64(2+i)), fileId)
				file.Extended = timeAttrs(ts, ts)
				files = append(files, file)
			}
			_, client := serveFiler(t, volume, files...)
			read := testPartitionReader(client)
			readTimestamps(t, read, log_buffer.NewMessagePosition(second.Add(-time.Hour).UnixNano(), -2), 0)

			got := readTimestamps(t, read, log_buffer.NewMessagePosition(second.Add(2*time.Second).UnixNano(), -2), 0)
			if want := []int64{second.Add(4 * time.Second).UnixNano()}; !slices.Equal(got, want) {
				t.Errorf("resumed at 10:00:02 with the partition indexed, read %v, want %v", got, want)
			}
		})
	}
}

// When a slow leader's window sorts after a file holding later messages, the read
// returns the latest time it delivered, so the next read does not deliver it again.
func TestReadFromDiskReturnsTheLatestDeliveredTime(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return second.Add(time.Duration(ms) * time.Millisecond) }
	timeAttrs := func(minTs, maxTs time.Time) map[string][]byte {
		return map[string][]byte{
			mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(minTs.UnixNano())),
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(maxTs.UnixNano())),
		}
	}
	volume := serveChunks(t, map[string][]byte{
		"/3,01": logChunk(t, at(0).UnixNano(), at(4000).UnixNano()),
		"/3,02": logChunk(t, at(-60000).UnixNano(), at(3000).UnixNano()),
	})
	a := volume.file(topic.LogFileName(second, 0), "3,01")
	a.Extended = timeAttrs(at(0), at(4000))
	b := volume.file(topic.LogFileName(second, 2), "3,02")
	b.Extended = timeAttrs(at(-60000), at(3000))
	_, client := serveFiler(t, volume, a, b)
	read := testPartitionReader(client)

	var got []int64
	collect := func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.TsNs)
		return false, nil
	}
	position, _, err := read(log_buffer.NewMessagePosition(at(2000).UnixNano(), -2), 0, collect)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{at(4000).UnixNano(), at(3000).UnixNano()}; !slices.Equal(got, want) {
		t.Fatalf("resumed at 10:00:02, read %v, want %v", got, want)
	}
	if position.Time.Before(at(4000)) {
		t.Errorf("returned position %v, before the delivered %v", position.Time, at(4000))
	}

	got = nil
	if _, _, err := read(position, 0, collect); err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("read from the returned position delivered %v again", got)
	}
}

// A read stopped early resumes without skipping what it did not deliver, though a
// later file holds messages earlier than those already delivered.
func TestReadFromDiskStoppedEarlySkipsNothing(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	at := func(ms int) int64 { return second.Add(time.Duration(ms) * time.Millisecond).UnixNano() }
	timeAttrs := func(minTs, maxTs int64) map[string][]byte {
		return map[string][]byte{
			mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(minTs)),
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(maxTs)),
		}
	}
	volume := serveChunks(t, map[string][]byte{
		"/3,01": logChunk(t, at(100)),
		"/3,02": logChunk(t, at(50), at(60)),
	})
	a := volume.file(topic.LogFileName(second, 0), "3,01")
	a.Extended = timeAttrs(at(100), at(100))
	b := volume.file(topic.LogFileName(second.Add(time.Second), 1), "3,02")
	b.Extended = timeAttrs(at(50), at(60))
	_, client := serveFiler(t, volume, a, b)
	read := testPartitionReader(client)

	for _, stopAfter := range []int{1, 2} {
		delivered := map[int64]bool{}
		var taken int
		position, isDone, err := read(log_buffer.NewMessagePosition(1, -2), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
			delivered[logEntry.TsNs] = true
			taken++
			return taken == stopAfter, nil
		})
		if err != nil || !isDone {
			t.Fatalf("stop after %d: done %v err %v", stopAfter, isDone, err)
		}
		for _, ts := range readTimestamps(t, read, position, 0) {
			delivered[ts] = true
		}
		for _, ts := range []int64{at(50), at(60), at(100)} {
			if !delivered[ts] {
				t.Errorf("stopped after %d and resumed at %v, never read %v", stopAfter, position.Time, time.Unix(0, ts).UTC())
			}
		}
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

// offsetLogFiles makes count log files of two offsets each, from file first on;
// legacy files are named by their second alone and record no offset range.
func offsetLogFiles(t *testing.T, volume *chunkServer, first, count int, legacy bool) (files []*filer_pb.Entry) {
	base := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	for i := first; i < first+count; i++ {
		minOffset := int64(2 * i)
		start := base.Add(time.Duration(i) * time.Second)
		fileId := fmt.Sprintf("3,%04x", i)
		volume.Lock()
		volume.chunks["/"+fileId] = encodeLogEntries(t,
			&filer_pb.LogEntry{TsNs: start.UnixNano(), Offset: minOffset},
			&filer_pb.LogEntry{TsNs: start.Add(time.Millisecond).UnixNano(), Offset: minOffset + 1})
		volume.Unlock()
		if legacy {
			files = append(files, volume.file(start.Format(topic.TIME_FORMAT), fileId))
			continue
		}
		file := volume.file(topic.LogFileName(start, minOffset), fileId)
		file.Extended = map[string][]byte{
			mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, uint64(minOffset)),
			mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, uint64(minOffset+1)),
		}
		files = append(files, file)
	}
	return files
}

func readOffsets(t *testing.T, read log_buffer.LogReadFromDiskFuncType, startOffset int64) (got []int64) {
	t.Helper()
	if _, _, err := read(log_buffer.NewMessagePositionFromOffset(startOffset), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.Offset)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func offsetsFrom(from, to int64) (offsets []int64) {
	for o := from; o < to; o++ {
		offsets = append(offsets, o)
	}
	return offsets
}

// After its first read lists the partition, a reader starts later offset reads
// near the offset instead of listing every file again.
func TestReadFromDiskByOffsetListsFromNearTheOffset(t *testing.T) {
	const files = 10 * logFileIndexStride
	volume := serveChunks(t, map[string][]byte{})
	filer, client := serveFiler(t, volume, offsetLogFiles(t, volume, 0, files, false)...)
	filer.add(&filer_pb.Entry{Name: topic.PartitionFenceName, Attributes: &filer_pb.FuseAttributes{}})
	read := testPartitionReader(client)

	if got := readOffsets(t, read, 2*files-4); !slices.Equal(got, offsetsFrom(2*files-4, 2*files)) {
		t.Fatalf("cold read %v", got)
	}
	filer.takeListed()

	if got := readOffsets(t, read, 2*files-3); !slices.Equal(got, offsetsFrom(2*files-3, 2*files)) {
		t.Errorf("read %v", got)
	}
	if listed := filer.takeListed(); listed > 2*logFileIndexStride {
		t.Errorf("listed %d entries to read the last file of %d", listed, files)
	}

	filer.add(offsetLogFiles(t, volume, files, 3, false)...)
	if got := readOffsets(t, read, 2*files+1); !slices.Equal(got, offsetsFrom(2*files+1, 2*files+6)) {
		t.Errorf("read after more flushes %v", got)
	}
	if listed := filer.takeListed(); listed > 2*logFileIndexStride {
		t.Errorf("listed %d entries to read files flushed after the index was built", listed)
	}

	if got := readOffsets(t, read, 5); !slices.Equal(got, offsetsFrom(5, 2*files+6)) {
		t.Errorf("read from an early offset returned %d offsets", len(got))
	}
}

// Files that record no offset range are still read by offset.
func TestReadFromDiskByOffsetReadsLegacyFiles(t *testing.T) {
	volume := serveChunks(t, map[string][]byte{})
	_, client := serveFiler(t, volume, append(offsetLogFiles(t, volume, 0, 3, true), offsetLogFiles(t, volume, 3, 2*logFileIndexStride, false)...)...)
	read := testPartitionReader(client)
	end := int64(2 * (3 + 2*logFileIndexStride))
	for range 2 {
		if got := readOffsets(t, read, 3); !slices.Equal(got, offsetsFrom(3, end)) {
			t.Errorf("read %d offsets from 3, want %d", len(got), end-3)
		}
	}
	if got := readOffsets(t, read, end-1); !slices.Equal(got, []int64{end - 1}) {
		t.Errorf("read %v from the last offset", got)
	}
}

// A directory written under clock skew holds a file sorting before files with
// lower offsets; reading by offset still finds that file.
func TestReadFromDiskByOffsetFindsAFileSortingBeforeLowerOffsets(t *testing.T) {
	const files = 2 * logFileIndexStride
	volume := serveChunks(t, map[string][]byte{})
	skewed := offsetLogFiles(t, volume, files, 1, false)[0]
	skewed.Name = topic.LogFileName(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC), 2*files)
	_, client := serveFiler(t, volume, append(offsetLogFiles(t, volume, 0, files, false), skewed)...)
	read := testPartitionReader(client)

	if got := readOffsets(t, read, 0); !slices.Equal(got, offsetsFrom(0, 2*files+2)) {
		t.Errorf("read %v from 0, want offsets 0 to %d in order", got[:min(len(got), 4)], 2*files+1)
	}
	if got := readOffsets(t, read, 2*files); !slices.Equal(got, offsetsFrom(2*files, 2*files+2)) {
		t.Errorf("read %v from the skewed file once the reader had listed the partition", got)
	}

	// a reader taking only the first few entries, as a chunked read does
	var got []int64
	if _, _, err := read(log_buffer.NewMessagePositionFromOffset(0), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
		if len(got) == 3 {
			return true, nil
		}
		got = append(got, logEntry.Offset)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int64{0, 1, 2}) {
		t.Errorf("first three entries from 0 were %v", got)
	}
}

// A fetch goes through the log buffer's disk chunk on top of this reader; over a
// partition whose names sort out of offset order it must still return each offset.
func TestFetchByOffsetOverFilesSortingOutOfOffsetOrder(t *testing.T) {
	const files = 2 * logFileIndexStride
	volume := serveChunks(t, map[string][]byte{})
	skewed := offsetLogFiles(t, volume, files, 1, false)[0]
	skewed.Name = topic.LogFileName(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC), 2*files)
	_, client := serveFiler(t, volume, append(offsetLogFiles(t, volume, 0, files, false), skewed)...)

	lb := log_buffer.NewLogBuffer("test", time.Hour, nil, nil, func() {})
	defer lb.ShutdownLogBuffer()
	lb.ReadFromDiskFn = testPartitionReader(client)
	if err := lb.InitializeOffsetFromExistingData(func() (int64, error) { return 2*files + 1, nil }); err != nil {
		t.Fatal(err)
	}
	for _, start := range []int64{0, 1, 2 * files, 2*files - 1} {
		messages, next, _, _, err := lb.ReadMessagesAtOffset(start, 3, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for _, m := range messages {
			got = append(got, m.Offset)
		}
		want := offsetsFrom(start, min(start+3, 2*files+2))
		if !slices.Equal(got, want) || next != want[len(want)-1]+1 {
			t.Errorf("fetch at %d returned %v, next %d; want %v", start, got, next, want)
		}
	}
}

// In an unordered partition a later file can hold offsets below ones already delivered;
// a stopped offset read resumes at or below them.
func TestReadFromDiskByOffsetStoppedEarlySkipsNothing(t *testing.T) {
	volume := serveChunks(t, map[string][]byte{
		"/3,01": encodeLogEntries(t, &filer_pb.LogEntry{TsNs: 1, Offset: 0}, &filer_pb.LogEntry{TsNs: 2, Offset: 1}, &filer_pb.LogEntry{TsNs: 3, Offset: 4}, &filer_pb.LogEntry{TsNs: 4, Offset: 5}),
		"/3,02": encodeLogEntries(t, &filer_pb.LogEntry{TsNs: 5, Offset: 2}, &filer_pb.LogEntry{TsNs: 6, Offset: 3}),
	})
	ranged := func(file *filer_pb.Entry, minOffset, maxOffset int64) *filer_pb.Entry {
		file.Extended = map[string][]byte{
			mq.ExtendedAttrOffsetMin: binary.BigEndian.AppendUint64(nil, uint64(minOffset)),
			mq.ExtendedAttrOffsetMax: binary.BigEndian.AppendUint64(nil, uint64(maxOffset)),
		}
		return file
	}
	second := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	_, client := serveFiler(t, volume,
		ranged(volume.file(topic.LogFileName(second, 0), "3,01"), 0, 5),
		ranged(volume.file(topic.LogFileName(second.Add(time.Second), 2), "3,02"), 2, 3))

	var got []int64
	position, isDone, err := testPartitionReader(client)(log_buffer.NewMessagePositionFromOffset(0), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.Offset)
		return logEntry.Offset == 4, nil
	})
	if err != nil || !isDone {
		t.Fatalf("done %v err %v", isDone, err)
	}
	if !slices.Equal(got, []int64{0, 1, 4}) || position.Offset > 2 {
		t.Errorf("stopped after %v, resuming at %d past the unread offsets 2 and 3", got, position.Offset)
	}
}

// A callback that says it is done stops the read inside a chunk, before later chunks
// and files are fetched, and the returned position follows the last entry delivered.
func TestReadFromDiskStopsWhenTheCallbackIsDone(t *testing.T) {
	volume := serveChunks(t, map[string][]byte{})
	files := offsetLogFiles(t, volume, 0, 3, false)
	// the first file holds offsets 0..3 in two chunks; the next file holds 4 and 5
	volume.Lock()
	volume.chunks["/3,00ff"] = volume.chunks["/3,0001"]
	volume.Unlock()
	files[0].Chunks = append(files[0].Chunks, &filer_pb.FileChunk{FileId: "3,00ff", Size: files[1].Chunks[0].Size})
	files[0].Extended[mq.ExtendedAttrOffsetMax] = binary.BigEndian.AppendUint64(nil, 3)
	files = []*filer_pb.Entry{files[0], files[2]}
	_, client := serveFiler(t, volume, files...)
	noParquet := func(start log_buffer.MessagePosition, _, _ int64, _ log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		t.Error("read parquet files below or after log files that were done")
		return start, false, nil
	}
	logs := func() logReader {
		return newLogReader(client, topic.NewTopic("test", "t"), topic.Partition{RingSize: 2520, RangeStop: 2520, UnixTimeNs: 1})
	}

	for _, stopAt := range []int64{0, 2, 3} {
		read := mergeReadFuncs(logs(), noParquet)
		volume.Lock()
		clear(volume.fetched)
		volume.Unlock()
		var got []int64
		position, isDone, err := read(log_buffer.NewMessagePositionFromOffset(0), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
			got = append(got, logEntry.Offset)
			return logEntry.Offset == stopAt, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if want := offsetsFrom(0, stopAt+1); !slices.Equal(got, want) || !isDone {
			t.Errorf("stopping at %d read %v done %v, want %v done", stopAt, got, isDone, want)
		}
		if position.Offset != stopAt+1 {
			t.Errorf("stopping at %d returned offset %d", stopAt, position.Offset)
		}
		if stopAt < 2 && volume.fetchCount("3,00ff") != 0 {
			t.Errorf("stopping at %d fetched the next chunk", stopAt)
		}
		if volume.fetchCount("3,0002") != 0 {
			t.Errorf("stopping at %d fetched the next file", stopAt)
		}
	}

	var got []int64
	position, isDone, err := mergeReadFuncs(logs(), noParquet)(log_buffer.NewMessagePosition(1, -2), 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
		got = append(got, logEntry.TsNs)
		return len(got) == 3, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// the unread files record no first message, so only the start is known to skip nothing
	if len(got) != 3 || !isDone || position.Time.UnixNano() != 1 {
		t.Errorf("by time read %v done %v, position %d", got, isDone, position.Time.UnixNano())
	}
}
