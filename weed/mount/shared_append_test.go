package mount

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// sharedFile is a filer with the one file /dir/file, which programs on several mounts append
// to, and the volume server that has its bytes. It stores as a filer does: nothing where a
// condition does not hold, an append behind the file, many chunks as a manifest. It deletes
// the chunks that a create hides, and those that it leaves out.
type sharedFile struct {
	fakeFilerServer
	volume string // the address of every volume
	fills  uint32 // the volume that new chunks go to

	mu     sync.Mutex
	entry  *filer_pb.Entry   // nil: there is none
	blobs  map[string][]byte // by file id
	fails  map[string]int    // what the volume answers for some of them
	events []*filer_pb.SubscribeMetadataResponse
	tsNs   int64
	keys   int
	foldAt int  // folds that many chunks into a manifest, 0 for none
	older  bool // an earlier filer, which does not know expected_offset
	calls  map[string]int
	// the last ones that came in
	lastCreate *filer_pb.CreateEntryRequest
	lastAppend *filer_pb.AppendToEntryRequest
	mounts     int
	// hook runs when a call has come in, and once more when it is through. An error of it is
	// the answer: the call, or its answer, is lost.
	hook func(call string, through bool) error
}

const (
	sharedFileInode      = 77
	sharedFilerSignature = 9
)

func newSharedFile(t *testing.T) *sharedFile {
	s := &sharedFile{blobs: map[string][]byte{}, fails: map[string]int{}, calls: map[string]int{}, fills: 3}
	s.moves(t)
	return s
}

// moves has the volume at another server from now on.
func (s *sharedFile) moves(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(s.serveChunk))
	t.Cleanup(server.Close)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.volume = strings.TrimPrefix(server.URL, "http://")
}

func (s *sharedFile) serveChunk(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/")
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		s.mu.Lock()
		data, found := s.blobs[id]
		s.calls["read"]++
		found = found && r.Host == s.volume
		code := s.fails[id]
		s.mu.Unlock()
		if code != 0 {
			http.Error(w, http.StatusText(code), code)
			return
		}
		if !found {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
		return
	}
	data, err := func() ([]byte, error) {
		form, err := r.MultipartReader()
		if err != nil {
			return nil, err
		}
		part, err := form.NextPart()
		if err != nil {
			return nil, err
		}
		w.Header().Set("Content-MD5", part.Header.Get("Content-MD5"))
		if part.Header.Get("Content-Encoding") != "gzip" {
			return io.ReadAll(part)
		}
		plain, err := gzip.NewReader(part)
		if err != nil {
			return nil, err
		}
		return io.ReadAll(plain)
	}()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.blobs[id] = data
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, `{"size":%d}`, len(data))
}

func (s *sharedFile) comes(call string) error {
	s.mu.Lock()
	s.calls[call]++
	s.mu.Unlock()
	if s.hook == nil {
		return nil
	}
	return s.hook(call, false)
}

func (s *sharedFile) through(call string) error {
	if s.hook == nil {
		return nil
	}
	return s.hook(call, true)
}

// newId is for a caller with mu.
func (s *sharedFile) newId() string {
	s.keys++
	return needle.NewFileId(needle.VolumeId(s.fills), uint64(s.keys), 7).String()
}

func (s *sharedFile) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Capabilities: []string{filer_pb.CapabilityAppendConditions, filer_pb.CapabilityAppendResend}}, nil
}

func (s *sharedFile) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &filer_pb.AssignVolumeResponse{FileId: s.newId(), Count: 1, Location: &filer_pb.Location{Url: s.volume, PublicUrl: s.volume}}, nil
}

func (s *sharedFile) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, id := range req.VolumeIds {
		resp.LocationsMap[id] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: s.volume, PublicUrl: s.volume}}}
	}
	return resp, nil
}

func (s *sharedFile) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Name == "dir" {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: "dir", IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{Inode: 7, FileMode: uint32(os.ModeDir | 0o777)}}}, nil
	}
	if err := s.comes("lookup"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	resp := &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(s.entry).(*filer_pb.Entry), LogTsNs: s.tsNs, LogSignature: sharedFilerSignature}
	found := s.entry != nil
	s.mu.Unlock()
	if err := s.through("lookup"); err != nil {
		return nil, err
	}
	if !found {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return resp, nil
}

// holds reports whether the stored entry meets condition. The caller has mu.
func (s *sharedFile) holds(condition *filer_pb.WriteCondition) bool {
	asStored := func(e *filer_pb.Entry) *filer_pb.Entry {
		e = proto.Clone(e).(*filer_pb.Entry)
		filer_pb.BeforeEntrySerialization(e.Chunks)
		return filer.FromPbEntry("", e).ToProtoEntry()
	}
	for _, c := range condition.GetClauses() {
		switch {
		case c.Kind == filer_pb.WriteCondition_IF_NOT_EXISTS && s.entry == nil:
		case c.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && s.entry != nil && proto.Equal(asStored(c.ExpectedEntry), asStored(s.entry)):
		default:
			return false
		}
	}
	return true
}

func (s *sharedFile) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	s.lastCreate = proto.Clone(req).(*filer_pb.CreateEntryRequest)
	s.mu.Unlock()
	if err := s.comes("create"); err != nil {
		return nil, err
	}
	resp, err := s.create(req)
	if err != nil {
		return nil, err
	}
	return resp, s.through("create")
}

func (s *sharedFile) create(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.holds(req.Condition) {
		s.calls["refused create"]++
		return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	event, err := s.store(proto.Clone(req.Entry).(*filer_pb.Entry), req.Signatures)
	return &filer_pb.CreateEntryResponse{MetadataEvent: event, LogTsNs: s.tsNs, LogSignature: sharedFilerSignature}, err
}

// UpdateEntry is for the times of the directory, and for attributes of the file.
func (s *sharedFile) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if req.Entry.IsDirectory {
		return &filer_pb.UpdateEntryResponse{}, nil
	}
	if err := s.comes("update"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entry == nil || !s.holds(req.Condition) {
		return nil, status.Error(codes.FailedPrecondition, "the entry changed")
	}
	event, err := s.store(proto.Clone(req.Entry).(*filer_pb.Entry), req.Signatures)
	return &filer_pb.UpdateEntryResponse{MetadataEvent: event, LogTsNs: s.tsNs, LogSignature: sharedFilerSignature}, err
}

func (s *sharedFile) AppendToEntry(_ context.Context, req *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	s.mu.Lock()
	s.lastAppend = proto.Clone(req).(*filer_pb.AppendToEntryRequest)
	s.mu.Unlock()
	if err := s.comes("append"); err != nil {
		return nil, err
	}
	resp, err := s.append(req)
	if err != nil {
		return nil, err
	}
	return resp, s.through("append")
}

func (s *sharedFile) append(req *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entry == nil {
		return nil, status.Error(codes.NotFound, "no entry to append to")
	}
	if s.entry.Attributes.Inode != req.ExpectedInode {
		return nil, status.Error(codes.FailedPrecondition, "stale inode")
	}
	plain, manifests, err := s.resolve(s.entry.Chunks)
	if err != nil {
		return nil, err
	}
	listed := filer_pb.ListedFileIds(append(plain, manifests...))
	resend := len(req.ResendChunks) > 0
	all := append(req.Chunks, req.ResendChunks...)
	chunks := all
	if resend {
		var rewritten bool
		if chunks, rewritten = filer_pb.AppendResendMissing(all, req.ResendBaseFileIds, listed); rewritten {
			return nil, status.Error(codes.FailedPrecondition, "changed since the append was first sent")
		}
	} else if _, landed := listed[filer_pb.FileIdOf(all[0])]; landed {
		chunks, _ = filer_pb.AppendRunUnlisted(all, listed)
	}
	resp := &filer_pb.AppendToEntryResponse{ConditionsChecked: true, ResendChecked: resend, LogTsNs: s.tsNs, LogSignature: sharedFilerSignature}
	if len(chunks) == 0 {
		return resp, nil
	}
	size := func(chunks []*filer_pb.FileChunk) (n uint64) {
		for _, c := range chunks {
			n += c.Size
		}
		return n
	}
	end := filer.FileSize(s.entry)
	if req.ExpectedOffset != nil && !s.older && *req.ExpectedOffset+size(all)-size(chunks) != end {
		s.calls["refused append"]++
		return nil, status.Errorf(codes.OutOfRange, "the file ends at %d", end)
	}
	next := proto.Clone(s.entry).(*filer_pb.Entry)
	for _, c := range chunks {
		c = proto.Clone(c).(*filer_pb.FileChunk)
		c.Offset = int64(end)
		end += c.Size
		next.Chunks = append(next.Chunks, c)
	}
	next.Attributes.FileSize = end
	next.Attributes.Mtime = time.Now().Unix()
	next.ClearContentDigest()
	event, err := s.store(next, req.Signatures)
	resp.LogTsNs, resp.Entry = s.tsNs, proto.Clone(s.entry).(*filer_pb.Entry)
	_ = event
	return resp, err
}

// resolve returns the chunks that have the bytes of chunks, and the manifests that lead to
// them. The caller has mu.
func (s *sharedFile) resolve(chunks []*filer_pb.FileChunk) (plain, manifests []*filer_pb.FileChunk, err error) {
	for _, c := range chunks {
		if !c.IsChunkManifest {
			plain = append(plain, c)
			continue
		}
		data, found := s.blobs[filer_pb.FileIdOf(c)]
		if !found {
			return nil, nil, fmt.Errorf("the manifest %s is deleted", filer_pb.FileIdOf(c))
		}
		m := &filer_pb.FileChunkManifest{}
		if err := proto.Unmarshal(data, m); err != nil {
			return nil, nil, err
		}
		filer_pb.AfterEntryDeserialization(m.Chunks)
		below, more, err := s.resolve(m.Chunks)
		if err != nil {
			return nil, nil, err
		}
		plain, manifests = append(plain, below...), append(append(manifests, c), more...)
	}
	return plain, manifests, nil
}

// store makes next the entry. The caller has mu.
func (s *sharedFile) store(next *filer_pb.Entry, signatures []int32) (*filer_pb.SubscribeMetadataResponse, error) {
	manifests, flat := filer.SeparateManifestChunks(next.Chunks)
	kept, gone, err := filer.CompactFileChunks(context.Background(), nil, flat)
	if err != nil {
		return nil, err
	}
	if s.foldAt > 0 && len(kept) >= s.foldAt {
		kept = []*filer_pb.FileChunk{s.fold(kept)}
	}
	next.Chunks = append(manifests, kept...)
	plain, more, err := s.resolve(next.Chunks)
	if err != nil {
		return nil, err
	}
	named := filer_pb.ListedFileIds(append(plain, more...))
	if s.entry != nil {
		plain, more, err := s.resolve(s.entry.Chunks)
		if err != nil {
			return nil, err
		}
		gone = append(append(gone, plain...), more...)
	}
	for _, c := range gone {
		if _, found := named[filer_pb.FileIdOf(c)]; !found {
			delete(s.blobs, filer_pb.FileIdOf(c))
		}
	}
	if s.entry != nil && proto.Equal(s.entry, next) {
		return nil, nil
	}
	old := s.entry
	s.entry = next
	s.tsNs = max(s.tsNs+1, time.Now().UnixNano())
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: s.tsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry: old, NewEntry: proto.Clone(next).(*filer_pb.Entry), NewParentPath: "/dir",
		Signatures: append(slices.Clone(signatures), sharedFilerSignature),
	}}
	s.events = append(s.events, event)
	return event, nil
}

// fold is for a caller with mu.
func (s *sharedFile) fold(flat []*filer_pb.FileChunk) *filer_pb.FileChunk {
	m := &filer_pb.FileChunkManifest{}
	start, end, newest := flat[0].Offset, int64(0), int64(0)
	for _, c := range flat {
		start, end, newest = min(start, c.Offset), max(end, c.Offset+int64(c.Size)), max(newest, c.ModifiedTsNs)
		m.Chunks = append(m.Chunks, proto.Clone(c).(*filer_pb.FileChunk))
	}
	filer_pb.BeforeEntrySerialization(m.Chunks)
	data, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	id := s.newId()
	s.blobs[id] = data
	s.calls["fold"]++
	return &filer_pb.FileChunk{FileId: id, Offset: start, Size: uint64(end - start), ModifiedTsNs: newest, IsChunkManifest: true}
}

// change has another client change the file.
func (s *sharedFile) change(t *testing.T, edit func(e *filer_pb.Entry)) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	next := &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: sharedFileInode, Crtime: 5, Mtime: 6, Ctime: 6, FileMode: 0o644}}
	if s.entry != nil {
		next = proto.Clone(s.entry).(*filer_pb.Entry)
	}
	edit(next)
	if _, err := s.store(next, []int32{98}); err != nil {
		t.Fatal(err)
	}
}

// put has another client, which goes by offsets, store data at at: in chunks of cut bytes, or
// in one for 0. Those have digests if it says so, as the chunks of a mount have.
func (s *sharedFile) put(t *testing.T, at int, data string, cut int, digests bool) {
	t.Helper()
	s.change(t, func(e *filer_pb.Entry) {
		e.Attributes.FileSize = uint64(max(int64(filer.FileSize(e)), int64(at+len(data))))
		for offset := at; data != ""; {
			n := len(data)
			if cut > 0 && cut < n {
				n = cut
			}
			c := &filer_pb.FileChunk{FileId: s.newId(), Offset: int64(offset), Size: uint64(n), ModifiedTsNs: time.Now().UnixNano()}
			if digests {
				c.ETag = digestOf(data[:n])
			}
			s.blobs[c.FileId] = []byte(data[:n])
			e.Chunks = append(e.Chunks, c)
			data, offset = data[n:], offset+n
		}
	})
}

func digestOf(data string) string {
	sum := md5.Sum([]byte(data))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// remove deletes the file.
func (s *sharedFile) remove() {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.entry
	s.entry = nil
	s.tsNs = max(s.tsNs+1, time.Now().UnixNano())
	s.events = append(s.events, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: s.tsNs, EventNotification: &filer_pb.EventNotification{
		OldEntry: old, Signatures: []int32{98, sharedFilerSignature}}})
}

func (s *sharedFile) exists() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.entry != nil
}

// content is what the file holds for a client that reads it now.
func (s *sharedFile) content() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entry == nil {
		return "", errors.New("there is no file")
	}
	if len(s.entry.Content) > 0 {
		return string(s.entry.Content), nil
	}
	plain, _, err := s.resolve(s.entry.Chunks)
	if err != nil {
		return "", err
	}
	size := int64(filer.FileSize(s.entry))
	views, err := filer.ViewFromChunks(context.Background(), nil, plain, 0, size)
	if err != nil {
		return "", err
	}
	content := make([]byte, size)
	for v := views.Front(); v != nil; v = v.Next {
		data, found := s.blobs[v.Value.FileId]
		if !found {
			return "", fmt.Errorf("the chunk %s at %d is deleted", v.Value.FileId, v.Value.ViewOffset)
		}
		copy(content[v.Value.ViewOffset:], data[v.Value.OffsetInChunk:v.Value.OffsetInChunk+int64(v.Value.ViewSize)])
	}
	return string(content), nil
}

// orphans are the chunks that the file does not name.
func (s *sharedFile) orphans() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	left := maps.Clone(s.blobs)
	if s.entry != nil {
		plain, manifests, _ := s.resolve(s.entry.Chunks)
		for _, c := range append(plain, manifests...) {
			delete(left, filer_pb.FileIdOf(c))
		}
	}
	return slices.Sorted(maps.Keys(left))
}

// count returns how often call has come in.
func (s *sharedFile) count(call string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[call]
}

// sharingMount is a mount of the file, with the size that its kernel has for it.
type sharingMount struct {
	*WFS
	t     *testing.T
	file  *sharedFile
	dir   uint64
	size  uint64
	heard int // events of the filer
}

func (s *sharedFile) mount(t *testing.T) *sharingMount {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	s.mounts++
	wfs.signature = int32(10 + s.mounts)
	wfs.option.ConcurrentWriters = 4
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	wfs.openMtimeCache = make(map[uint64][2]int64)
	startFakeFiler(t, wfs, s)
	wfs.option.VolumeServerAccess = "direct"
	wfs.filerClient = wdclient.NewFilerClient(wfs.option.FilerAddresses, wfs.option.GrpcDialOption, "")
	t.Cleanup(func() {
		// What a mount leaves behind counts for the tests after this one. Its uploads read what
		// they set, with too many of its pages theirs go to the swap file, and its connections
		// fill the stacks in which some of them look for a goroutine.
		for _, fh := range wfs.fhMap.inode2fh {
			_ = fh.dirtyPages.FlushData()
			fh.dirtyPages.Destroy()
		}
		pb.InvalidateGrpcConnection(wfs.option.FilerAddresses[0].ToGrpcAddress())
	})
	return &sharingMount{WFS: wfs, t: t, file: s, dir: wfs.inodeToPath.Lookup("/dir", 1, true, false, 7, true)}
}

// appender is a program that has the file open to append to it.
type appender struct {
	*sharingMount
	inode, fh uint64
}

// open opens the file as a shell's >> does, which makes it if there is none, and asks for its
// end.
func (m *sharingMount) open() (*appender, fuse.Status) {
	var found fuse.EntryOut
	code := m.Lookup(nil, &fuse.InHeader{NodeId: m.dir}, "file", &found)
	if code == fuse.ENOENT {
		return m.create(syscall.O_APPEND)
	}
	if code != fuse.OK {
		return nil, code
	}
	var out fuse.OpenOut
	if code := m.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: found.NodeId}, Flags: syscall.O_WRONLY | syscall.O_APPEND}, &out); code != fuse.OK {
		return nil, code
	}
	p := &appender{m, found.NodeId, out.Fh}
	return p, p.stat()
}

func (m *sharingMount) create(flags uint32) (*appender, fuse.Status) {
	var out fuse.CreateOut
	in := &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: m.dir}, Flags: syscall.O_WRONLY | syscall.O_CREAT | flags, Mode: 0o644}
	if code := m.Create(nil, in, "file", &out); code != fuse.OK {
		return nil, code
	}
	m.size = out.Attr.Size
	return &appender{m, out.NodeId, out.Fh}, fuse.OK
}

func (m *sharingMount) mustOpen() *appender {
	m.t.Helper()
	p, code := m.open()
	if code != fuse.OK {
		m.t.Fatalf("open = %v", code)
	}
	return p
}

// hears shows the mount up to n more events, or all for 0.
func (m *sharingMount) hears(n int) {
	m.t.Helper()
	m.file.mu.Lock()
	events := m.file.events[m.heard:]
	m.file.mu.Unlock()
	if n > 0 && n < len(events) {
		events = events[:n]
	}
	for _, event := range events {
		if err := m.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			m.t.Error(err)
		}
	}
	m.heard += len(events)
	m.metaCache.WaitForEntryInvalidations()
}

func (p *appender) handle() *FileHandle { return p.GetHandle(FileHandleId(p.fh)) }

// stream returns where the program has its appends.
func (p *appender) stream() appendStream { return p.handle().stream }

func (p *appender) request() fuse.InHeader { return fuse.InHeader{NodeId: p.inode} }

// stat has the kernel ask for the size, which a program does that seeks to the end.
func (p *appender) stat() fuse.Status {
	var out fuse.AttrOut
	code := p.GetAttr(nil, &fuse.GetAttrIn{InHeader: p.request()}, &out)
	if code == fuse.OK {
		p.size = out.Attr.Size
	}
	return code
}

// writes appends data in one call. The kernel hands it over with the end that it knows.
func (p *appender) writes(data string) {
	p.t.Helper()
	in := &fuse.WriteIn{InHeader: p.request(), Fh: p.fh, Offset: p.size, Size: uint32(len(data)), Flags: syscall.O_WRONLY | syscall.O_APPEND}
	if n, code := p.Write(nil, in, []byte(data)); code != fuse.OK || int(n) != len(data) {
		p.t.Fatalf("write = %d, %v", n, code)
	}
	p.size += uint64(len(data))
}

func (p *appender) fsync() fuse.Status {
	return p.Fsync(nil, &fuse.FsyncIn{InHeader: p.request(), Fh: p.fh})
}

func (p *appender) close() fuse.Status {
	defer p.Release(nil, &fuse.ReleaseIn{InHeader: p.request(), Fh: p.fh})
	return p.Flush(nil, &fuse.FlushIn{InHeader: p.request(), Fh: p.fh})
}

func (p *appender) mustFsync() {
	p.t.Helper()
	if code := p.fsync(); code != fuse.OK {
		p.t.Fatalf("fsync = %v", code)
	}
}

// reads returns what a program finds that reads the file on this mount.
func (p *appender) reads() (string, fuse.Status) {
	var attr fuse.AttrOut
	if code := p.GetAttr(nil, &fuse.GetAttrIn{InHeader: p.request()}, &attr); code != fuse.OK {
		return "", code
	}
	data := make([]byte, attr.Attr.Size)
	result, code := p.Read(nil, &fuse.ReadIn{InHeader: p.request(), Fh: p.fh, Size: uint32(len(data))}, data)
	if code == fuse.OK {
		data, code = result.Bytes(data)
	}
	return string(data), code
}

// wants checks what is stored, and that a program here finds the same.
func (p *appender) wants(want string) {
	p.t.Helper()
	got, err := p.file.content()
	if err != nil {
		p.t.Fatal(err)
	}
	if got != want {
		p.t.Fatalf("the file holds %d bytes, want %d: %s", len(got), len(want), firstDifference(got, want))
	}
	if held, code := p.reads(); code != fuse.OK || held != want {
		p.t.Fatalf("a program here finds %d bytes (%v), and not the %d that are stored: %s", len(held), code, len(want), firstDifference(held, want))
	}
	if p.handle().dirtyMetadata.Load() {
		p.t.Fatal("the handle has something left to publish")
	}
}

// fetched returns the first n bytes of a file that programs fetch. No part of it comes twice.
func fetched(n int) string {
	data := make([]byte, n)
	rand.New(rand.NewSource(7)).Read(data)
	return string(data)
}

// quickFlushRetries has nobody wait for a filer that is not there.
func quickFlushRetries(t *testing.T) {
	pause, sleep := appendResendPause, metadataFlushSleep
	appendResendPause, metadataFlushSleep = time.Millisecond, func(context.Context, time.Duration) {}
	t.Cleanup(func() { appendResendPause, metadataFlushSleep = pause, sleep })
}

// quickReads has a chunk that cannot be read tried only once for each look at it.
func quickReads(t *testing.T) {
	wait := util.RetryWaitTime
	util.RetryWaitTime = 1100 * time.Millisecond
	t.Cleanup(func() { util.RetryWaitTime = wait })
}

func firstDifference(got, want string) string {
	at := 0
	for at < len(got) && at < len(want) && got[at] == want[at] {
		at++
	}
	return fmt.Sprintf("from %d on %.20q, want %.20q", at, got[at:], want[at:])
}
