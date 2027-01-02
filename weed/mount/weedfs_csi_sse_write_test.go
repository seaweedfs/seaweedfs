package mount

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/server/constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type csiSSETestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu              sync.Mutex
	entries         map[util.FullPath]*filer_pb.Entry
	failLookup      atomic.Bool
	refuseRollback  atomic.Bool
	beforeLookup    func()
	afterLookup     func()
	beforeRollback  func(*filer_pb.Entry)
	beforeRename    func()
	afterUpdate     func()
	deletes         int
	logTs           int64
	replaceOnLookup atomic.Bool
}

func newCSISSETestFiler() *csiSSETestFiler {
	return &csiSSETestFiler{
		entries: map[util.FullPath]*filer_pb.Entry{},
		logTs:   100,
	}
}

func (f *csiSSETestFiler) nextTsLocked() int64 {
	f.logTs++
	return f.logTs
}

func (f *csiSSETestFiler) CreateEntry(_ context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := util.NewFullPath(r.Directory, r.Entry.Name)
	stored := f.entries[p]
	if stored != nil && r.OExcl {
		return &filer_pb.CreateEntryResponse{Error: "entry already exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	for _, c := range r.GetCondition().GetClauses() {
		if c.Kind == filer_pb.WriteCondition_IF_NOT_EXISTS && stored != nil ||
			c.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(c.ExpectedEntry, stored) {
			return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	ts := f.nextTsLocked()
	r.Entry.CommitTsNs = ts
	f.entries[p] = proto.Clone(r.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{
		LogTsNs: ts,
		MetadataEvent: &filer_pb.SubscribeMetadataResponse{
			Directory: r.Directory,
			TsNs:      ts,
			EventNotification: &filer_pb.EventNotification{
				NewEntry:      proto.Clone(r.Entry).(*filer_pb.Entry),
				NewParentPath: r.Directory,
			},
		},
	}, nil
}

func (f *csiSSETestFiler) UpdateEntry(_ context.Context, r *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := util.NewFullPath(r.Directory, r.Entry.Name)
	for _, c := range r.GetCondition().GetClauses() {
		if c.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(c.ExpectedEntry, f.entries[p]) {
			return nil, status.Error(codes.FailedPrecondition, "entry changed")
		}
	}
	ts := f.nextTsLocked()
	stored := proto.Clone(r.Entry).(*filer_pb.Entry)
	stored.CommitTsNs = ts
	f.entries[p] = stored
	if f.afterUpdate != nil {
		f.mu.Unlock()
		f.afterUpdate()
		f.mu.Lock()
	}
	return &filer_pb.UpdateEntryResponse{
		LogTsNs: ts,
		MetadataEvent: &filer_pb.SubscribeMetadataResponse{
			Directory: r.Directory,
			TsNs:      ts,
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      &filer_pb.Entry{Name: r.Entry.Name},
				NewEntry:      proto.Clone(stored).(*filer_pb.Entry),
				NewParentPath: r.Directory,
			},
		},
	}, nil
}

func (f *csiSSETestFiler) LookupDirectoryEntry(_ context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.beforeLookup != nil {
		f.beforeLookup()
	}
	if f.afterLookup != nil {
		defer f.afterLookup()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failLookup.Load() {
		return nil, status.Error(codes.Internal, "injected refresh failure")
	}
	stored := f.entries[util.NewFullPath(r.Directory, r.Name)]
	if stored == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	if f.replaceOnLookup.Swap(false) {
		stored.CommitTsNs = f.nextTsLocked()
		stored.Content = []byte("peer")
		stored.Attributes.FileSize = 4
	}
	return &filer_pb.LookupDirectoryEntryResponse{
		Entry:   proto.Clone(stored).(*filer_pb.Entry),
		LogTsNs: f.logTs,
	}, nil
}

func (f *csiSSETestFiler) DeleteEntry(_ context.Context, r *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes++
	p := util.NewFullPath(r.Directory, r.Name)
	delete(f.entries, p)
	ts := f.nextTsLocked()
	return &filer_pb.DeleteEntryResponse{
		MetadataEvent: &filer_pb.SubscribeMetadataResponse{
			Directory: r.Directory,
			TsNs:      ts,
			EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: r.Name},
			},
		},
	}, nil
}

func (f *csiSSETestFiler) ObjectTransaction(_ context.Context, r *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.refuseRollback.Load() {
		return nil, status.Error(codes.PermissionDenied, "conditional delete denied")
	}
	if len(r.Mutations) != 1 || len(r.GetCondition().GetClauses()) != 1 {
		return nil, status.Error(codes.InvalidArgument, "expected a guarded delete")
	}
	m, c := r.Mutations[0], r.Condition.Clauses[0]
	p := util.NewFullPath(m.Directory, m.Name)
	if m.Type != filer_pb.ObjectMutation_DELETE || r.LockKey != string(p) ||
		r.RouteKey != s3_constants.ObjectWriteRouteKeyPrefix+string(p) || c.Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		return nil, status.Error(codes.InvalidArgument, "incorrect delete guard or lock")
	}
	if f.beforeRollback != nil {
		f.beforeRollback(f.entries[p])
	}
	if !proto.Equal(f.entries[p], c.ExpectedEntry) {
		return &filer_pb.ObjectTransactionResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	delete(f.entries, p)
	f.deletes++
	return &filer_pb.ObjectTransactionResponse{LogTsNs: f.nextTsLocked()}, nil
}

func (f *csiSSETestFiler) stored(p util.FullPath) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e := f.entries[p]; e != nil {
		return proto.Clone(e).(*filer_pb.Entry)
	}
	return nil
}

func (f *csiSSETestFiler) put(p util.FullPath, e *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextTsLocked()
	f.entries[p] = proto.Clone(e).(*filer_pb.Entry)
}

type encryptedFakeObject struct {
	ciphertext []byte
	iv         []byte
	etag       string
}

type fakeSSES3Gateway struct {
	server      *httptest.Server
	key         []byte
	mu          sync.Mutex
	objects     map[string]encryptedFakeObject
	failPUT     int
	failCode    string
	onRefusal   func()
	loseReply   atomic.Bool
	dropReply   atomic.Bool
	cutBody     atomic.Bool
	delayCommit atomic.Bool
	commitLater func()
	failRefresh atomic.Bool
	block       chan struct{}
	blockKey    string
	blockHit    chan struct{}
	calls       atomic.Int32
	getCalls    atomic.Int32
	getBytes    atomic.Int64
	chunkID     atomic.Uint64
	denyGET     atomic.Bool
	requireFull atomic.Bool
	postCalls   atomic.Int32
	postBytes   atomic.Int64
}

// splitUpload models a 64 KiB initial layout and a gateway that writes
// each replacement in chunks up to 4 MiB. Retained chunks keep their IDs.
func (g *fakeSSES3Gateway) splitUpload(base []*filer_pb.FileChunk, ranges mount_write.Ranges, size int64) []*filer_pb.FileChunk {
	split := int64(4 << 20)
	if len(ranges) == 0 {
		base = nil
		ranges = mount_write.Ranges{{Start: 0, End: size}}
		split = sseStagePageSize
	}
	var chunks []*filer_pb.FileChunk
	for _, r := range ranges {
		for len(base) > 0 && base[0].Offset < r.Start {
			chunks = append(chunks, base[0])
			base = base[1:]
		}
		for len(base) > 0 && base[0].Offset < r.End {
			base = base[1:]
		}
		for off := r.Start; off < r.End; off += split {
			chunks = append(chunks, &filer_pb.FileChunk{
				FileId: fmt.Sprintf("1,%x00000001", g.chunkID.Add(1)), Offset: off,
				Size:    uint64(min(split, r.End-off)),
				SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("wrapped"),
			})
		}
	}
	return append(chunks, base...)
}

func (g *fakeSSES3Gateway) cryptCTR(iv, src []byte) []byte {
	block, err := aes.NewCipher(g.key)
	if err != nil {
		panic(err)
	}
	dst := make([]byte, len(src))
	cipher.NewCTR(block, iv).XORKeyStream(dst, src)
	return dst
}

func (g *fakeSSES3Gateway) decrypted(key string) ([]byte, bool) {
	g.mu.Lock()
	obj, ok := g.objects[key]
	g.mu.Unlock()
	if !ok {
		return nil, false
	}
	return g.cryptCTR(obj.iv, obj.ciphertext), true
}

func (g *fakeSSES3Gateway) ciphertext(key string) []byte {
	g.mu.Lock()
	obj := g.objects[key]
	g.mu.Unlock()
	return bytes.Clone(obj.ciphertext)
}

func newFakeSSES3Gateway(t *testing.T, fakeFiler *csiSSETestFiler, bucketsPath string) *fakeSSES3Gateway {
	t.Helper()
	aesKey := make([]byte, 32)
	for i := range aesKey {
		aesKey[i] = byte(i + 1)
	}
	g := &fakeSSES3Gateway{
		key:     aesKey,
		objects: map[string]encryptedFakeObject{},
	}
	g.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.calls.Add(1)
		key := r.URL.Path // "/bucket/prefix/name"
		if g.block != nil && (g.blockKey == "" || g.blockKey == key) {
			if g.blockHit != nil {
				select {
				case g.blockHit <- struct{}{}:
				default:
				}
			}
			select {
			case <-g.block:
			case <-r.Context().Done():
				return
			}
		}
		filerPath := util.FullPath(bucketsPath + key)
		switch r.Method {
		case http.MethodGet:
			g.getCalls.Add(1)
			if g.denyGET.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			g.mu.Lock()
			obj, ok := g.objects[key]
			g.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if im := r.Header.Get("If-Match"); im != "" && im != obj.etag {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			plain := g.cryptCTR(obj.iv, obj.ciphertext)
			w.Header().Set("ETag", obj.etag)
			w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
			if rg := r.Header.Get("Range"); rg != "" {
				var start, end int
				if _, err := fmt.Sscanf(rg, "bytes=%d-%d", &start, &end); err == nil {
					if start < 0 || start >= len(plain) {
						w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
						return
					}
					if end >= len(plain) {
						end = len(plain) - 1
					}
					slice := plain[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(plain)))
					w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					// Count before writing: the client can read the whole body
					// before Write returns.
					g.getBytes.Add(int64(len(slice)))
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(plain)))
			w.WriteHeader(http.StatusOK)
			g.getBytes.Add(int64(len(plain)))
			_, _ = w.Write(plain)
		case http.MethodPost:
			g.postCalls.Add(1)
			g.mu.Lock()
			failStatus, failCode := g.failPUT, g.failCode
			g.mu.Unlock()
			if failStatus != 0 {
				if failCode == "" && failStatus == http.StatusForbidden {
					failCode = "AccessDenied"
				}
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(failStatus)
				if failCode != "" {
					_, _ = w.Write([]byte(`<Error><Code>` + failCode + `</Code><Message>rejected</Message></Error>`))
				}
				return
			}
			if g.cutBody.Swap(false) {
				n, err := io.CopyN(io.Discard, r.Body, r.ContentLength/2)
				if err != nil || n == 0 || n == r.ContentLength {
					t.Errorf("interrupt POST at %d/%d: %v", n, r.ContentLength, err)
				}
				g.postBytes.Add(n)
				if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
					conn.Close()
				} else {
					t.Error(err)
				}
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			g.postBytes.Add(int64(len(body)))

			base := fakeFiler.stored(filerPath)
			if base == nil {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			q := r.URL.Query()
			if r.Header.Get("If-Match") != sseCSIBaseETag(base, base.Attributes.FileSize) ||
				q.Get(s3_constants.MountSSES3InodeQuery) != strconv.FormatUint(base.Attributes.Inode, 10) ||
				q.Get(s3_constants.MountSSES3RevisionQuery) != strconv.FormatInt(base.CommitTsNs, 10) {
				if g.onRefusal != nil {
					g.onRefusal()
				}
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code></Error>`))
				return
			}
			// Count only bytes received over HTTP. Apply the transmitted ranges
			// to the last stored plaintext independently of the mount's stage.
			wire := q.Get(s3_constants.MountSSES3RangesQuery)
			var rs mount_write.Ranges
			if wire != "" && wire != s3_constants.MountSSES3Full {
				if g.requireFull.Load() {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte("<Error><Code>MountFullUploadRequired</Code></Error>"))
					return
				}
				rs = mount_write.Parse(wire, int64(len(body)), base)
				old, ok := g.decrypted(key)
				if !ok || rs == nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				data := make([]byte, max(int64(len(old)), rs[len(rs)-1].End))
				copy(data, old)
				for _, r := range rs {
					n := copy(data[r.Start:r.End], body)
					body = body[n:]
				}
				body = data
			}
			next := proto.Clone(base).(*filer_pb.Entry)
			next.CommitTsNs++
			if next.Attributes == nil {
				next.Attributes = &filer_pb.FuseAttributes{}
			}
			next.Content = nil
			next.Chunks = nil
			if len(body) > 0 {
				next.Chunks = []*filer_pb.FileChunk{{
					FileId:  "1,01",
					Offset:  0,
					Size:    uint64(len(body)),
					SseType: filer_pb.SSEType_SSE_S3,
				}}
			}
			next.Attributes.FileSize = uint64(len(body))
			next.Attributes.FileMode &^= 0o6000
			next.Attributes.Mtime = time.Now().Unix()
			next.Attributes.Ctime = next.Attributes.Mtime
			if stamp := q.Get(s3_constants.MountSSES3MtimeQuery); stamp != "" {
				mt, err := time.Parse(time.RFC3339Nano, stamp)
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				next.Attributes.Mtime, next.Attributes.MtimeNs = mt.Unix(), int32(mt.Nanosecond())
			}
			if next.Extended == nil {
				next.Extended = map[string][]byte{}
			}
			next.Extended[s3_constants.AmzServerSideEncryption] = []byte(s3_constants.SSEAlgorithmAES256)
			next.Extended[s3_constants.MountSSES3UploadKey] = []byte(q.Get(s3_constants.MountSSES3UploadQuery))
			if wire != "" {
				next.Chunks = g.splitUpload(base.Chunks, rs, int64(len(body)))
				next.Extended[s3_constants.MountSSES3LayoutKey] = mount_write.Layout(q.Get(s3_constants.MountSSES3CollectionQuery), next.Chunks)
			}
			var etag string
			if rs != nil {
				next.Attributes.Md5 = nil
				etag = fmt.Sprintf("%s-%d", next.Extended[s3_constants.MountSSES3LayoutKey], len(next.Chunks))
			} else {
				sum := md5.Sum(body)
				next.Attributes.Md5 = sum[:]
				etag = hex.EncodeToString(sum[:])
			}
			next.Extended[s3_constants.ExtETagKey] = []byte(etag)
			quotedETag := `"` + etag + `"`
			iv := make([]byte, aes.BlockSize)
			if _, err := rand.Read(iv); err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			encrypted := g.cryptCTR(iv, body)
			commit := func() {
				fakeFiler.put(filerPath, next)
				g.mu.Lock()
				g.objects[key] = encryptedFakeObject{ciphertext: encrypted, iv: iv, etag: quotedETag}
				g.mu.Unlock()
			}
			if g.delayCommit.Swap(false) {
				g.mu.Lock()
				g.commitLater = commit
				g.mu.Unlock()
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			commit()
			if g.failRefresh.Swap(false) {
				fakeFiler.failLookup.Store(true)
			}

			if g.dropReply.Swap(false) {
				if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
					conn.Close()
				}
				return
			}
			if g.loseReply.Swap(false) {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.Header().Set("ETag", quotedETag)
			w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(g.server.Close)
	return g
}

func newCSISSES3TestMount(t *testing.T) (*WFS, *csiSSETestFiler, *fakeSSES3Gateway) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")

	wfs, _ := newCreateTestWFS(t)
	const mountRoot = "/buckets/b/pvc1"
	wfs.option.FilerMountRootPath = mountRoot
	wfs.option.Collection = "tenant-pvc1"
	wfs.option.SSES3CSIWrite = true
	wfs.option.EagerFilerCreate = true
	wfs.option.DefaultPermissions = true
	wfs.inodeToPath = NewInodeToPath(util.FullPath(mountRoot), 0)
	wfs.inodeToPath.MarkChildrenCached(util.FullPath(mountRoot))

	fakeFiler := newCSISSETestFiler()
	startFakeFiler(t, wfs, fakeFiler)

	gw := newFakeSSES3Gateway(t, fakeFiler, "/buckets")
	reader, err := NewSSES3ReaderForMount(context.Background(), "/buckets", mountRoot, gw.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	reader.cfg.HTTPClient = gw.server.Client()
	wfs.option.SSES3Reader = reader

	return wfs, fakeFiler, gw
}

func TestCSISSES3WriteUpdatesMetaCache(t *testing.T) {
	wfs, _, _ := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "hello.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v, want OK", code)
	}
	payload := []byte("hello encrypted world")
	n, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
		Size:     uint32(len(payload)),
	}, payload)
	if code != fuse.OK || int(n) != len(payload) {
		t.Fatalf("Write = (%d, %v), want (%d, OK)", n, code, len(payload))
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})

	// Immediately after Release, metaCache must already hold the written size
	// and SSE-S3 ETag without waiting for an async filer subscription event.
	entry, _, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/buckets/b/pvc1/hello.txt"))
	if err != nil || entry == nil {
		t.Fatalf("metaCache.FindEntry = (%v, %v)", entry, err)
	}
	if entry.FileSize != uint64(len(payload)) {
		t.Fatalf("metaCache FileSize = %d, want %d", entry.FileSize, len(payload))
	}
	sum := md5.Sum(payload)
	wantETag := hex.EncodeToString(sum[:])
	if got := string(entry.Extended[s3_constants.ExtETagKey]); got != wantETag {
		t.Fatalf("metaCache ETag = %q, want %q", got, wantETag)
	}
}

// Every open of the mount is direct, so the kernel does not sync a write that
// asks for it: Write stores it before replying.
func TestCSISSES3SynchronousWriteIsStored(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "sync.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v, want OK", code)
	}
	write := func(flags uint32, offset int, payload string) {
		t.Helper()
		in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh,
			Flags: flags, Offset: uint64(offset), Size: uint32(len(payload))}
		if n, code := wfs.Write(nil, in, []byte(payload)); code != fuse.OK || int(n) != len(payload) {
			t.Fatalf("Write = (%d, %v), want (%d, OK)", n, code, len(payload))
		}
	}
	write(syscall.O_RDWR, 0, "buffered ")
	if got, _ := gw.decrypted("/b/pvc1/sync.txt"); len(got) != 0 {
		t.Fatalf("a write without O_SYNC stored %q", got)
	}
	write(syscall.O_RDWR|syscall.O_SYNC, len("buffered "), "synced")
	if got, ok := gw.decrypted("/b/pvc1/sync.txt"); !ok || string(got) != "buffered synced" {
		t.Fatalf("stored %q (%v) before the reply, want %q", got, ok, "buffered synced")
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

func TestCSISSES3CreateRollbackOnGatewayFailure(t *testing.T) {
	wfs, fakeFiler, gw := newCSISSES3TestMount(t)
	gw.mu.Lock()
	gw.failPUT = http.StatusForbidden
	gw.mu.Unlock()

	var createOut fuse.CreateOut
	code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "ghost.txt", &createOut)
	if code != fuse.EACCES {
		t.Fatalf("Create = %v, want EACCES", code)
	}
	if stored := fakeFiler.stored(util.FullPath("/buckets/b/pvc1/ghost.txt")); stored != nil {
		t.Fatalf("unencrypted placeholder leaked on filer after failed Create: %+v", stored)
	}
	if cached, _, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/buckets/b/pvc1/ghost.txt")); err == nil && cached != nil {
		t.Fatalf("placeholder leaked in metaCache after failed Create: %+v", cached)
	}

	// Once gateway access is restored, O_CREAT|O_EXCL must succeed instead of EEXIST.
	gw.mu.Lock()
	gw.failPUT = 0
	gw.mu.Unlock()
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "ghost.txt", &createOut); code != fuse.OK {
		t.Fatalf("retry Create O_EXCL = %v, want OK", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

func TestCSISSES3FailedCreatePreservesReplacement(t *testing.T) {
	wfs, filer, gateway := newCSISSES3TestMount(t)
	gateway.failPUT = http.StatusForbidden
	// A second create at the same name can have identical Unix metadata.
	filer.beforeRollback = func(current *filer_pb.Entry) { current.CommitTsNs++ }
	var out fuse.CreateOut
	code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY), "peer", &out)
	if code != fuse.EACCES || filer.stored("/buckets/b/pvc1/peer") == nil || filer.deletes != 0 {
		t.Fatalf("failed Create = %v, deletes = %d; replacement must survive", code, filer.deletes)
	}
}

// A parent rename must not move the placeholder before the create publishes
// or rolls it back.
func TestCSISSES3CreateWaitsForParentRename(t *testing.T) {
	wfs, filer, _ := newCSISSES3TestMount(t)
	unlock := wfs.lockDirRename("/buckets/b/pvc1")
	var out fuse.CreateOut
	created := make(chan fuse.Status, 1)
	go func() { created <- wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "moved.txt", &out) }()
	if !stillWaiting(created) {
		t.Fatal("the create ran while a rename held its directory")
	}
	if filer.stored("/buckets/b/pvc1/moved.txt") != nil {
		t.Fatal("the placeholder was created while a rename held its directory")
	}
	unlock()
	if st := waitStatus(t, "Create", created); st != fuse.OK {
		t.Fatalf("Create = %v, want OK", st)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
}

func TestCSISSEUnlinkedWriteSkipsCreateLock(t *testing.T) {
	w, _, _, _, in := newSSEHandle(t)
	if code := w.Unlink(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "stage"); code != fuse.OK {
		t.Fatalf("Unlink = %v", code)
	}
	// A create of the name holds this while it waits for the old handle's DLM.
	_, unlock, code := w.lockCreateDir(1, "stage")
	if code != fuse.OK {
		t.Fatal(code)
	}
	defer unlock()
	written := make(chan fuse.Status, 1)
	go func() { _, st := w.Write(nil, &in, []byte("abc")); written <- st }()
	if st := waitStatus(t, "Write", written); st != fuse.Status(syscall.ESTALE) {
		t.Fatalf("Write on the unlinked handle = %v, want ESTALE", st)
	}
}

func TestCSISSEUnlinkGivesUpNameLease(t *testing.T) {
	w, _, _, fh, _ := newSSEHandle(t)
	// A create of the name waits for this lease while holding the path lock
	// a write that passed its unlinked check before the unlink waits for.
	fh.dlmLock.Store(cluster.NewLockClient(w.option.GrpcDialOption, w.option.FilerAddresses[0]).
		StartLongLivedLock(string(fh.FullPath()), "old handle", nil, time.Second))
	if code := w.Unlink(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "stage"); code != fuse.OK {
		t.Fatalf("Unlink = %v", code)
	}
	if fh.dlmLock.Load() != nil {
		t.Fatal("the unlinked handle kept the name's lease")
	}
}

func TestCSISSES3WriteHonorsOAppend(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY|syscall.O_APPEND), "log.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
		Flags:    syscall.O_APPEND,
	}, []byte("first\n")); code != fuse.OK {
		t.Fatalf("first Write = %v", code)
	}
	// Simulate a stale kernel offset (0) with O_APPEND set; it must append at
	// the authoritative filer size rather than overwriting "first\n".
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
		Flags:    syscall.O_APPEND,
	}, []byte("second\n")); code != fuse.OK {
		t.Fatalf("second O_APPEND Write = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})

	raw, ok := gw.decrypted("/b/pvc1/log.txt")
	if !ok || string(raw) != "first\nsecond\n" {
		t.Fatalf("appended content = %q (ok=%v), want %q", string(raw), ok, "first\nsecond\n")
	}
}

func TestCSISSES3OpenRejectsSSEKMSAndSSECBeforeTruncate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sseType filer_pb.SSEType
		ext     map[string][]byte
	}{
		{"SSE-KMS", filer_pb.SSEType_SSE_KMS, map[string][]byte{s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmKMS)}},
		{"SSE-C", filer_pb.SSEType_SSE_C, map[string][]byte{s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte(s3_constants.SSEAlgorithmAES256)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fakeFiler, gw := newCSISSES3TestMount(t)
			p := util.FullPath("/buckets/b/pvc1/secret.bin")
			entry := &filer_pb.Entry{
				Name: "secret.bin",
				Attributes: &filer_pb.FuseAttributes{
					FileMode: uint32(syscall.S_IFREG | 0o644),
					FileSize: 10,
					Inode:    901,
					Crtime:   10,
					Mtime:    10,
					Uid:      123,
					Gid:      456,
				},
				Chunks:   []*filer_pb.FileChunk{{FileId: "2,01", Offset: 0, Size: 10, SseType: tc.sseType}},
				Extended: tc.ext,
			}
			fakeFiler.put(p, entry)
			inode := wfs.inodeToPath.Lookup(p, entry.Attributes.Crtime, false, false, entry.Attributes.Inode, true)

			var openOut fuse.OpenOut
			status := wfs.Open(nil, &fuse.OpenIn{
				InHeader: fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
				Flags:    syscall.O_WRONLY | syscall.O_TRUNC,
			}, &openOut)
			if status != fuse.ENOTSUP {
				t.Fatalf("Open(O_WRONLY|O_TRUNC) on %s = %v, want ENOTSUP", tc.name, status)
			}
			if gw.calls.Load() != 0 {
				t.Fatalf("gateway was called %d times for %s object", gw.calls.Load(), tc.name)
			}

			var createOut fuse.CreateOut
			status = wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY|syscall.O_TRUNC), "secret.bin", &createOut)
			if status != fuse.ENOTSUP {
				t.Fatalf("Create(O_WRONLY|O_TRUNC) on %s = %v, want ENOTSUP", tc.name, status)
			}
			if gw.calls.Load() != 0 {
				t.Fatalf("gateway was called %d times for %s object on Create", gw.calls.Load(), tc.name)
			}
		})
	}
}

func TestCSISSES3SetAttrTruncateModeMtimeAndCancel(t *testing.T) {
	wfs, fakeFiler, gw := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "attr.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}, []byte("0123456789")); code != fuse.OK {
		t.Fatalf("Write = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})

	// Simulate kernel sending FATTR_SIZE | FATTR_MODE (e.g. killpriv clearing SUID/SGID)
	// alongside FATTR_MTIME.
	wantMtime := uint64(1700000123)
	var attrOut fuse.AttrOut
	code := wfs.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Valid:    fuse.FATTR_SIZE | fuse.FATTR_MODE | fuse.FATTR_MTIME,
			Size:     4,
			Mode:     0o640,
			Mtime:    wantMtime,
		},
	}, &attrOut)
	if code != fuse.OK {
		t.Fatalf("SetAttr(SIZE|MODE|MTIME) = %v, want OK", code)
	}
	if attrOut.Size != 4 || attrOut.Mode&0o7777 != 0o640 || attrOut.Mtime != wantMtime {
		t.Fatalf("SetAttr out = size:%d mode:%o mtime:%d", attrOut.Size, attrOut.Mode&0o7777, attrOut.Mtime)
	}
	if stored := fakeFiler.stored(util.FullPath("/buckets/b/pvc1/attr.txt")); stored.GetAttributes().GetFileSize() != 4 ||
		stored.GetAttributes().GetFileMode()&0o7777 != 0o640 || stored.GetAttributes().GetMtime() != int64(wantMtime) {
		t.Fatalf("stored entry after SetAttr = %+v", stored.GetAttributes())
	}

	// Verify FUSE cancel channel interrupts resizeCSIEncryptedFile.
	endInterrupted(t, 0)
	gw.block = make(chan struct{})
	defer close(gw.block)
	cancel := make(chan struct{})
	close(cancel)
	code = wfs.SetAttr(cancel, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Valid:    fuse.FATTR_SIZE,
			Size:     2,
		},
	}, &attrOut)
	if code != fuse.EINTR {
		t.Fatalf("cancelled SetAttr = %v, want EINTR", code)
	}
}

// A peer renames the file between a truncate by path and the resize's locks:
// the renamed file keeps its content.
func TestCSISSES3TruncateOfALostName(t *testing.T) {
	wfs, fakeFiler, gw := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "tmp", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	defer wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}, []byte("0123456789")); code != fuse.OK {
		t.Fatalf("Write = %v", code)
	}
	if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh}); code != fuse.OK {
		t.Fatalf("Flush = %v", code)
	}

	const tmp, final = util.FullPath("/buckets/b/pvc1/tmp"), util.FullPath("/buckets/b/pvc1/final")
	moved := fakeFiler.stored(tmp)
	moved.Name = "final"
	fakeFiler.put(final, moved)
	fakeFiler.mu.Lock()
	delete(fakeFiler.entries, tmp)
	fakeFiler.mu.Unlock()
	gw.mu.Lock()
	gw.objects["/b/pvc1/final"] = gw.objects["/b/pvc1/tmp"]
	delete(gw.objects, "/b/pvc1/tmp")
	gw.mu.Unlock()
	wfs.inodeToPath.MovePath(tmp, final, createOut.NodeId)

	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Valid:    fuse.FATTR_SIZE,
	}}
	if code := wfs.setAttr(nil, in, &fuse.AttrOut{}, tmp); code != nameLost {
		t.Fatalf("truncate of tmp = %v, want %v", code, nameLost)
	}
	if size := fakeFiler.stored(final).GetAttributes().GetFileSize(); size != 10 {
		t.Fatalf("final has size %d, want 10", size)
	}
}

// A peer renames the file after a truncate by path published its resize: the
// mode change of the same call still goes to the renamed file.
func TestCSISSES3TruncateAndChmodOfANameLostAfterTheResize(t *testing.T) {
	wfs, fakeFiler, gw := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "tmp", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}, []byte("0123456789")); code != fuse.OK {
		t.Fatalf("Write = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})

	const tmp, final = util.FullPath("/buckets/b/pvc1/tmp"), util.FullPath("/buckets/b/pvc1/final")
	fakeFiler.afterLookup = func() {
		if fakeFiler.stored(tmp).GetAttributes().GetFileSize() != 4 {
			return
		}
		fakeFiler.afterLookup = nil
		moved := fakeFiler.stored(tmp)
		moved.Name = "final"
		fakeFiler.put(final, moved)
		fakeFiler.mu.Lock()
		delete(fakeFiler.entries, tmp)
		fakeFiler.mu.Unlock()
		gw.mu.Lock()
		gw.objects["/b/pvc1/final"] = gw.objects["/b/pvc1/tmp"]
		delete(gw.objects, "/b/pvc1/tmp")
		gw.mu.Unlock()
		wfs.inodeToPath.MovePath(tmp, final, createOut.NodeId)
	}

	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Valid:    fuse.FATTR_SIZE | fuse.FATTR_MODE,
		Size:     4,
		Mode:     0o640,
	}}
	if code := wfs.setAttr(nil, in, &fuse.AttrOut{}, tmp); code != fuse.OK {
		t.Fatalf("truncate and chmod of tmp = %v, want OK", code)
	}
	if fakeFiler.afterLookup != nil {
		t.Fatal("the rename came before the resize was accepted")
	}
	if attrs := fakeFiler.stored(final).GetAttributes(); attrs.GetFileSize() != 4 || attrs.GetFileMode()&0o7777 != 0o640 {
		t.Fatalf("final = size:%d mode:%o, want size:4 mode:640", attrs.GetFileSize(), attrs.GetFileMode()&0o7777)
	}
}

// A peer's chmod can reach the filer before its event reaches this handle.
// The resize publishes on the filer's entry, so the requested mode has to be
// compared with what the publication left, not with the stale handle entry.
func TestCSISSES3TruncateAppliesModeAfterPeerChmod(t *testing.T) {
	wfs, fakeFiler, _ := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "peer.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}, []byte("0123456789")); code != fuse.OK {
		t.Fatalf("Write = %v", code)
	}
	if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh}); code != fuse.OK {
		t.Fatalf("Flush = %v", code)
	}

	const path = util.FullPath("/buckets/b/pvc1/peer.txt")
	requested := fakeFiler.stored(path).GetAttributes().GetFileMode() & 0o7777
	peer := fakeFiler.stored(path)
	peer.Attributes.FileMode = peer.Attributes.FileMode&^0o7777 | 0o600
	peer.CommitTsNs++
	fakeFiler.put(path, peer)

	var attrOut fuse.AttrOut
	code := wfs.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Valid:    fuse.FATTR_SIZE | fuse.FATTR_MODE | fuse.FATTR_FH,
			Fh:       createOut.Fh,
			Size:     4,
			Mode:     requested,
		},
	}, &attrOut)
	if code != fuse.OK {
		t.Fatalf("SetAttr(SIZE|MODE) = %v, want OK", code)
	}
	if attrOut.Mode&0o7777 != requested {
		t.Fatalf("SetAttr out mode = %o, want %o", attrOut.Mode&0o7777, requested)
	}
	if stored := fakeFiler.stored(path); stored.GetAttributes().GetFileSize() != 4 || stored.GetAttributes().GetFileMode()&0o7777 != requested {
		t.Fatalf("stored after SetAttr = size:%d mode:%o, want size:4 mode:%o",
			stored.GetAttributes().GetFileSize(), stored.GetAttributes().GetFileMode()&0o7777, requested)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

// ftruncate and a non-atomic O_TRUNC send the size with FATTR_MTIME_NOW. The
// publication stamps the time, so nothing is left for the attribute path,
// whose quota check would fail a truncate that was already published.
func TestCSISSES3TruncateWithMtimeNowOverQuota(t *testing.T) {
	wfs, fakeFiler, _ := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "trunc.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}, []byte("0123456789")); code != fuse.OK {
		t.Fatalf("Write = %v", code)
	}
	if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh}); code != fuse.OK {
		t.Fatalf("Flush = %v", code)
	}

	wfs.atimeMap = make(map[uint64]time.Time)
	atime := time.Unix(1_000_000_000, 7)
	wfs.setAtime(createOut.NodeId, atime)
	wfs.option.Quota = 1
	wfs.IsOverQuota = true
	var attrOut fuse.AttrOut
	code := wfs.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Valid:    fuse.FATTR_SIZE | fuse.FATTR_MTIME | fuse.FATTR_MTIME_NOW | fuse.FATTR_FH,
			Fh:       createOut.Fh,
		},
	}, &attrOut)
	if code != fuse.OK {
		t.Fatalf("SetAttr(SIZE|MTIME_NOW) over quota = %v, want OK", code)
	}
	if attrOut.Size != 0 {
		t.Fatalf("SetAttr out size = %d, want 0", attrOut.Size)
	}
	if attrOut.Atime != uint64(atime.Unix()) || attrOut.Atimensec != uint32(atime.Nanosecond()) {
		t.Fatalf("SetAttr out atime = %d.%d, want the stored %d.%d", attrOut.Atime, attrOut.Atimensec, atime.Unix(), atime.Nanosecond())
	}
	if stored := fakeFiler.stored(util.FullPath("/buckets/b/pvc1/trunc.txt")); stored.GetAttributes().GetFileSize() != 0 {
		t.Fatalf("stored size after truncate = %d, want 0", stored.GetAttributes().GetFileSize())
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

func TestCSISSES3SingleUploadLimit(t *testing.T) {
	wfs, _, _ := newCSISSES3TestMount(t)
	var out fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY), "large", &out); code != fuse.OK {
		t.Fatal(code)
	}
	fh := wfs.GetHandle(FileHandleId(out.Fh))
	defer wfs.ReleaseHandle(FileHandleId(out.Fh))
	if code := wfs.stageCSIEncryptedWrite(t.Context(), fh, maxCSIEncryptedFileBytes, []byte{0}, false); code != fuse.Status(syscall.EFBIG) {
		t.Fatalf("write past single-upload limit: %v", code)
	}
	if code := wfs.resizeCSIEncryptedFile(t.Context(), fh, maxCSIEncryptedFileBytes+1); code != fuse.Status(syscall.EFBIG) {
		t.Fatalf("truncate past single-upload limit: %v", code)
	}
	if fh.hasDirtySSEStage() {
		t.Fatal("rejected writes left a dirty stage")
	}
}

func TestCSISSES3QuotaPublishedDuringRefresh(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	if !wfs.reserveSSEQuota(3 << 20) {
		t.Fatal("initial reservation failed")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.checkQuotaOnce()
	}()
	waitUntil(t, "statistics snapshot", func() bool { return f.calls.Load() > 0 })
	wfs.settleSSEQuota(3<<20, 3<<20)
	close(f.release)
	<-done
	if wfs.reserveSSEQuota(2<<20) || !wfs.reserveSSEQuota(1<<20) {
		t.Fatal("late statistics must leave exactly 1 MiB available")
	}
	wfs.settleSSEQuota(1<<20, 0)
	// A later RPC may still return a cached, pre-publication snapshot.

	wfs.checkQuotaOnce()
	if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
		t.Error("stale sample dropped the charge")
	}

	// A growth sample could be from a different writer. After the
	// heartbeat window expires we must not keep counting the same bytes.
	ageSSEPublished(wfs)
	f.used.Store(3 << 20)
	wfs.fetchStats(make(chan struct{}), wfs.stats.quotaRefresh)
	if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
		t.Error("statfs double charged the write")
	}
	wfs.checkQuotaOnce()
	if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
		t.Error("quota refresh double charged the write")
	}
	f.used.Store(0)
	wfs.checkQuotaOnce()
	if !wfs.reserveSSEQuota(4 << 20) {
		t.Fatal("next refresh did not retire the previous charge")
	}
}

// A statfs response may arrive after a newer quota snapshot has already
// retired local charges. It must not restore the older usage.
func TestCSISSES3QuotaIgnoresEarlierStatfs(t *testing.T) {
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, &statsFiler{total: 1 << 30})
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.stats.quotaRefresh = 1
	wfs.stats.UsedSize = 3 << 20
	wfs.fetchStats(make(chan struct{}), 0)
	if wfs.reserveSSEQuota(2 << 20) {
		t.Fatal("statfs overwrote a more recent quota snapshot")
	}
}

// A quota reply may arrive after a newer statfs snapshot has already retired
// local charges. It must not restore the older usage.
func TestCSISSES3QuotaIgnoresEarlierQuotaReply(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	// This test compares two snapshots against a known zero baseline.
	wfs.replaceStatsLocked(&filer_pb.StatisticsResponse{TotalSize: f.total}, time.Now())
	if !wfs.reserveSSEQuota(3 << 20) {
		t.Fatal("initial reservation failed")
	}
	wfs.settleSSEQuota(3<<20, 3<<20)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.checkQuotaOnce()
	}()
	waitUntil(t, "statistics snapshot", func() bool { return f.calls.Load() > 0 })
	ageSSEPublished(wfs)
	wfs.quotaMu.Lock()
	wfs.stats.Lock()
	wfs.replaceStatsLocked(&filer_pb.StatisticsResponse{TotalSize: 1 << 30, UsedSize: 3 << 20}, time.Now())
	wfs.stats.Unlock()
	wfs.quotaMu.Unlock()
	wfs.AddUncommittedBytes(1)
	close(f.release)
	<-done
	if wfs.GetUncommittedBytes() != 1 {
		t.Fatal("discarded reply reset uncommitted bytes")
	}
	wfs.SubtractUncommittedBytes(1)
	if wfs.reserveSSEQuota(2<<20) || !wfs.reserveSSEQuota(1<<20) {
		t.Fatal("an earlier quota reply restored the older usage")
	}
}

// A quota refresh discards the statfs reply in flight, so it installs every
// field that reply would have.
func TestCSISSES3QuotaRefreshInstallsFileCount(t *testing.T) {
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, &statsFiler{total: 1 << 30, files: 7})
	wfs.option.Quota = 4 << 20
	wfs.checkQuotaOnce()
	if got := wfs.stats.FileCount; got != 7 {
		t.Fatalf("file count after a quota refresh = %d, want 7", got)
	}
}

func ageSSEPublished(wfs *WFS) {
	wfs.quotaMu.Lock()
	defer wfs.quotaMu.Unlock()
	for i := range wfs.ssePublished {
		wfs.ssePublished[i].at = wfs.ssePublished[i].at.Add(-sseStatisticsLag)
	}
}

// Deleting another file can keep the usage from rising across a publication.
func TestCSISSES3QuotaRetiresReflectedChargeWithoutGrowth(t *testing.T) {
	f := &statsFiler{total: 1 << 30}
	f.used.Store(3 << 20)
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	wfs.checkQuotaOnce()
	if !wfs.reserveSSEQuota(1 << 20) {
		t.Fatal("initial reservation failed")
	}
	wfs.settleSSEQuota(1<<20, 1<<20)

	wfs.checkQuotaOnce()
	if !wfs.isOverQuotaAfter(1) {
		t.Fatal("a sample taken right after the publication retired its charge")
	}
	ageSSEPublished(wfs)
	for i := 0; i < 2; i++ {
		wfs.checkQuotaOnce()
		if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
			t.Fatalf("refresh %d: want exactly 1 MiB available", i)
		}
	}
}

// A volume server can heartbeat three pulses late and the master then serves
// that usage from its cache, so a reply that soon after the settle may not
// reflect the publication yet.
func TestCSISSES3QuotaKeepsChargeWithinHeartbeatDelay(t *testing.T) {
	f := &statsFiler{total: 1 << 30}
	f.used.Store(3 << 20)
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	wfs.checkQuotaOnce()
	if !wfs.reserveSSEQuota(1 << 20) {
		t.Fatal("initial reservation failed")
	}
	wfs.settleSSEQuota(1<<20, 1<<20)
	wfs.quotaMu.Lock()
	wfs.ssePublished[0].at = wfs.ssePublished[0].at.Add(-3*constants.VolumePulsePeriod - time.Second)
	wfs.quotaMu.Unlock()
	wfs.checkQuotaOnce()
	if !wfs.isOverQuotaAfter(1) {
		t.Fatal("a reply within the heartbeat delay retired the charge")
	}
}

// A reply can already count a write that settled while it was in flight.
func TestCSISSES3QuotaRetiresChargeSettledDuringRefresh(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, f)
	wfs.option.Quota = 4 << 20
	wfs.option.SSES3CSIWrite = true
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	if !wfs.reserveSSEQuota(3 << 20) {
		t.Fatal("initial reservation failed")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		wfs.checkQuotaOnce()
	}()
	waitUntil(t, "statistics snapshot", func() bool { return f.calls.Load() > 0 })
	wfs.settleSSEQuota(3<<20, 3<<20)
	f.used.Store(3 << 20)
	close(f.release)
	<-done

	ageSSEPublished(wfs)
	for i := 0; i < 2; i++ {
		wfs.checkQuotaOnce()
		if wfs.isOverQuotaAfter(1<<20) || !wfs.isOverQuotaAfter(1<<20+1) {
			t.Fatalf("refresh %d: want exactly 1 MiB available", i)
		}
	}
}

func TestCSISSES3QuotaFirstSampleIsNotGrowth(t *testing.T) {
	f := &statsFiler{total: 1 << 30}
	f.used.Store(2 << 20)
	w := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, w, f)
	w.option.Quota = 4 << 20
	w.option.SSES3CSIWrite = true
	w.ResetUncommittedBytes()
	t.Cleanup(w.ResetUncommittedBytes)
	if !w.reserveSSEQuota(1 << 20) {
		t.Fatal("first reservation")
	}
	w.settleSSEQuota(1<<20, 1<<20)
	w.checkQuotaOnce()
	if f.calls.Load() != 1 || w.stats.UsedSize != 2<<20 {
		t.Fatal("first reply not installed")
	}
	if w.reserveSSEQuota(2<<20) || w.isOverQuotaAfter(1<<20) {
		t.Fatal("expected exactly 1 MiB free after the stale baseline")
	}
	f.used.Store(3 << 20)
	w.checkQuotaOnce()
	if !w.isOverQuotaAfter(1) {
		t.Fatal("another writer's growth retired the local charge")
	}
	ageSSEPublished(w)
	w.checkQuotaOnce()
	if w.isOverQuotaAfter(1<<20) || !w.isOverQuotaAfter(1<<20+1) {
		t.Fatal("a fresh snapshot after the lag window should retire the local charge exactly once")
	}
}
func TestCSISSEStatFsFollowsQuotaPoll(t *testing.T) {
	f := &statsFiler{total: 1 << 30}
	w := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, w, f)
	w.option.Quota = 4 << 20
	w.stats.poll.Lock()
	done := make(chan struct{})
	go w.pollStats(done)
	w.quotaMu.Lock()
	w.installQuotaStats(&filer_pb.StatisticsResponse{TotalSize: f.total, UsedSize: 5 << 20}, time.Now(), 0)
	over := w.IsOverQuota
	w.quotaMu.Unlock()
	f.used.Store(1 << 20)
	w.stats.poll.Unlock()
	<-done
	if !over || w.IsOverQuota || w.stats.UsedSize != 1<<20 || !w.reserveSSEQuota(1<<20) {
		t.Fatal("statfs failed to install the new usage after a deletion")
	}
}

func TestCSISSES3QuotaNewAccountingBasis(t *testing.T) {
	w := newPagingWFS(t, util.FullPath("/"), nil, 0)
	w.option.Quota = 4 << 20
	w.option.LogicalDiskUsage = true
	w.replaceStatsLocked(&filer_pb.StatisticsResponse{TotalSize: 1 << 30, UsedSize: 1 << 20}, time.Now())
	if !w.reserveSSEQuota(1 << 20) {
		t.Fatal("reservation")
	}
	w.settleSSEQuota(1<<20, 1<<20)
	w.replaceStatsLocked(&filer_pb.StatisticsResponse{LogicalTotalSize: 1 << 30, LogicalUsedSize: 2 << 20}, time.Now())
	if w.ssePublishedQuota != 1<<20 {
		t.Fatal("logical baseline retired a physical charge")
	}
}

func TestCSISSES3RejectedResizePreservesWrites(t *testing.T) {
	for _, tc := range []struct {
		name       string
		persist    bool
		size       uint64
		httpStatus int
		want       fuse.Status
	}{
		{"committed shrink", true, 0, http.StatusServiceUnavailable, fuse.EIO},
		{"dirty shrink", false, 17, http.StatusServiceUnavailable, fuse.EIO},
		{"committed refused shrink", true, 0, http.StatusForbidden, fuse.EACCES},
		{"committed refused extend", true, 4096, http.StatusForbidden, fuse.EACCES},
		{"dirty denied", false, 0, http.StatusForbidden, fuse.EACCES},
		{"dirty extend", false, 4096, http.StatusForbidden, fuse.EACCES},
		{"committed extend", true, 4096, http.StatusServiceUnavailable, fuse.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, _, gw := newCSISSES3TestMount(t)
			wfs.option.Quota = 4096
			wfs.ResetUncommittedBytes()
			t.Cleanup(wfs.ResetUncommittedBytes)
			var out fuse.CreateOut
			if status := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "resize", &out); status != fuse.OK {
				t.Fatal(status)
			}
			header := fuse.InHeader{NodeId: out.NodeId}
			data := bytes.Repeat([]byte{0x5a}, 1024)
			if _, status := wfs.Write(nil, &fuse.WriteIn{InHeader: header, Fh: out.Fh, Size: uint32(len(data))}, data); status != fuse.OK {
				t.Fatal(status)
			}
			syncFile := func() {
				t.Helper()
				if status := wfs.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: out.Fh}); status != fuse.OK {
					t.Fatal(status)
				}
			}
			if tc.persist {
				syncFile()
			}
			gw.mu.Lock()
			gw.failPUT = tc.httpStatus
			gw.mu.Unlock()
			var req fuse.SetAttrIn
			req.NodeId, req.Valid, req.Size = out.NodeId, fuse.FATTR_SIZE, tc.size
			status := wfs.SetAttr(nil, &req, &fuse.AttrOut{})
			gw.mu.Lock()
			gw.failPUT = 0
			gw.mu.Unlock()
			if status != tc.want {
				t.Fatalf("resize = %v, want %v", status, tc.want)
			}
			if tc.httpStatus >= 500 {
				// An unconfirmed 5xx is not a rejection. The candidate cannot
				// be retried blindly or release its growth before readback.
				available := uint64(4096 - max(int64(len(data)), int64(tc.size)))
				if wfs.isOverQuotaAfter(available) || !wfs.isOverQuotaAfter(available+1) {
					t.Fatal("lost uncertain reservation")
				}
				if st := wfs.Fsync(nil, &fuse.FsyncIn{InHeader: header, Fh: out.Fh}); st != fuse.EIO {
					t.Fatalf("unresolved fsync = %v", st)
				}
				if tc.persist {
					if got, ok := gw.decrypted("/b/pvc1/resize"); !ok || !bytes.Equal(got, data) {
						t.Fatal("overwrote committed data")
					}
				} else {
					buf := make([]byte, len(data))
					if n, _, err := wfs.GetHandle(FileHandleId(out.Fh)).readFromChunks(buf, 0); err != nil || int(n) != len(data) || !bytes.Equal(buf, data) {
						t.Fatal("lost dirty data")
					}
				}
				wfs.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: out.Fh})
				return
			}
			if wfs.isOverQuotaAfter(3072) || !wfs.isOverQuotaAfter(3073) {
				t.Error("rejected resize changed reserved quota")
			}
			syncFile()
			wfs.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: out.Fh})
			if got, ok := gw.decrypted("/b/pvc1/resize"); !ok || !bytes.Equal(got, data) {
				t.Errorf("fsync after rejected resize stored %d bytes, want original %d", len(got), len(data))
			}
		})
	}
}

func TestCSISSES3DirtyQuotaSurvivesRefresh(t *testing.T) {
	wfs, _, _ := newCSISSES3TestMount(t)
	wfs.option.Quota = 1024
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	start := make(chan struct{})
	results := make(chan bool, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			results <- wfs.reserveSSEQuota(600)
		}()
	}
	close(start)
	if a, b := <-results, <-results; a == b {
		t.Fatal("exactly one reservation should fit")
	}
	wfs.ResetUncommittedBytes()
	if wfs.reserveSSEQuota(425) {
		t.Fatal("Filer statistics refresh released dirty bytes")
	}
	wfs.settleSSEQuota(600, 100)
	if !wfs.reserveSSEQuota(924) || wfs.reserveSSEQuota(1) {
		t.Fatal("published and still-dirty growth must both count")
	}
	wfs.settleSSEQuota(924, 0)
}

func TestCSISSES3Write4xxDoesNotChargeQuota(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)
	wfs.option.Quota = 1024
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY), "quota.txt", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	gw.mu.Lock()
	gw.failPUT = http.StatusForbidden
	gw.mu.Unlock()

	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}, make([]byte, 256)); code != fuse.OK {
		t.Fatalf("staged Write = %v, want OK", code)
	}
	if code := wfs.Flush(nil, &fuse.FlushIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
	}); code != fuse.EACCES {
		t.Fatalf("denied Flush = %v, want EACCES", code)
	}
	if wfs.isOverQuotaAfter(1024) {
		t.Fatal("403 flush left a quota charge")
	}
	if fh, ok := wfs.fhMap.FindFileHandle(createOut.NodeId); !ok || fh.sseStage != nil {
		t.Fatal("rejected stage was retained")
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
}

// Seed an existing object without Create, Write or a dirty handle. A native
// read of the inline bytes would return the right length but wrong content.
func TestCSISSES3ReadExistingObject(t *testing.T) {
	wfs, filer, gw := newCSISSES3TestMount(t)
	const name = "existing.bin"
	const key = "/b/pvc1/" + name
	const path = util.FullPath("/buckets" + key)
	plain := make([]byte, 65536+37)
	rand.Read(plain)
	iv := make([]byte, aes.BlockSize)
	rand.Read(iv)
	ciphertext := gw.cryptCTR(iv, plain)
	sum := md5.Sum(plain)
	etag := hex.EncodeToString(sum[:])
	gw.mu.Lock()
	gw.objects[key] = encryptedFakeObject{ciphertext: ciphertext, iv: iv, etag: `"` + etag + `"`}
	gw.mu.Unlock()
	filer.put(path, &filer_pb.Entry{
		Name: name, Content: bytes.Clone(ciphertext),
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plain)), FileMode: 0o100644, Inode: 901, Crtime: 10},
		Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte("AES256"),
			s3_constants.SeaweedFSSSES3Key:       []byte("test metadata"),
			s3_constants.ExtETagKey:              []byte(etag),
		},
	})
	inode := wfs.inodeToPath.Lookup(path, 10, false, false, 901, true)
	header := fuse.InHeader{NodeId: inode}
	var out fuse.OpenOut
	if status := wfs.Open(nil, &fuse.OpenIn{InHeader: header, Flags: syscall.O_RDONLY}, &out); status != fuse.OK {
		t.Fatal(status)
	}
	defer wfs.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: out.Fh})
	const off = 65536 - 13
	buf := make([]byte, 64)
	result, status := wfs.Read(nil, &fuse.ReadIn{InHeader: header, Fh: out.Fh, Offset: off, Size: uint32(len(buf))}, buf)
	if status != fuse.OK {
		t.Fatal(status)
	}
	defer result.Done()
	got, status := result.Bytes(buf)
	if status != fuse.OK || !bytes.Equal(got, plain[off:]) {
		t.Fatalf("FUSE returned incorrect plaintext at offset %d (length %d, status %v)", off, len(got), status)
	}
	if gw.getCalls.Load() == 0 || gw.postCalls.Load() != 0 {
		t.Fatal("expected a gateway read without any mount writes")
	}
}

func TestCSISSES3FuseUploadDownloadRoundTrip(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)

	readAllViaFUSE := func(nodeId uint64, chunkSize int) []byte {
		t.Helper()
		var openOut fuse.OpenOut
		if status := wfs.Open(nil, &fuse.OpenIn{
			InHeader: fuse.InHeader{NodeId: nodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Flags:    syscall.O_RDONLY,
		}, &openOut); status != fuse.OK {
			t.Fatalf("Open(O_RDONLY) = %v, want OK", status)
		}
		defer wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nodeId}, Fh: openOut.Fh})
		if openOut.OpenFlags&fuse.FOPEN_DIRECT_IO == 0 {
			t.Fatalf("Open(O_RDONLY) OpenFlags = %#x, want FOPEN_DIRECT_IO set", openOut.OpenFlags)
		}
		var out []byte
		buf := make([]byte, chunkSize)
		for offset := uint64(0); ; {
			res, status := wfs.Read(nil, &fuse.ReadIn{
				InHeader: fuse.InHeader{NodeId: nodeId},
				Fh:       openOut.Fh,
				Offset:   offset,
				Size:     uint32(len(buf)),
			}, buf)
			if status != fuse.OK {
				t.Fatalf("Read(offset=%d) = %v, want OK", offset, status)
			}
			got, status := res.Bytes(buf)
			if status != fuse.OK {
				t.Fatalf("ReadResult.Bytes(offset=%d) = %v", offset, status)
			}
			if len(got) == 0 {
				break
			}
			out = append(out, got...)
			offset += uint64(len(got))
		}
		return out
	}

	readRangeViaFUSE := func(nodeId uint64, offset uint64, length int) []byte {
		t.Helper()
		var openOut fuse.OpenOut
		if status := wfs.Open(nil, &fuse.OpenIn{
			InHeader: fuse.InHeader{NodeId: nodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Flags:    syscall.O_RDONLY,
		}, &openOut); status != fuse.OK {
			t.Fatalf("Open(O_RDONLY) = %v", status)
		}
		defer wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: nodeId}, Fh: openOut.Fh})
		buf := make([]byte, length)
		res, status := wfs.Read(nil, &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: nodeId},
			Fh:       openOut.Fh,
			Offset:   offset,
			Size:     uint32(length),
		}, buf)
		if status != fuse.OK {
			t.Fatalf("Read(offset=%d, len=%d) = %v", offset, length, status)
		}
		got, status := res.Bytes(buf)
		if status != fuse.OK {
			t.Fatalf("ReadResult.Bytes = %v", status)
		}
		return bytes.Clone(got)
	}

	// 1. Create and write initial payload, then partial overwrite, append, and sparse write.
	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "roundtrip.bin", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	initial := make([]byte, 8192)
	if _, err := rand.Read(initial); err != nil {
		t.Fatal(err)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
	}, initial); code != fuse.OK {
		t.Fatalf("initial Write = %v", code)
	}
	patch := []byte("PATCHED-MIDDLE-SECTION")
	const patchOffset = 1000
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   patchOffset,
	}, patch); code != fuse.OK {
		t.Fatalf("patch Write = %v", code)
	}
	appended := []byte("--APPENDED-TAIL--")
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   0,
		Flags:    syscall.O_APPEND,
	}, appended); code != fuse.OK {
		t.Fatalf("append Write = %v", code)
	}
	sparse := []byte("AFTER-HOLE")
	sparseOffset := uint64(len(initial) + len(appended) + 512)
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   sparseOffset,
	}, sparse); code != fuse.OK {
		t.Fatalf("sparse Write = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})

	expected := make([]byte, int(sparseOffset)+len(sparse))
	copy(expected, initial)
	copy(expected[patchOffset:], patch)
	copy(expected[len(initial):], appended)
	copy(expected[sparseOffset:], sparse)

	// Confirm the gateway stores AES-256-CTR ciphertext, not plaintext.
	cipherBytes := gw.ciphertext("/b/pvc1/roundtrip.bin")
	if len(cipherBytes) != len(expected) || bytes.Equal(cipherBytes, expected) {
		t.Fatalf("gateway did not store encrypted ciphertext (len=%d, want=%d)", len(cipherBytes), len(expected))
	}

	// Read back full file in 1 KiB FUSE range reads and verify exact bytes.
	if got := readAllViaFUSE(createOut.NodeId, 1024); !bytes.Equal(got, expected) {
		t.Fatalf("full FUSE read mismatch: got %d bytes, want %d", len(got), len(expected))
	}
	// Verify partial range reads across patch, zero hole, tail, and past EOF.
	for _, r := range [][2]int{
		{patchOffset - 16, 64},
		{len(initial) - 10, 600},
		{int(sparseOffset) - 32, 128},
	} {
		end := r[0] + r[1]
		if end > len(expected) {
			end = len(expected)
		}
		want := expected[r[0]:end]
		if got := readRangeViaFUSE(createOut.NodeId, uint64(r[0]), r[1]); !bytes.Equal(got, want) {
			t.Fatalf("FUSE range read [%d,+%d) mismatch: got %d bytes, want %d", r[0], r[1], len(got), len(want))
		}
	}
	if got := readRangeViaFUSE(createOut.NodeId, uint64(len(expected)+10), 64); len(got) != 0 {
		t.Fatalf("past-EOF read returned %d bytes, want 0", len(got))
	}

	// 2. Grow via SetAttr and verify zero-padded tail on FUSE read.
	grownSize := uint64(len(expected) + 256)
	var attrOut fuse.AttrOut
	if code := wfs.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Valid:    fuse.FATTR_SIZE,
			Size:     grownSize,
		},
	}, &attrOut); code != fuse.OK {
		t.Fatalf("SetAttr grow = %v", code)
	}
	grownExpected := make([]byte, int(grownSize))
	copy(grownExpected, expected)
	if got := readAllViaFUSE(createOut.NodeId, 2048); !bytes.Equal(got, grownExpected) {
		t.Fatalf("read after grow mismatch: got %d bytes, want %d", len(got), len(grownExpected))
	}

	// 3. Shrink via SetAttr and verify truncated content on FUSE read.
	const shrunkSize = 1500
	if code := wfs.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
			Valid:    fuse.FATTR_SIZE,
			Size:     shrunkSize,
		},
	}, &attrOut); code != fuse.OK {
		t.Fatalf("SetAttr shrink = %v", code)
	}
	if got := readAllViaFUSE(createOut.NodeId, 2048); !bytes.Equal(got, grownExpected[:shrunkSize]) {
		t.Fatalf("read after shrink mismatch: got %d bytes, want %d", len(got), shrunkSize)
	}

	// 4. Open with O_TRUNC and replace content, then read back.
	var openOut fuse.OpenOut
	if status := wfs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Flags:    syscall.O_RDWR | syscall.O_TRUNC,
	}, &openOut); status != fuse.OK {
		t.Fatalf("Open(O_RDWR|O_TRUNC) = %v", status)
	}
	replacement := []byte("freshly truncated and rewritten encrypted file")
	if _, code := wfs.Write(nil, &fuse.WriteIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       openOut.Fh,
		Offset:   0,
	}, replacement); code != fuse.OK {
		t.Fatalf("replacement Write = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: openOut.Fh})
	if got := readAllViaFUSE(createOut.NodeId, 256); !bytes.Equal(got, replacement) {
		t.Fatalf("read after O_TRUNC replacement = %q, want %q", got, replacement)
	}

	// 5. Truncate to 0 bytes via Open(O_TRUNC) and confirm empty read.
	if status := wfs.Open(nil, &fuse.OpenIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}},
		Flags:    syscall.O_WRONLY | syscall.O_TRUNC,
	}, &openOut); status != fuse.OK {
		t.Fatalf("Open(O_WRONLY|O_TRUNC) = %v", status)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: openOut.Fh})
	if got := readAllViaFUSE(createOut.NodeId, 256); len(got) != 0 {
		t.Fatalf("read after 0-byte O_TRUNC = %d bytes, want 0", len(got))
	}
}

func TestCSISSES3MultiWriteIsLinearON(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)

	var createOut fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "linear.bin", &createOut); code != fuse.OK {
		t.Fatalf("Create = %v", code)
	}
	// Reset counters after Create's initial 0-byte encrypted POST.
	gw.getCalls.Store(0)
	gw.postCalls.Store(0)

	const (
		chunkSize = 4096
		numChunks = 512 // 2 MiB total in 4 KiB writes
		totalSize = chunkSize * numChunks
	)
	payload := make([]byte, totalSize)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < numChunks; i++ {
		off := uint64(i * chunkSize)
		if n, code := wfs.Write(nil, &fuse.WriteIn{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId},
			Fh:       createOut.Fh,
			Offset:   off,
			Size:     chunkSize,
		}, payload[off:off+chunkSize]); code != fuse.OK || n != chunkSize {
			t.Fatalf("Write chunk %d = (%d, %v)", i, n, code)
		}
	}

	// All 512 buffered writes must issue ZERO S3 GETs and ZERO S3 POSTs.
	if gets, posts := gw.getCalls.Load(), gw.postCalls.Load(); gets != 0 || posts != 0 {
		t.Fatalf("during 512 staged writes: gets=%d posts=%d, want 0/0", gets, posts)
	}

	// GetAttr and Read on the open handle before Flush must reflect staged writes.
	var attrOut fuse.AttrOut
	if code := wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}}, &attrOut); code != fuse.OK {
		t.Fatalf("GetAttr before Flush = %v", code)
	}
	if attrOut.Size != totalSize {
		t.Fatalf("GetAttr size before Flush = %d, want %d", attrOut.Size, totalSize)
	}
	sample := make([]byte, 512)
	const sampleOff = 1<<20 + 123
	res, status := wfs.Read(nil, &fuse.ReadIn{
		InHeader: fuse.InHeader{NodeId: createOut.NodeId},
		Fh:       createOut.Fh,
		Offset:   sampleOff,
		Size:     uint32(len(sample)),
	}, sample)
	if status != fuse.OK {
		t.Fatalf("Read before Flush = %v", status)
	}
	gotSample, _ := res.Bytes(sample)
	if !bytes.Equal(gotSample, payload[sampleOff:sampleOff+len(sample)]) {
		t.Fatal("Read before Flush did not return staged bytes")
	}

	// Flush must publish the full 2 MiB file in exactly ONE S3 POST and zero GETs.
	if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh}); code != fuse.OK {
		t.Fatalf("Flush = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})

	if gets, posts := gw.getCalls.Load(), gw.postCalls.Load(); gets != 0 || posts != 1 {
		t.Fatalf("after Flush of 512 writes: gets=%d posts=%d, want 0/1", gets, posts)
	}

	raw, ok := gw.decrypted("/b/pvc1/linear.bin")
	if !ok || !bytes.Equal(raw, payload) {
		t.Fatalf("decrypted gateway content mismatch: ok=%v len=%d want=%d", ok, len(raw), len(payload))
	}
}

// Count real page operations, independent of CPU speed or scheduler delays.
type countingStageAEAD struct {
	cipher.AEAD
	seals atomic.Int64
	opens atomic.Int64
}

func (a *countingStageAEAD) Seal(dst, nonce, plaintext, aad []byte) []byte {
	a.seals.Add(1)
	return a.AEAD.Seal(dst, nonce, plaintext, aad)
}

func (a *countingStageAEAD) Open(dst, nonce, ciphertext, aad []byte) ([]byte, error) {
	a.opens.Add(1)
	return a.AEAD.Open(dst, nonce, ciphertext, aad)
}

// Bound the work of sequential writes followed by one dirty fsync. Each
// aligned write touches just one page. Rescanning the growing prefix on every
// write would still pass a test that counted only gateway requests.
func TestCSISSES3SequentialWriteWork(t *testing.T) {
	for _, tc := range []struct{ chunk, writes int }{
		{4096, 32}, {4096, 512}, {sseStagePageSize, 32}, {sseStagePageSize, 257},
	} {
		t.Run(fmt.Sprintf("%dx%d", tc.writes, tc.chunk), func(t *testing.T) {
			wfs, _, gw := newCSISSES3TestMount(t)
			var out fuse.CreateOut
			if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_RDWR), "work.bin", &out); code != fuse.OK {
				t.Fatal(code)
			}
			header := fuse.InHeader{NodeId: out.NodeId}
			defer wfs.Release(nil, &fuse.ReleaseIn{InHeader: header, Fh: out.Fh})
			// Exclude the initial empty create from the data transfer.
			before := gw.calls.Load()
			posts := gw.postCalls.Load()
			payload := make([]byte, tc.chunk*tc.writes)
			rand.Read(payload)
			write := func(off int) {
				t.Helper()
				in := fuse.WriteIn{InHeader: header, Fh: out.Fh, Offset: uint64(off), Size: uint32(tc.chunk)}
				if n, code := wfs.Write(nil, &in, payload[off:off+tc.chunk]); code != fuse.OK || n != in.Size {
					t.Fatalf("write at %d: %d bytes, %v", off, n, code)
				}
			}
			write(0) // The first write creates the encrypted staging file.
			fh := wfs.GetHandle(FileHandleId(out.Fh))
			fh.entryLock.Lock()
			if fh.sseStage == nil || fh.sseStage.data.aead == nil {
				fh.entryLock.Unlock()
				t.Fatal("first write did not initialize encrypted staging")
			}
			work := &countingStageAEAD{AEAD: fh.sseStage.data.aead}
			fh.sseStage.data.aead = work
			fh.entryLock.Unlock()

			for off := tc.chunk; off < len(payload); off += tc.chunk {
				write(off)
			}
			pages := int64(len(payload) / sseStagePageSize)
			if got := work.seals.Load(); got == 0 || got > int64(tc.writes-1) {
				t.Fatalf("sealed %d pages after the initial write, limit %d", got, tc.writes-1)
			}
			// The first write to each new page needs no read-modify-write.
			reads := work.opens.Load()
			if maxReads := int64(tc.writes) - pages; reads > maxReads {
				t.Fatalf("decrypted %d pages while staging, limit %d", reads, maxReads)
			}
			if gw.calls.Load() != before {
				t.Fatal("gateway request during sequential writes")
			}
			in := &fuse.FsyncIn{InHeader: header, Fh: out.Fh}
			var publishedReads int64
			for i := 0; i < 2; i++ {
				if code := wfs.Fsync(nil, in); code != fuse.OK {
					t.Fatal(code)
				}
				if i == 0 {
					publishedReads = work.opens.Load() - reads
				} else if work.opens.Load()-reads != publishedReads {
					t.Fatal("clean fsync re-read staged pages")
				}
				if gw.calls.Load()-before != 1 || gw.postCalls.Load()-posts != 1 || gw.postBytes.Load() != int64(len(payload)) {
					t.Fatalf("fsync %d: requests=%d POSTs=%d bytes=%d, want one POST of %d bytes",
						i+1, gw.calls.Load()-before, gw.postCalls.Load()-posts, gw.postBytes.Load(), len(payload))
				}
			}
			// Checksum and upload each read 64 KiB pages in smaller pieces.
			// Allow twice the observed four opens per page for SDK buffering.
			if publishedReads == 0 || publishedReads > 8*pages {
				t.Fatalf("fsync decrypted %d pages for %d file pages", publishedReads, pages)
			}
			if got, ok := gw.decrypted("/b/pvc1/work.bin"); !ok || !bytes.Equal(got, payload) {
				t.Fatal("committed bytes differ from the input")
			}
			t.Logf("staging seals=%d opens=%d, fsync opens=%d, uploaded=%d bytes",
				work.seals.Load(), reads, publishedReads, gw.postBytes.Load())
		})
	}
}

func TestCSISSES3ConcurrentWritesDoNotBlockOtherFiles(t *testing.T) {
	wfs, _, gw := newCSISSES3TestMount(t)

	var outA, outB fuse.CreateOut
	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY), "fileA.bin", &outA); code != fuse.OK {
		t.Fatalf("Create A = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: outA.NodeId}, Fh: outA.Fh}, []byte("payload-A")); code != fuse.OK {
		t.Fatalf("Write A = %v", code)
	}

	// Block fileA's Flush inside the gateway; fileB must still Create, Write, and
	// Flush without waiting for fileA.
	gw.blockKey = "/b/pvc1/fileA.bin"
	gw.block = make(chan struct{})
	unblock := sync.OnceFunc(func() { close(gw.block) })
	t.Cleanup(unblock)
	gw.blockHit = make(chan struct{}, 1)

	flushADone := make(chan fuse.Status, 1)
	go func() {
		flushADone <- wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: outA.NodeId}, Fh: outA.Fh})
	}()

	select {
	case <-gw.blockHit:
	case <-time.After(5 * time.Second):
		t.Fatal("fileA Flush did not reach gateway")
	}

	if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY), "fileB.bin", &outB); code != fuse.OK {
		t.Fatalf("Create B while A flushing = %v", code)
	}
	if _, code := wfs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: outB.NodeId}, Fh: outB.Fh}, []byte("payload-B")); code != fuse.OK {
		t.Fatalf("Write B while A flushing = %v", code)
	}
	if code := wfs.Flush(nil, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: outB.NodeId}, Fh: outB.Fh}); code != fuse.OK {
		t.Fatalf("Flush B while A flushing = %v", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: outB.NodeId}, Fh: outB.Fh})

	unblock()
	if code := <-flushADone; code != fuse.OK {
		t.Fatalf("Flush A = %v, want OK", code)
	}
	wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: outA.NodeId}, Fh: outA.Fh})

	if rawA, ok := gw.decrypted("/b/pvc1/fileA.bin"); !ok || string(rawA) != "payload-A" {
		t.Fatalf("fileA = %q (ok=%v)", rawA, ok)
	}
	if rawB, ok := gw.decrypted("/b/pvc1/fileB.bin"); !ok || string(rawB) != "payload-B" {
		t.Fatalf("fileB = %q (ok=%v)", rawB, ok)
	}
}

func TestCSISSES3RetryableFlushKeepsStage(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{status: http.StatusRequestTimeout},
		{status: http.StatusConflict},
		{status: http.StatusTooManyRequests},
		{status: http.StatusBadRequest, code: "ExpiredToken"},
		{status: http.StatusForbidden, code: "InvalidAccessKeyId"},
		{status: http.StatusForbidden, code: "RequestTimeTooSkewed"},
		{status: http.StatusForbidden, code: "SignatureDoesNotMatch"},
	} {
		status := tc.status
		wfs, _, gw := newCSISSES3TestMount(t)
		var createOut fuse.CreateOut
		if code := wfs.Create(nil, createIn(syscall.O_CREAT|syscall.O_WRONLY), "retry.txt", &createOut); code != fuse.OK {
			t.Fatalf("Create = %v", code)
		}
		if _, code := wfs.Write(nil, &fuse.WriteIn{
			InHeader: fuse.InHeader{NodeId: createOut.NodeId},
			Fh:       createOut.Fh,
		}, []byte("kept")); code != fuse.OK {
			t.Fatalf("staged Write = %v, want OK", code)
		}
		gw.mu.Lock()
		gw.failPUT, gw.failCode = status, tc.code
		gw.mu.Unlock()
		flush := &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh}
		if code := wfs.Flush(nil, flush); code == fuse.OK {
			t.Fatalf("%d %s: Flush = OK, want an error", status, tc.code)
		}
		if fh, ok := wfs.fhMap.FindFileHandle(createOut.NodeId); !ok || !fh.hasDirtySSEStage() {
			t.Fatalf("%d %s: retryable failure dropped the staged write", status, tc.code)
		}
		gw.mu.Lock()
		gw.failPUT, gw.failCode = 0, ""
		gw.mu.Unlock()
		if code := wfs.Flush(nil, flush); code != fuse.OK {
			t.Fatalf("%d %s: retried Flush = %v, want OK", status, tc.code, code)
		}
		wfs.Release(nil, &fuse.ReleaseIn{InHeader: fuse.InHeader{NodeId: createOut.NodeId}, Fh: createOut.Fh})
	}
}
