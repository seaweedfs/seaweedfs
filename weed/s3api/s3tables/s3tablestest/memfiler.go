// Package s3tablestest provides an in-memory filer for driving S3 Tables and
// Lance namespace operations end-to-end without a live cluster.
package s3tablestest

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"path"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// MemFiler is an in-memory filer used to drive Manager operations
// end-to-end without a live cluster.
type MemFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	// mu guards entries. The real filer serves concurrent RPCs, and a test that
	// races writers against each other - the point of an exclusive create - hits
	// this map from several goroutines at once.
	mu      sync.RWMutex
	entries map[string]map[string]*filer_pb.Entry // dir -> name -> entry
	locks   map[string]*memLock
	lockSeq int
	Client  filer_pb.SeaweedFilerClient
	// Address is where Client dials, for callers that dial the filer themselves.
	Address string
	// VolumeURL is the volume server LookupVolume answers every volume with.
	VolumeURL string
	// BeforeUpdate runs once, at the start of the next UpdateEntry, so a test
	// can land a competing write in a handler's read-to-write window.
	BeforeUpdate func()
	// BeforeDelete runs once before the next DeleteEntry, so a test can land a
	// competing write in a handler's check-to-delete window.
	BeforeDelete func()
	// OnLookup runs at the start of every LookupDirectoryEntry with the target
	// path, so a test can land a competing write between two reads.
	OnLookup func(dir, name string)
	// OnUpdate runs at the start of every UpdateEntry with the target path, so
	// a test can land a competing write at a chosen step of a multi-update
	// operation.
	OnUpdate func(dir, name string)
	// RejectDelete returns the reason DeleteEntry refuses a path, answered the
	// way the filer answers one: no transport error, the reason in the response.
	RejectDelete func(dir, name string) string
	// StoreNotShared refuses every lock-named write, as a filer does while a
	// lock ring peer may run on another store.
	StoreNotShared bool
	// OlderRelease reports no capabilities, as a filer of a release that
	// does not enforce the lock-required mark.
	OlderRelease bool

	hooksMu     sync.Mutex
	onCreate    func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error)
	afterCreate func(req *filer_pb.CreateEntryRequest, resp *filer_pb.CreateEntryResponse) error
	onAssign    func(req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error)
}

// OnCreate runs hook before every CreateEntry; a response or error it
// returns answers the call unapplied. nil removes it.
func (f *MemFiler) OnCreate(hook func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error)) {
	f.hooksMu.Lock()
	defer f.hooksMu.Unlock()
	f.onCreate = hook
}

// AfterCreate runs hook after every CreateEntry; an error it returns
// replaces the reply, as a reply lost after the write landed. nil removes it.
func (f *MemFiler) AfterCreate(hook func(req *filer_pb.CreateEntryRequest, resp *filer_pb.CreateEntryResponse) error) {
	f.hooksMu.Lock()
	defer f.hooksMu.Unlock()
	f.afterCreate = hook
}

// OnAssignVolume answers AssignVolume with hook.
func (f *MemFiler) OnAssignVolume(hook func(req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error)) {
	f.hooksMu.Lock()
	defer f.hooksMu.Unlock()
	f.onAssign = hook
}

func (f *MemFiler) createHooks() (func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error), func(*filer_pb.CreateEntryRequest, *filer_pb.CreateEntryResponse) error) {
	f.hooksMu.Lock()
	defer f.hooksMu.Unlock()
	return f.onCreate, f.afterCreate
}

func (f *MemFiler) AssignVolume(_ context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.hooksMu.Lock()
	hook := f.onAssign
	f.hooksMu.Unlock()
	if hook == nil {
		return nil, status.Error(codes.Unimplemented, "AssignVolume")
	}
	return hook(req)
}

// lockRefusal is the FilerError a write is refused with under the filer's
// lock rules, or OK: a lock-named write runs only while its token holds the
// lock, and a write of an entry marked lock-required, or one that marks it,
// must name the lock of the mark. Callers hold f.mu.
func (f *MemFiler) lockRefusal(lockName, lockToken string, existing, next *filer_pb.Entry) (filer_pb.FilerError, string) {
	if lockName != "" || lockToken != "" {
		if f.StoreNotShared {
			return filer_pb.FilerError_STORE_NOT_SHARED, filer_pb.ErrStoreNotShared.Error() + ": " + lockName
		}
		lock, ok := f.locks[lockName]
		if !ok || !time.Now().Before(lock.expiresAt) || lock.token != lockToken {
			return filer_pb.FilerError_LOCK_NOT_HELD, filer_pb.ErrLockNotHeld.Error() + ": " + lockName
		}
	}
	required := string(existing.GetExtended()[filer_pb.ExtLockRequiredKey])
	if required == "" {
		required = string(next.GetExtended()[filer_pb.ExtLockRequiredKey])
	}
	if required != "" && required != lockName {
		return filer_pb.FilerError_LOCK_NOT_HELD, filer_pb.ErrLockNotHeld.Error() + ": requires " + required
	}
	return filer_pb.FilerError_OK, ""
}

// lockRefusalStatus is how the filer refuses an RPC whose response carries
// no error code under its lock rules.
func lockRefusalStatus(code filer_pb.FilerError, msg string) error {
	st := status.New(codes.FailedPrecondition, msg)
	if detailed, err := st.WithDetails(&errdetails.ErrorInfo{Reason: code.String(), Domain: "seaweedfs"}); err == nil {
		st = detailed
	}
	return st.Err()
}

// memLock is a distributed lock as the filer grants it: a renewal by the
// holder's token keeps the token, any other grant issues a new one.
type memLock struct {
	owner, token string
	expiresAt    time.Time
}

func newMemFiler() *MemFiler {
	return &MemFiler{entries: make(map[string]map[string]*filer_pb.Entry), locks: make(map[string]*memLock)}
}

func (f *MemFiler) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	lock, held := f.locks[req.Name]
	held = held && now.Before(lock.expiresAt)
	if held && lock.token != req.RenewToken {
		return &filer_pb.LockResponse{Error: "lock already owned by " + lock.owner, LockOwner: lock.owner}, nil
	}
	if !held {
		f.lockSeq++
		lock = &memLock{owner: req.Owner, token: fmt.Sprintf("%s-%d", req.Name, f.lockSeq)}
		f.locks[req.Name] = lock
	}
	lock.expiresAt = now.Add(time.Duration(req.SecondsToLock) * time.Second)
	return &filer_pb.LockResponse{RenewToken: lock.token, LockOwner: lock.owner}, nil
}

func (f *MemFiler) DistributedUnlock(_ context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if lock, ok := f.locks[req.Name]; ok && lock.token == req.RenewToken {
		delete(f.locks, req.Name)
	}
	return &filer_pb.UnlockResponse{}, nil
}

// ExpireLock ends the lease of the lock name, as if its holder had stopped
// renewing it: writes naming its token are refused from now on.
func (f *MemFiler) ExpireLock(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.locks, name)
}

// LockHeld reports whether a lease on name is live.
func (f *MemFiler) LockHeld(name string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	lock, ok := f.locks[name]
	return ok && time.Now().Before(lock.expiresAt)
}

func (f *MemFiler) Get(dir, name string) *filer_pb.Entry {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if d, ok := f.entries[dir]; ok {
		return d[name]
	}
	return nil
}

func (f *MemFiler) Put(dir, name string, extended map[string][]byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.entries[dir]; !ok {
		f.entries[dir] = make(map[string]*filer_pb.Entry)
	}
	f.entries[dir][name] = &filer_pb.Entry{Name: name, IsDirectory: true, Extended: extended}
}

// PutFile adds a file entry with an explicit modification time, which callers
// that age entries out (orphan cleanup, expiry) need in order to see them.
func (f *MemFiler) PutFile(dir, name string, mtime time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.entries[dir]; !ok {
		f.entries[dir] = make(map[string]*filer_pb.Entry)
	}
	f.entries[dir][name] = &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{Mtime: mtime.Unix(), Crtime: mtime.Unix()},
	}
}

func (f *MemFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if hook := f.OnLookup; hook != nil {
		hook(req.Directory, req.Name)
	}
	if e := f.Get(req.Directory, req.Name); e != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: e}, nil
	}
	// Carry the sentinel text so filer_pb.LookupEntry maps it to ErrNotFound.
	return nil, status.Errorf(codes.NotFound, "%s: %s/%s", filer_pb.ErrNotFound.Error(), req.Directory, req.Name)
}

// ListEntries honours prefix, start-from and limit the way the real filer does.
// A harness that ignores them makes a paginating caller re-read the first page
// forever, which looks like duplicated entries rather than a broken listing.
func (f *MemFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.mu.RLock()
	d, ok := f.entries[req.Directory]
	names := make([]string, 0, len(d))
	snapshot := make(map[string]*filer_pb.Entry, len(d))
	for name, entry := range d {
		names = append(names, name)
		snapshot[name] = entry
	}
	f.mu.RUnlock()
	if !ok {
		return nil
	}
	sort.Strings(names)

	sent := uint32(0)
	for _, name := range names {
		if req.Prefix != "" && !strings.HasPrefix(name, req.Prefix) {
			continue
		}
		if req.StartFromFileName != "" {
			if name < req.StartFromFileName {
				continue
			}
			if name == req.StartFromFileName && !req.InclusiveStartFrom {
				continue
			}
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: snapshot[name]}); err != nil {
			return err
		}
		sent++
		if req.Limit > 0 && sent >= req.Limit {
			return nil
		}
	}
	return nil
}

func (f *MemFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	before, after := f.createHooks()
	if before != nil {
		if resp, err := before(req); resp != nil || err != nil {
			return resp, err
		}
	}
	resp, err := f.createEntry(ctx, req)
	if after != nil && err == nil {
		if lost := after(req, resp); lost != nil {
			return nil, lost
		}
	}
	return resp, err
}

func (f *MemFiler) createEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	// A conditional create is how the catalog updates an entry, so it runs
	// the update hooks too.
	if req.Condition != nil {
		if hook := f.OnUpdate; hook != nil {
			hook(req.Directory, req.Entry.Name)
		}
		if hook := f.BeforeUpdate; hook != nil {
			f.BeforeUpdate = nil
			hook()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.entries[req.Directory]; !ok {
		f.entries[req.Directory] = make(map[string]*filer_pb.Entry)
	}
	existing, exists := f.entries[req.Directory][req.Entry.Name]
	if code, msg := f.lockRefusal(req.LockName, req.LockToken, existing, req.Entry); code != filer_pb.FilerError_OK {
		return &filer_pb.CreateEntryResponse{Error: msg, ErrorCode: code}, nil
	}
	// O_EXCL is the filer's put-if-not-exists. Ignoring it here would let a test
	// that races two writers see both of them win.
	if exists && req.OExcl {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	for _, clause := range req.GetCondition().GetClauses() {
		var holds bool
		switch clause.Kind {
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
			holds = exists && clause.ExpectedEntry != nil && proto.Equal(existing, clause.ExpectedEntry) || !exists && clause.ExpectedEntry == nil
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			holds = !exists
		case filer_pb.WriteCondition_IF_EXISTS:
			holds = exists
		}
		if !holds {
			return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	if exists && existing.IsDirectory != req.Entry.IsDirectory {
		code := filer_pb.FilerError_EXISTING_IS_DIRECTORY
		if !existing.IsDirectory {
			code = filer_pb.FilerError_EXISTING_IS_FILE
		}
		return &filer_pb.CreateEntryResponse{Error: "existing entry type differs", ErrorCode: code}, nil
	}
	f.entries[req.Directory][req.Entry.Name] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *MemFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	// The hooks run before the lock is taken: their whole purpose is to land a
	// competing write in the read-to-write window, and that write needs the lock.
	if hook := f.OnUpdate; hook != nil {
		hook(req.Directory, req.Entry.Name)
	}
	if hook := f.BeforeUpdate; hook != nil {
		f.BeforeUpdate = nil
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// The real filer looks the entry up before anything else and answers a
	// missing one with codes.NotFound, not a failed precondition.
	existing := f.entries[req.Directory][req.Entry.Name]
	if existing == nil {
		return nil, status.Errorf(codes.NotFound, "not found %s: %v", path.Join(req.Directory, req.Entry.Name), filer_pb.ErrNotFound)
	}
	// The real filer will not write a directory entry over a file or the
	// reverse; without it here a write that raced a replacement would turn the
	// replacement into the entry it never was.
	if existing.IsDirectory != req.Entry.IsDirectory {
		return nil, status.Errorf(codes.Unknown, "%s: existing entry type differs", path.Join(req.Directory, req.Entry.Name))
	}
	if code, msg := f.lockRefusal(req.LockName, req.LockToken, existing, req.Entry); code != filer_pb.FilerError_OK {
		return nil, lockRefusalStatus(code, msg)
	}
	// The real filer validates ExpectedExtended under the per-path lock; without
	// it here a lost update would look like a success.
	for _, clause := range req.GetCondition().GetClauses() {
		if clause.Kind == filer_pb.WriteCondition_IF_ENTRY_EQUAL && !proto.Equal(existing, clause.ExpectedEntry) {
			return nil, status.Error(codes.FailedPrecondition, "precondition failed")
		}
	}
	for key, expected := range req.ExpectedExtended {
		actual := existing.Extended[key]
		if !bytes.Equal(actual, expected) {
			return nil, status.Errorf(codes.FailedPrecondition, "extended attribute %q changed", key)
		}
	}
	if _, ok := f.entries[req.Directory]; !ok {
		f.entries[req.Directory] = make(map[string]*filer_pb.Entry)
	}
	f.entries[req.Directory][req.Entry.Name] = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *MemFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if hook := f.BeforeDelete; hook != nil {
		f.BeforeDelete = nil
		hook()
	}
	if reject := f.RejectDelete; reject != nil {
		if reason := reject(req.Directory, req.Name); reason != "" {
			return &filer_pb.DeleteEntryResponse{Error: reason}, nil
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// The real filer evaluates ExpectedExtended under the path lock and refuses
	// the delete when the entry no longer matches what the caller captured. It
	// does so before anything else, so a directory that changed hands is a
	// changed entry whether or not it also holds something.
	for key, expected := range req.ExpectedExtended {
		var actual []byte
		if d, ok := f.entries[req.Directory]; ok {
			if existing := d[req.Name]; existing != nil {
				actual = existing.Extended[key]
			}
		}
		if !bytes.Equal(actual, expected) {
			return nil, status.Errorf(codes.FailedPrecondition, "extended attribute %q changed", key)
		}
	}
	if code, msg := f.lockRefusal(req.LockName, req.LockToken, f.entries[req.Directory][req.Name], nil); code != filer_pb.FilerError_OK {
		return nil, lockRefusalStatus(code, msg)
	}
	if req.RefuseObjectLocked && f.holdsLocked(req.Directory, req.Name, req.IsRecursive) {
		return nil, status.Error(codes.FailedPrecondition, "the entry is or holds an object under Object Lock")
	}
	// The real filer then refuses a non-recursive delete of a non-empty folder.
	if child := path.Join(req.Directory, req.Name); !req.IsRecursive && len(f.entries[child]) > 0 {
		return &filer_pb.DeleteEntryResponse{Error: "fail to delete non-empty folder: " + child}, nil
	}
	if d, ok := f.entries[req.Directory]; ok {
		delete(d, req.Name)
	}
	// Honor recursive data deletion so a regression that wipes the table directory
	// also drops its metadata/ and data/ children (the data-loss this guards against).
	if req.IsRecursive && req.IsDeleteData {
		child := path.Join(req.Directory, req.Name)
		for dir := range f.entries {
			if dir == child || strings.HasPrefix(dir, child+"/") {
				delete(f.entries, dir)
			}
		}
	}
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *MemFiler) holdsLocked(parent, name string, recursive bool) bool {
	if s3_objectlock.EntryHasActiveLock(f.entries[parent][name], time.Now()) {
		return true
	}
	if !recursive {
		return false
	}
	child := path.Join(parent, name)
	for dir, held := range f.entries {
		if dir != child && !strings.HasPrefix(dir, child+"/") {
			continue
		}
		for _, entry := range held {
			if s3_objectlock.EntryHasActiveLock(entry, time.Now()) {
				return true
			}
		}
	}
	return false
}

// GetFilerConfiguration answers with the defaults, so operations that resolve
// the buckets directory before touching an entry work against this filer.
func (f *MemFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.VolumeURL}}}
	}
	return resp, nil
}

func (f *MemFiler) GetFilerConfiguration(_ context.Context, _ *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	resp := &filer_pb.GetFilerConfigurationResponse{DirBuckets: s3_constants.DefaultBucketsPath, Version: "test"}
	if !f.OlderRelease {
		resp.Capabilities = []string{filer_pb.CapabilityLockRequiredMark}
	}
	return resp, nil
}

func (f *MemFiler) Ping(_ context.Context, _ *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	now := time.Now().UnixNano()
	return &filer_pb.PingResponse{StartTimeNs: now, RemoteTimeNs: now, StopTimeNs: now}, nil
}

func Start(t testing.TB) *MemFiler {
	t.Helper()
	fs := newMemFiler()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start filer: %v", err)
	}

	server := grpc.NewServer(grpc.MaxRecvMsgSize(pb.Max_Message_Size))
	filer_pb.RegisterSeaweedFilerServer(server, fs)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.GracefulStop)

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(pb.Max_Message_Size)))
	if err != nil {
		t.Fatalf("start filer: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	fs.Client = filer_pb.NewSeaweedFilerClient(conn)
	fs.Address = listener.Addr().String()
	deadline := time.Now().Add(5 * time.Second)
	for {
		pingCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		_, err := fs.Client.Ping(pingCtx, &filer_pb.PingRequest{})
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("filer not ready: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return fs
}
