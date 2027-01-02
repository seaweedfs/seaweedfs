// Package treewalktest has a filer for tests of walks and replays: it serves
// a tree from memory and logs an event for each change.
package treewalktest

import (
	"context"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// Filer serves a tree from memory and logs an event for each change the way
// the filer does: a recursive delete logs the entries below a directory
// before the directory, and a rename logs the directory and then everything
// it moved, once the whole move is done. A listing says it is complete
// through the time it started, when every change stamped before is logged.
type Filer struct {
	filer_pb.UnimplementedSeaweedFilerServer

	Signature  int32
	DirBuckets string

	// Pause, if set, is called between the entries of a listing, a recursive
	// delete and a rename, without the lock, so changes land inside listings
	// and listings see deletes and renames half done.
	Pause func()
	// BeforeList is called once a listing took its snapshot, and Listed after
	// each entry the listing sent, both without the lock.
	BeforeList func(dir string)
	Listed     func(dir string, name string)
	// Fail, if set, can refuse a listing of dir with an error.
	Fail func(dir string) error
	// Skew is how far the filer's clock runs ahead of the test's.
	Skew time.Duration

	mu      sync.Mutex
	entries map[util.FullPath]*filer_pb.Entry
	lastTs  int64
	log     []*filer_pb.SubscribeMetadataResponse
	// the events of directories dropped with what was below them
	dropped map[int64]bool
}

func NewFiler() *Filer {
	return &Filer{
		Signature:  1,
		DirBuckets: "/buckets",
		entries:    map[util.FullPath]*filer_pb.Entry{"/": {IsDirectory: true}},
	}
}

func (f *Filer) now() int64 {
	return time.Now().Add(f.Skew).UnixNano()
}

func (f *Filer) stamp() int64 {
	ts := f.now()
	if ts <= f.lastTs {
		ts = f.lastTs + 1
	}
	f.lastTs = ts
	return ts
}

func (f *Filer) logEvent(dir util.FullPath, oldEntry, newEntry *filer_pb.Entry, newParent util.FullPath) {
	event := &filer_pb.SubscribeMetadataResponse{
		Directory:         string(dir),
		EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry, NewEntry: newEntry, DeleteChunks: oldEntry != nil},
		TsNs:              f.stamp(),
	}
	if newParent != "" && newParent != dir {
		event.EventNotification.NewParentPath = string(newParent)
	}
	f.log = append(f.log, event)
}

func (f *Filer) giveWay() {
	if f.Pause != nil {
		f.mu.Unlock()
		f.Pause()
		f.mu.Lock()
	}
}

func parentOf(path util.FullPath) util.FullPath {
	dir, _ := path.DirAndName()
	return util.FullPath(dir)
}

// LastTs is the time of the last event logged.
func (f *Filer) LastTs() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastTs
}

// Entry is the entry at path, or nil.
func (f *Filer) Entry(path util.FullPath) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[path]
}

// Entries are all entries, directories included, by path.
func (f *Filer) Entries() map[util.FullPath]*filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := make(map[util.FullPath]*filer_pb.Entry, len(f.entries))
	for path, entry := range f.entries {
		entries[path] = entry
	}
	return entries
}

// mkdirAll creates the missing directories down to dir, each with its event.
func (f *Filer) mkdirAll(dir util.FullPath) {
	if dir == "/" || f.entries[dir] != nil {
		return
	}
	f.mkdirAll(parentOf(dir))
	entry := &filer_pb.Entry{Name: dir.Name(), IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	f.entries[dir] = entry
	f.logEvent(parentOf(dir), nil, entry, "")
}

func (f *Filer) putEntry(dir util.FullPath, entry *filer_pb.Entry) {
	f.mkdirAll(dir)
	path := dir.Child(entry.Name)
	old := f.entries[path]
	f.entries[path] = entry
	f.logEvent(dir, old, entry, "")
}

// Put writes a file of size at path, with chunks chunks.
func (f *Filer) Put(path util.FullPath, size uint64, chunks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := &filer_pb.Entry{Name: path.Name(), Attributes: &filer_pb.FuseAttributes{FileSize: size}}
	for i := 0; i < chunks; i++ {
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: strconv.Itoa(i), Size: size / uint64(chunks)})
	}
	f.putEntry(parentOf(path), entry)
}

// PutTTL writes a file of size at path, created at crtime with a plain TTL.
func (f *Filer) PutTTL(path util.FullPath, size uint64, crtime time.Time, ttl time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := &filer_pb.Entry{Name: path.Name(), Attributes: &filer_pb.FuseAttributes{
		FileSize: size,
		Crtime:   crtime.Unix(),
		Mtime:    crtime.Unix(),
		TtlSec:   int32(ttl / time.Second),
	}}
	f.putEntry(parentOf(path), entry)
}

// Mkdir creates a directory at path, and the missing ones above it.
func (f *Filer) Mkdir(path util.FullPath) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.mkdirAll(path)
}

// subtree is path and everything below it, each directory before its entries.
func (f *Filer) subtree(path util.FullPath) []util.FullPath {
	var paths []util.FullPath
	for p := range f.entries {
		if p == path || p.IsUnder(path) {
			paths = append(paths, p)
		}
	}
	sort.Slice(paths, func(i, j int) bool { return paths[i] < paths[j] })
	return paths
}

// Remove deletes path and what is below it, the deepest first, one at a time.
func (f *Filer) Remove(path util.FullPath) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.remove(path, true)
}

// DropQuietly deletes path and what is below it with one event for path
// alone, the way a store that drops a whole bucket does.
func (f *Filer) DropQuietly(path util.FullPath) {
	f.mu.Lock()
	defer f.mu.Unlock()
	old := f.entries[path]
	for _, p := range f.subtree(path) {
		delete(f.entries, p)
	}
	if old != nil {
		f.logEvent(parentOf(path), old, nil, "")
		if f.dropped == nil {
			f.dropped = make(map[int64]bool)
		}
		f.dropped[f.lastTs] = true
	}
}

func (f *Filer) remove(path util.FullPath, giveWay bool) {
	paths := f.subtree(path)
	for i := len(paths) - 1; i >= 0; i-- {
		old := f.entries[paths[i]]
		if old == nil {
			continue
		}
		delete(f.entries, paths[i])
		f.logEvent(parentOf(paths[i]), old, nil, "")
		if giveWay {
			f.giveWay()
		}
	}
}

// Rename moves path to target an entry at a time, replacing a file already
// at target, and logs the events once everything is moved.
func (f *Filer) Rename(path, target util.FullPath) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logAll(f.move(path, target))
}

// MoveQuietly moves path to target without logging anything yet, and returns
// what logs the move's events.
func (f *Filer) MoveQuietly(path, target util.FullPath) (logEvents func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	events := f.move(path, target)
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.logAll(events)
	}
}

type pendingEvent struct {
	dir, newParent    util.FullPath
	oldEntry, toEntry *filer_pb.Entry
}

func (f *Filer) move(path, target util.FullPath) []pendingEvent {
	var events []pendingEvent
	if replaced := f.entries[target]; replaced != nil {
		delete(f.entries, target)
		events = append(events, pendingEvent{dir: parentOf(target), oldEntry: replaced})
	}
	for _, p := range f.subtree(path) {
		old := f.entries[p]
		to := target + p[len(path):]
		moved := &filer_pb.Entry{Name: to.Name(), IsDirectory: old.IsDirectory, Attributes: old.Attributes, Chunks: old.Chunks, HardLinkId: old.HardLinkId}
		events = append(events, pendingEvent{dir: parentOf(p), newParent: parentOf(to), oldEntry: old, toEntry: moved})
		f.entries[to] = moved
		delete(f.entries, p)
		f.giveWay()
	}
	return events
}

func (f *Filer) logAll(events []pendingEvent) {
	for _, e := range events {
		f.logEvent(e.dir, e.oldEntry, e.toEntry, e.newParent)
	}
}

// At replays the log up to tsNs.
func (f *Filer) At(tsNs int64) map[util.FullPath]*filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	tree := map[util.FullPath]*filer_pb.Entry{"/": f.entries["/"]}
	for _, event := range f.log {
		if event.TsNs > tsNs {
			break
		}
		n := event.EventNotification
		if n.OldEntry != nil {
			path := util.FullPath(event.Directory).Child(n.OldEntry.Name)
			delete(tree, path)
			if f.dropped[event.TsNs] {
				for below := range tree {
					if below.IsUnder(path) {
						delete(tree, below)
					}
				}
			}
		}
		if n.NewEntry != nil {
			tree[util.FullPath(filer_pb.MetadataEventTargetDirectory(event)).Child(n.NewEntry.Name)] = n.NewEntry
		}
	}
	return tree
}

func (f *Filer) nextChild(dir util.FullPath, after, prefix string) *filer_pb.Entry {
	var next *filer_pb.Entry
	for p, entry := range f.entries {
		if p == "/" || parentOf(p) != dir {
			continue
		}
		name := p.Name()
		if name > after && strings.HasPrefix(name, prefix) && (next == nil || name < next.Name) {
			next = entry
		}
	}
	return next
}

func (f *Filer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.mu.Lock()
	// with nothing in flight, the filer has logged everything up to now
	snapshot := max(f.lastTs, f.now())
	f.mu.Unlock()
	if f.BeforeList != nil {
		f.BeforeList(req.Directory)
	}
	if f.Fail != nil {
		if err := f.Fail(req.Directory); err != nil {
			return err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	after := req.StartFromFileName
	var sent uint32
	for req.Limit == 0 || sent < req.Limit {
		entry := f.nextChild(util.FullPath(req.Directory), after, req.Prefix)
		if entry == nil {
			break
		}
		resp := &filer_pb.ListEntriesResponse{Entry: entry}
		if sent == 0 {
			resp.SnapshotTsNs = snapshot
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
		sent++
		after = entry.Name
		if f.Listed != nil {
			f.mu.Unlock()
			f.Listed(req.Directory, entry.Name)
			f.mu.Lock()
		}
		f.giveWay()
	}
	if sent == 0 {
		stream.SetTrailer(metadata.Pairs(filer_pb.ListSnapshotTsNsTrailerKey, strconv.FormatInt(snapshot, 10)))
	}
	return nil
}

func (f *Filer) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	cursor := req.SinceNs
	for {
		f.mu.Lock()
		// every event stamped at or before now is in the log
		now := f.now()
		i := sort.Search(len(f.log), func(i int) bool { return f.log[i].TsNs > cursor })
		batch := append([]*filer_pb.SubscribeMetadataResponse(nil), f.log[i:]...)
		f.mu.Unlock()
		for _, event := range batch {
			if req.UntilNs != 0 && event.TsNs > req.UntilNs {
				return nil
			}
			cursor = event.TsNs
			if !filer_pb.MetadataEventMatchesSubscription(event, req.PathPrefix, req.PathPrefixes, req.Directories) {
				continue
			}
			if err := stream.Send(event); err != nil {
				return err
			}
		}
		if req.UntilNs != 0 && now > req.UntilNs {
			return nil
		}
		if req.ClientSupportsIdleHeartbeat && len(batch) == 0 {
			if err := stream.Send(&filer_pb.SubscribeMetadataResponse{TsNs: now}); err != nil {
				return err
			}
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-time.After(200 * time.Microsecond):
		}
	}
}

func (f *Filer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := f.entries[util.FullPath(req.Directory).Child(req.Name)]
	if entry == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (f *Filer) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putEntry(util.FullPath(req.Directory), req.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *Filer) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.putEntry(util.FullPath(req.Directory), req.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *Filer) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.remove(util.FullPath(req.Directory).Child(req.Name), false)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *Filer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: f.Signature, DirBuckets: f.DirBuckets}, nil
}

func (f *Filer) Ping(context.Context, *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// with nothing in flight, the filer has logged everything up to now
	logTsNs := max(f.lastTs, f.now())
	return &filer_pb.PingResponse{StartTimeNs: f.now(), LogTsNs: logTsNs, LogCompleteTsNs: logTsNs}, nil
}

// Client reaches a Filer over an in-memory connection.
type Client struct {
	conn *grpc.ClientConn
}

func (c *Client) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(filer_pb.NewSeaweedFilerClient(c.conn))
}
func (c *Client) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (c *Client) GetDataCenter() string                          { return "" }

// Serve serves f until the test ends.
func Serve(t testing.TB, f filer_pb.SeaweedFilerServer) *Client {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &Client{conn: conn}
}
