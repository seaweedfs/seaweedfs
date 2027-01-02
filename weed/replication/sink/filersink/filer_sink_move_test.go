package filersink

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
)

// moveCluster is a target cluster that keeps its entries by path and counts the
// chunks copied to it. Its volume server also holds the source's chunks.
type moveCluster struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume string

	mu      sync.Mutex
	needles map[string][]byte
	entries map[string]*filer_pb.Entry
	links   map[string][]byte // stored records of hard-linked files, by link id
	copied  int
	// dataTtlSec is the ttl the last chunk was copied with
	dataTtlSec int32
	// moved is each renamed entry as the rename found it
	moved []*filer_pb.Entry
	// failNext fails the next "update" or "rename", or the "reply" to a rename done
	failNext string
	// onCopy runs once, when the first chunk is copied
	onCopy func()
	// onLinkRead runs once, when a hard-linked file's record is read
	onLinkRead func()
	// onDelete runs once, when a delete arrives
	onDelete func()
	deletes  []*filer_pb.DeleteEntryRequest
	// misses tells whether a lookup of a volume id, or a read of a file id, finds nothing
	misses func(id string) bool
}

func (c *moveCluster) missesNow(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.misses != nil && c.misses(id)
}

func (c *moveCluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"size":10}`)
		return
	}
	fileId := r.URL.Query().Get("proxyChunkId")
	if fileId == "" {
		fileId = strings.TrimPrefix(r.URL.Path, "/")
	}
	missed := c.missesNow(fileId)
	c.mu.Lock()
	defer c.mu.Unlock()
	data, found := c.needles[fileId]
	if !found || missed {
		http.NotFound(w, r)
		return
	}
	w.Write(data)
}

func (c *moveCluster) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets"}, nil
}

func (c *moveCluster) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locations := make(map[string]*filer_pb.Locations)
	for _, vid := range req.VolumeIds {
		if c.missesNow(vid) {
			return nil, fmt.Errorf("provider lookup failed: master volume lookup errors: volume %s: volume id %s not found", vid, vid)
		}
		locations[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: c.volume, PublicUrl: c.volume}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

func (c *moveCluster) AssignVolume(_ context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	c.mu.Lock()
	onCopy := c.onCopy
	c.onCopy = nil
	c.mu.Unlock()
	if onCopy != nil {
		onCopy()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.copied++
	c.dataTtlSec = req.TtlSec
	return &filer_pb.AssignVolumeResponse{
		FileId:   fmt.Sprintf("9,%02x637037d6", c.copied),
		Count:    1,
		Location: &filer_pb.Location{Url: c.volume, PublicUrl: c.volume},
	}, nil
}

func (c *moveCluster) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	entry := c.at(req.Directory + "/" + req.Name)
	if entry == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (c *moveCluster) KvGet(_ context.Context, req *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {
	c.mu.Lock()
	onLinkRead := c.onLinkRead
	c.onLinkRead = nil
	c.mu.Unlock()
	if onLinkRead != nil {
		onLinkRead()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return &filer_pb.KvGetResponse{Value: c.links[string(req.Key)]}, nil
}

func (c *moveCluster) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	c.put(req.Directory, req.Entry)
	if req.OExcl { // a further name of the file as it is
		return &filer_pb.CreateEntryResponse{}, nil
	}
	return &filer_pb.CreateEntryResponse{}, c.putLinked(req.Entry)
}

func (c *moveCluster) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if c.fails("update") {
		return nil, errors.New("update refused")
	}
	current := c.at(req.Directory + "/" + req.Entry.Name)
	if current == nil {
		return nil, filer_pb.ErrNotFound
	}
	for _, clause := range req.GetCondition().GetClauses() {
		if clause.Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(current, clause.ExpectedEntry) {
			return nil, status.Error(codes.FailedPrecondition, "entry changed")
		}
	}
	c.put(req.Directory, req.Entry)
	return &filer_pb.UpdateEntryResponse{}, c.putLinked(req.Entry)
}

func (c *moveCluster) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	if c.fails("rename") {
		return nil, errors.New("rename refused")
	}
	oldPath := req.OldDirectory + "/" + req.OldName
	entry := c.at(oldPath)
	if entry == nil {
		return nil, fmt.Errorf("%s not found", oldPath)
	}
	newPath := req.NewDirectory + "/" + req.NewName
	if target := c.at(newPath); target != nil && (target.IsDirectory != entry.IsDirectory || c.holdsEntries(newPath)) {
		return nil, fmt.Errorf("%s move error: refused for what is at %s", oldPath, newPath)
	}
	c.mu.Lock()
	c.moved = append(c.moved, proto.Clone(entry).(*filer_pb.Entry))
	delete(c.entries, oldPath)
	c.mu.Unlock()
	entry.Name = req.NewName
	c.put(req.NewDirectory, entry)
	if c.fails("reply") {
		return nil, errors.New("connection lost")
	}
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (c *moveCluster) fails(step string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failNext != step {
		return false
	}
	c.failNext = ""
	return true
}

func (c *moveCluster) put(dir string, entry *filer_pb.Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[dir+"/"+entry.Name] = proto.Clone(entry).(*filer_pb.Entry)
}

// putLinked stores what all names of a hard-linked file share, as filers do.
func (c *moveCluster) putLinked(entry *filer_pb.Entry) error {
	if len(entry.HardLinkId) == 0 {
		return nil
	}
	entry = proto.Clone(entry).(*filer_pb.Entry)
	filer_pb.BeforeEntrySerialization(entry.Chunks)
	record, err := filer.FromPbEntry("/dst", entry).EncodeAttributesAndChunks()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.links[string(entry.HardLinkId)] = record
	return err
}

func (c *moveCluster) at(path string) *filer_pb.Entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, found := c.entries[path]; found {
		entry = proto.Clone(entry).(*filer_pb.Entry)
		filer_pb.AfterEntryDeserialization(entry.GetChunks())
		return entry
	}
	return nil
}

// sourcesAt lists the source chunks the entry at path was copied from.
func (c *moveCluster) sourcesAt(path string) (sources []string) {
	for _, chunk := range c.at(path).GetChunks() {
		sources = append(sources, chunk.SourceFileId)
	}
	return
}

// newMoveCluster starts a target cluster with a sink that copies into it. live
// answers for the source filer.
func newMoveCluster(t *testing.T, live func(dir, name string) (*filer_pb.Entry, error)) (*moveCluster, *FilerSink) {
	t.Helper()
	target := &moveCluster{needles: map[string][]byte{}, entries: map[string]*filer_pb.Entry{}, links: map[string][]byte{}}
	volumeServer := httptest.NewServer(target)
	t.Cleanup(volumeServer.Close)
	target.volume = strings.TrimPrefix(volumeServer.URL, "http://")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, target)
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })

	fs := &FilerSink{
		filerSource:    startSourceFilerServer(t, &sourceFilerServer{lookupFn: live, volumeUrl: target.volume, resolvable: []string{"5"}}),
		dir:            "/dst",
		grpcAddress:    listener.Addr().String(),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
		linkLocks:      util.NewLockTable[string](),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	for _, id := range []string{"a", "b", "c", "x"} {
		target.needles[moveChunk(id, 0).FileId] = []byte("0123456789")
	}
	return target, fs
}

func moveChunk(id string, index int) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{FileId: "5,0" + id + "637037d6", Offset: int64(index) * 10, Size: 10}
}

// sourceFile is a source file of ten-byte chunks, one for each letter of ids.
func sourceFile(name string, mtime, ctime int64, ids string) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, Ctime: ctime, FileSize: uint64(len(ids)) * 10}}
	for i, id := range ids {
		entry.Chunks = append(entry.Chunks, moveChunk(string(id), i))
	}
	return entry
}

// copyOf is what replicating entry leaves on the target.
func copyOf(entry *filer_pb.Entry) *filer_pb.Entry {
	entry = proto.Clone(entry).(*filer_pb.Entry)
	for i, chunk := range entry.Chunks {
		chunk.SourceFileId, chunk.FileId = chunk.FileId, fmt.Sprintf("7,%02x637037d6", i+1)
	}
	return entry
}

// foldedBy stores entry's chunks in a manifest of the target's own.
func foldedBy(t *testing.T, target *moveCluster, entry *filer_pb.Entry) *filer_pb.Entry {
	entry = proto.Clone(entry).(*filer_pb.Entry)
	filer_pb.BeforeEntrySerialization(entry.Chunks)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: entry.Chunks})
	require.NoError(t, err)
	target.needles["8,01637037d6"] = manifest
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "8,01637037d6", Size: uint64(len(entry.Chunks)) * 10, IsChunkManifest: true}}
	return entry
}

// liveAt answers source lookups while entry is all the source holds.
func liveAt(entry *filer_pb.Entry) func(dir, name string) (*filer_pb.Entry, error) {
	return func(dir, name string) (*filer_pb.Entry, error) {
		if entry.Name == name {
			return entry, nil
		}
		return nil, filer_pb.ErrNotFound
	}
}

// What a mount publishes while rsync -a writes a file: the temporary name with
// the data so far, then with all of it, then with the older mtime rsync asks
// for, then the final name.
var (
	unfinished = sourceFile(".m.tmp", 100, 100, "a")
	written    = sourceFile(".m.tmp", 200, 200, "abc")
	dated      = sourceFile(".m.tmp", 50, 210, "abc")
	renamed    = sourceFile("m", 50, 210, "abc")
)

// requireRenamedAttributes checks that the target has the renamed file's
// attributes, and still the inode number it showed under the temporary name.
func requireRenamedAttributes(t *testing.T, target *moveCluster) {
	t.Helper()
	want := proto.Clone(renamed.Attributes).(*filer_pb.FuseAttributes)
	want.Inode = filer.FromPbEntry("/dst", unfinished).ShownInode()
	got := target.at("/dst/m").Attributes
	require.True(t, proto.Equal(want, got), "got %v, want %v", got, want)
}

func requireFinished(t *testing.T, target *moveCluster) {
	t.Helper()
	require.Nil(t, target.at("/dst/.m.tmp"))
	requireRenamedAttributes(t, target)
	require.Equal(t, []string{moveChunk("a", 0).FileId, moveChunk("b", 1).FileId, moveChunk("c", 2).FileId}, target.sourcesAt("/dst/m"))
}

// By the time the sink gets to the updates the temporary name can be gone from
// the source, so only the rename can bring the rest of the file, and what the
// target has by then is newer than the finished file. A retry or a restart can
// find any part of the move done.
func TestMoveEntryCompletesUnfinishedCopy(t *testing.T) {
	for _, fail := range []string{"nothing", "update", "rename", "reply"} {
		t.Run(fail+" fails", func(t *testing.T) {
			live := liveAt(unfinished)
			target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) { return live(dir, name) })
			replay := func() {
				t.Helper()
				require.NoError(t, fs.CreateEntry("/dst/.m.tmp", unfinished, nil))
				live = liveAt(renamed)
				for _, update := range [][2]*filer_pb.Entry{{unfinished, written}, {written, dated}} {
					if found, err := fs.UpdateEntry("/dst/.m.tmp", update[0], "/dst", update[1], true, nil); found {
						require.NoError(t, err)
					}
				}
				if err := fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil); err != nil {
					require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
				}
			}
			target.failNext = fail
			replay()
			requireFinished(t, target)
			require.Len(t, target.moved[0].Chunks, 3, "the new name must never show the unfinished file")

			copied := target.copied
			replay()
			requireFinished(t, target)
			require.Equal(t, copied, target.copied, "a replay must not copy the file again")
		})
	}
}

// The content decides whether the entry about to be moved needs the file again,
// also for one the target filer has folded into a manifest of its own.
func TestMoveEntryComparesCopies(t *testing.T) {
	for name, test := range map[string]struct {
		held   string
		copied int
	}{
		"no data yet":       {"", 3},
		"some of the data":  {"ab", 3},
		"overwritten since": {"abx", 3},
		"only mtime behind": {"abc", 0},
	} {
		for _, how := range []string{"as copied", "folded", "folded, volumes out of reach"} {
			t.Run(name+"/"+how, func(t *testing.T) {
				target, fs := newMoveCluster(t, liveAt(renamed))
				existing := copyOf(sourceFile(".m.tmp", 200, 200, test.held))
				if how != "as copied" && test.held != "" {
					existing = foldedBy(t, target, existing)
				}
				if how == "folded, volumes out of reach" {
					fs.address, fs.writeChunkByFiler, target.volume = target.volume, true, "127.0.0.1:1"
				}
				target.put("/dst", existing)
				require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
				require.Equal(t, test.copied, target.copied)
				if test.copied > 0 {
					requireFinished(t, target)
				} else {
					requireRenamedAttributes(t, target)
				}
			})
		}
	}

	t.Run("folded, cut short since", func(t *testing.T) {
		target, fs := newMoveCluster(t, liveAt(renamed))
		existing := foldedBy(t, target, copyOf(sourceFile(".m.tmp", 200, 200, "abc")))
		existing.Chunks[0].Size = 25
		target.put("/dst", existing)
		require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
		requireFinished(t, target)
	})

	t.Run("folded, target with an HTTP client of its own", func(t *testing.T) {
		target, fs := newMoveCluster(t, liveAt(renamed))
		target.put("/dst", foldedBy(t, target, copyOf(sourceFile(".m.tmp", 200, 200, "abc"))))
		volume := target.volume
		target.volume = "127.0.0.1:1" // out of reach for the global client
		fs.SetHttpClient(&util_http_client.HTTPClient{Client: &http.Client{Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, volume)
			},
		}}})
		require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
		require.Zero(t, target.copied)
		requireRenamedAttributes(t, target)
	})

	t.Run("unreadable", func(t *testing.T) {
		target, fs := newMoveCluster(t, liveAt(renamed))
		target.put("/dst", foldedBy(t, target, copyOf(unfinished)))
		target.volume = "127.0.0.1:1"
		require.Error(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil), "the event must be retried")
		require.NotNil(t, target.at("/dst/.m.tmp"))
	})
}

// A manifest of the target's own that is missing can be back in a moment: a
// volume server restarted, or a proxying filer asked a stale replica. It is
// waited for, but not for ever.
func TestMoveEntryWaitsForMissingManifest(t *testing.T) {
	prevGrace, prevConfirmedGrace := sourceRecoveryGrace, confirmedChunkMissingGrace
	t.Cleanup(func() { sourceRecoveryGrace, confirmedChunkMissingGrace = prevGrace, prevConfirmedGrace })

	for _, missing := range []string{"8", "8,01637037d6"} {
		for _, proxied := range []bool{false, true} {
			start := func(t *testing.T) (*moveCluster, *FilerSink) {
				target, fs := newMoveCluster(t, liveAt(renamed))
				if proxied {
					fs.address, fs.writeChunkByFiler = target.volume, true
				}
				target.put("/dst", foldedBy(t, target, copyOf(unfinished)))
				return target, fs
			}
			name := fmt.Sprintf("%s, proxied %v", missing, proxied)
			t.Run(name+", back", func(t *testing.T) {
				sourceRecoveryGrace, confirmedChunkMissingGrace = time.Minute, time.Minute
				target, fs := start(t)
				asked := 0
				target.misses = func(id string) bool {
					if id == missing {
						asked++
					}
					return id == missing && asked == 1
				}
				require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
				require.Greater(t, asked, 1)
				requireFinished(t, target)
			})
			t.Run(name+", lost", func(t *testing.T) {
				sourceRecoveryGrace, confirmedChunkMissingGrace = 500*time.Millisecond, 500*time.Millisecond
				target, fs := start(t)
				target.misses = func(id string) bool { return id == missing }
				require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
				require.Zero(t, target.copied)
				require.Equal(t, "8,01637037d6", target.at("/dst/m").Chunks[0].GetFileIdString())
			})
		}
	}
}

// In a two-way sync the newer entry can be a change made on the target itself.
// The source has no copy of it, so the move leaves it as it is.
func TestMoveEntryKeepsLocalChange(t *testing.T) {
	local := &filer_pb.FileChunk{FileId: "7,0a637037d6", Offset: 10, Size: 5}
	appended, inline, symlink := copyOf(unfinished), sourceFile(".m.tmp", 100, 100, ""), sourceFile(".m.tmp", 100, 100, "")
	appended.Chunks = append(appended.Chunks, local)
	inline.Content = []byte("local")
	symlink.Attributes.SymlinkTarget = "local"
	noCtime := proto.Clone(renamed).(*filer_pb.Entry)
	noCtime.Attributes.Ctime = time.Time{}.Unix() // as filers store it

	for name, test := range map[string]struct{ existing, renamed *filer_pb.Entry }{
		"appended":               {appended, renamed},
		"inline":                 {inline, renamed},
		"symlink":                {symlink, renamed},
		"folded":                 {nil, renamed},
		"truncated":              {copyOf(sourceFile(".m.tmp", 300, 300, "a")), renamed},
		"emptied":                {sourceFile(".m.tmp", 300, 300, ""), renamed},
		"source without a ctime": {copyOf(unfinished), noCtime},
	} {
		t.Run(name, func(t *testing.T) {
			target, fs := newMoveCluster(t, liveAt(test.renamed))
			existing := test.existing
			if existing == nil {
				existing = foldedBy(t, target, appended)
			}
			target.put("/dst", existing)
			require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, test.renamed, nil))
			require.Zero(t, target.copied)
			moved := target.at("/dst/m")
			moved.Name = existing.Name
			require.True(t, proto.Equal(existing, moved), "got %+v", moved)
		})
	}
}

// The target can also be written while the sink copies the file again. That
// write fails the update, and the retried event finds it.
func TestMoveEntryKeepsLocalChangeMadeMeanwhile(t *testing.T) {
	target, fs := newMoveCluster(t, liveAt(renamed))
	target.put("/dst", copyOf(unfinished))
	local := sourceFile(".m.tmp", 300, 300, "")
	local.Content = []byte("local")
	target.onCopy = func() { target.put("/dst", local) }
	require.Error(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
	require.Equal(t, local.Content, target.at("/dst/.m.tmp").Content)
	require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
	require.Equal(t, local.Content, target.at("/dst/m").Content)
}

// The same for a file the source hard-linked meanwhile, which is linked first.
func TestMoveEntryKeepsLocalChangeMadeWhileLinking(t *testing.T) {
	linkId := filer.NewHardLinkId()
	linked := func(entry *filer_pb.Entry) *filer_pb.Entry {
		entry = proto.Clone(entry).(*filer_pb.Entry)
		entry.HardLinkId, entry.HardLinkCounter = linkId, 2
		return entry
	}
	for _, when := range []string{"before the link", "during the copy", "during the copy, with an older linked file"} {
		t.Run(when, func(t *testing.T) {
			target, fs := newMoveCluster(t, liveAt(linked(renamed)))
			target.put("/dst", copyOf(unfinished))
			local := sourceFile(".m.tmp", 300, 300, "")
			local.Content = []byte("local")
			write := func() { target.put("/dst", local) }
			if when == "before the link" {
				target.onLinkRead = write
			} else {
				local.HardLinkId, local.HardLinkCounter = fs.targetLinkId(linkId), 1
				target.onCopy = write
			}
			if when == "during the copy, with an older linked file" {
				record := filer.FromPbEntry("/dst", copyOf(sourceFile("other", 40, 40, "a")))
				record.HardLinkId, record.HardLinkCounter = fs.targetLinkId(linkId), 1
				value, err := record.EncodeAttributesAndChunks()
				require.NoError(t, err)
				target.links[string(fs.targetLinkId(linkId))] = value
			}
			require.Error(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", linked(dated), linked(renamed), nil))
			require.Equal(t, local.Content, target.at("/dst/.m.tmp").Content)
			require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", linked(dated), linked(renamed), nil))
			require.Equal(t, local.Content, target.at("/dst/m").Content)
		})
	}
}

// The temporary name can be one of another linked file on the target, whose link
// count is not the moved file's.
func TestMoveEntryLeavesOtherHardLink(t *testing.T) {
	other, linkId := filer.NewHardLinkId(), filer.NewHardLinkId()
	linked := func(entry *filer_pb.Entry, linkId []byte) *filer_pb.Entry {
		entry = proto.Clone(entry).(*filer_pb.Entry)
		entry.HardLinkId, entry.HardLinkCounter = linkId, 2
		return entry
	}
	for name, existing := range map[string]*filer_pb.Entry{"unfinished": unfinished, "same content": written} {
		t.Run(name, func(t *testing.T) {
			target, fs := newMoveCluster(t, liveAt(linked(renamed, linkId)))
			target.put("/dst", linked(copyOf(existing), fs.targetLinkId(other)))
			require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", linked(dated, linkId), linked(renamed, linkId), nil))
			moved := target.at("/dst/m")
			require.Equal(t, fs.targetLinkId(linkId), moved.HardLinkId)
			require.EqualValues(t, 1, moved.HardLinkCounter)
			require.Len(t, target.sourcesAt("/dst/m"), 3)
		})
	}
}

// The wait for a lost manifest leaves the target even more time to write.
func TestMoveEntryKeepsLocalChangeMadeWhileWaitingToLink(t *testing.T) {
	prevGrace, prevConfirmedGrace := sourceRecoveryGrace, confirmedChunkMissingGrace
	t.Cleanup(func() { sourceRecoveryGrace, confirmedChunkMissingGrace = prevGrace, prevConfirmedGrace })
	sourceRecoveryGrace, confirmedChunkMissingGrace = 500*time.Millisecond, 500*time.Millisecond

	linked := proto.Clone(renamed).(*filer_pb.Entry)
	linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 2
	target, fs := newMoveCluster(t, liveAt(linked))
	target.put("/dst", foldedBy(t, target, copyOf(unfinished)))
	local := sourceFile(".m.tmp", 300, 300, "")
	local.Content = []byte("local")
	var once sync.Once
	target.misses = func(id string) bool {
		if id == "8,01637037d6" {
			once.Do(func() { target.entries["/dst/.m.tmp"] = local })
		}
		return id == "8,01637037d6"
	}
	require.Error(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, linked, nil))
	require.Equal(t, local.Content, target.at("/dst/.m.tmp").Content)
	require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, linked, nil))
	require.Equal(t, local.Content, target.at("/dst/m").Content)
}

// The source can have moved on from the new name before the sink gets to the
// rename, or not answer for it.
func TestMoveEntryOfUnfinishedCopyFollowsSource(t *testing.T) {
	t.Run("renamed again", func(t *testing.T) {
		final := sourceFile("n", 50, 210, "abc")
		target, fs := newMoveCluster(t, liveAt(final))
		target.put("/dst", copyOf(unfinished))
		require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
		require.Zero(t, target.copied, "the next rename brings the data")
		require.NoError(t, fs.MoveEntry("/dst/m", "/dst/n", renamed, final, nil))
		require.Len(t, target.sourcesAt("/dst/n"), 3)
	})
	t.Run("rewritten", func(t *testing.T) {
		target, fs := newMoveCluster(t, liveAt(sourceFile("m", 300, 300, "x")))
		target.put("/dst", copyOf(unfinished))
		require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
		require.Equal(t, []string{moveChunk("x", 0).FileId}, target.sourcesAt("/dst/m"))
	})
	t.Run("lookup fails", func(t *testing.T) {
		target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) {
			if name == "m" {
				return nil, errors.New("store unavailable")
			}
			return nil, filer_pb.ErrNotFound
		})
		target.put("/dst", copyOf(unfinished))
		require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
		requireFinished(t, target)
	})
}

// A file the source hard-linked meanwhile is linked and completed under the old
// name, the only one the target has before the rename. The target can have the
// linked file already, under another name.
func TestMoveEntryLinksUnfinishedCopy(t *testing.T) {
	linkId := filer.NewHardLinkId()
	linked := func(entry *filer_pb.Entry) *filer_pb.Entry {
		entry = proto.Clone(entry).(*filer_pb.Entry)
		entry.HardLinkId, entry.HardLinkCounter = linkId, 2
		return entry
	}
	local := sourceFile("m", 400, 400, "")
	local.Content = []byte("local")
	rewritten := sourceFile("m", 300, 300, "x")

	for name, test := range map[string]struct {
		record, live *filer_pb.Entry
		copied       int
	}{
		"not linked yet":            {nil, renamed, 3},
		"linked, unfinished":        {copyOf(unfinished), renamed, 3},
		"linked, only mtime behind": {copyOf(written), renamed, 0},
		"linked, written on the target since the source moved on": {local, rewritten, 0},
	} {
		t.Run(name, func(t *testing.T) {
			target, fs := newMoveCluster(t, liveAt(linked(test.live)))
			target.put("/dst", copyOf(unfinished))
			if test.record != nil {
				record := proto.Clone(test.record).(*filer_pb.Entry)
				filer_pb.BeforeEntrySerialization(record.Chunks) // as filers store it
				value, err := filer.FromPbEntry("/dst", record).EncodeAttributesAndChunks()
				require.NoError(t, err)
				target.links[string(fs.targetLinkId(linkId))] = value
			}
			require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", linked(dated), linked(renamed), nil))
			require.Equal(t, test.copied, target.copied)
			moved := target.at("/dst/m")
			require.Equal(t, fs.targetLinkId(linkId), moved.HardLinkId)
			require.Nil(t, target.at("/dst/.m.tmp"))
			if test.record == local {
				require.Equal(t, local.Content, moved.Content)
				return
			}
			require.Len(t, target.sourcesAt("/dst/m"), 3)
			require.Len(t, target.moved[0].Chunks, 3)
			require.Equal(t, renamed.Attributes.Mtime, moved.Attributes.Mtime)
		})
	}
}

// A manifest that came back starts a wait of its own when it is missing again.
func TestMoveEntryWaitsAgainForManifestMissingLater(t *testing.T) {
	for name, proxied := range map[string]bool{"direct": false, "proxied": true} {
		t.Run(name, func(t *testing.T) {
			target, fs := newMoveCluster(t, liveAt(renamed))
			if proxied {
				fs.address, fs.writeChunkByFiler = target.volume, true
			}
			for outage := 1; outage <= 2; outage++ {
				target.put("/dst", foldedBy(t, target, copyOf(unfinished)))
				asked := 0
				target.misses = func(id string) bool {
					if id == "8,01637037d6" {
						asked++
					}
					return id == "8,01637037d6" && asked == 1
				}
				require.NoError(t, fs.MoveEntry("/dst/.m.tmp", "/dst/m", dated, renamed, nil))
				require.Len(t, target.sourcesAt("/dst/m"), 3, "outage %d left the file unfinished", outage)
				// the next outage is an hour later
				for _, since := range []*sync.Map{&fs.missingVolumes, &fs.missingNeedles, &fs.confirmedMissingNeedles} {
					since.Range(func(id, at any) bool {
						since.Store(id, at.(time.Time).Add(-time.Hour))
						return true
					})
				}
			}
		})
	}
}

// A log that is rotated: its name is another file by the time the sync gets to
// the events of the first one, or gets them once more after a restart.
func TestRotatedFileKeepsItsContent(t *testing.T) {
	numbered := func(entry *filer_pb.Entry, inode uint64) *filer_pb.Entry {
		entry.Attributes.Inode, entry.Attributes.Crtime = inode, entry.Attributes.Mtime
		return entry
	}
	first, rotated, second := numbered(sourceFile("log", 100, 100, "ab"), 1), numbered(sourceFile("log.1", 100, 100, "ab"), 1), numbered(sourceFile("log", 200, 200, "x"), 2)
	folder := func(name string, mtime int64, inode uint64) *filer_pb.Entry {
		return numbered(&filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: mtime}}, inode)
	}
	live := map[string]*filer_pb.Entry{"log": second, "log.1": rotated, "d": folder("d", 200, 4), "d.1": folder("d.1", 100, 3)}
	source := func(dir, name string) (*filer_pb.Entry, error) {
		if entry := live[name]; entry != nil && dir == "/src" {
			return entry, nil
		}
		return nil, filer_pb.ErrNotFound
	}
	for name, onTarget := range map[string][]*filer_pb.Entry{
		"the sync is behind":              nil,
		"events once more":                {copyOf(second), copyOf(rotated)},
		"stopped before the first rename": {copyOf(first)},
	} {
		t.Run(name, func(t *testing.T) {
			target, fs := newMoveCluster(t, source)
			for _, entry := range onTarget {
				target.put("/dst", entry)
			}
			require.NoError(t, fs.CreateEntry("/dst/log", first, nil))
			require.NoError(t, fs.MoveEntry("/dst/log", "/dst/log.1", first, rotated, nil))
			require.Equal(t, []string{moveChunk("a", 0).FileId, moveChunk("b", 1).FileId}, target.sourcesAt("/dst/log.1"))
			require.NoError(t, fs.CreateEntry("/dst/log", second, nil))
			require.Equal(t, []string{moveChunk("x", 0).FileId}, target.sourcesAt("/dst/log"))
		})
	}
	t.Run("written over an older file on the target", func(t *testing.T) {
		dated := numbered(sourceFile("old", 50, 50, "ab"), 5)
		target, fs := newMoveCluster(t, liveAt(dated))
		onTarget := copyOf(sourceFile("log", 100, 100, "ab"))
		onTarget.Attributes.Crtime = 10
		target.put("/dst", onTarget)
		require.NoError(t, fs.MoveEntry("/dst/log", "/dst/old", numbered(sourceFile("log", 50, 50, "ab"), 5), dated, nil))
		require.Nil(t, target.at("/dst/log"), "the old name stayed")
		require.NotNil(t, target.at("/dst/old"))
	})
	for name, onTarget := range map[string]string{"": "ab", ", and the copy of the first is unfinished": "a"} {
		t.Run("the next file has an older mtime"+name, func(t *testing.T) {
			// cp -p made it after the first one got an older mtime too and was renamed
			dated, next := numbered(sourceFile("log.1", 50, 50, "ab"), 1), numbered(sourceFile("log", 40, 40, "x"), 2)
			dated.Attributes.Crtime, dated.Attributes.Ctime, next.Attributes.Crtime = 100, 210, 220
			target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) {
				if name == "log" {
					return next, nil
				}
				return liveAt(dated)(dir, name)
			})
			target.put("/dst", copyOf(numbered(sourceFile("log", 100, 100, onTarget), 1)))
			old := proto.Clone(dated).(*filer_pb.Entry)
			old.Name = "log"
			require.NoError(t, fs.MoveEntry("/dst/log", "/dst/log.1", old, dated, nil))
			require.NoError(t, fs.CreateEntry("/dst/log", next, nil))
			require.Equal(t, []string{moveChunk("x", 0).FileId}, target.sourcesAt("/dst/log"))
			require.Equal(t, []string{moveChunk("a", 0).FileId, moveChunk("b", 1).FileId}, target.sourcesAt("/dst/log.1"))
		})
	}
	for _, kind := range []string{"inline", "empty", "folded"} {
		t.Run("the next file has an older mtime, and the first is "+kind, func(t *testing.T) {
			ids := ""
			if kind == "folded" {
				ids = "ab"
			}
			held, next := numbered(sourceFile("log", 100, 100, ids), 1), numbered(sourceFile("log", 40, 40, "x"), 2)
			if kind == "inline" {
				held.Content = []byte("first")
			}
			old := proto.Clone(held).(*filer_pb.Entry)
			old.Attributes.Mtime, old.Attributes.Ctime = 50, 210
			moved := proto.Clone(old).(*filer_pb.Entry)
			moved.Name = "log.1"
			target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) {
				if name == "log" {
					return next, nil
				}
				return liveAt(moved)(dir, name)
			})
			onTarget := copyOf(held)
			if kind == "folded" {
				onTarget = foldedBy(t, target, onTarget)
			}
			target.put("/dst", onTarget)
			require.NoError(t, fs.MoveEntry("/dst/log", "/dst/log.1", old, moved, nil))
			require.NoError(t, fs.CreateEntry("/dst/log", next, nil))
			require.Equal(t, []string{moveChunk("x", 0).FileId}, target.sourcesAt("/dst/log"))
			first := target.at("/dst/log.1")
			require.NotNil(t, first)
			require.Equal(t, held.Content, first.Content)
			require.Equal(t, len(onTarget.Chunks), len(first.Chunks))
		})
	}
	t.Run("a symlink has the name of an empty file now", func(t *testing.T) {
		empty := numbered(sourceFile("old", 50, 50, ""), 5)
		target, fs := newMoveCluster(t, liveAt(empty))
		link := numbered(sourceFile("log", 100, 100, ""), 6)
		link.Attributes.FileMode, link.Attributes.SymlinkTarget = uint32(os.ModeSymlink|0o777), "x"
		target.put("/dst", link)
		target.put("/dst", empty)
		require.NoError(t, fs.MoveEntry("/dst/log", "/dst/old", numbered(sourceFile("log", 50, 50, ""), 5), empty, nil))
		require.NotNil(t, target.at("/dst/log"), "the symlink was moved")
		require.Empty(t, target.at("/dst/old").Attributes.SymlinkTarget)
	})
	t.Run("folder", func(t *testing.T) {
		target, fs := newMoveCluster(t, source)
		target.put("/dst", live["d"])
		require.NoError(t, fs.MoveEntry("/dst/d", "/dst/d.1", folder("d", 100, 3), live["d.1"], nil))
		require.NotNil(t, target.at("/dst/d"), "the folder that has the name now was moved")
		require.NotNil(t, target.at("/dst/d.1"))
	})
}
