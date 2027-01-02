package shell

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk/treewalktest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// fsckOf is a volume.fsck of volume 7 that reads the filer at address.
func fsckOf(t *testing.T, server filer_pb.SeaweedFilerServer, findMissing bool) *commandVolumeFsck {
	verbose, verify, force := false, false, false
	return &commandVolumeFsck{
		tempFolder:               t.TempDir(),
		verbose:                  &verbose,
		findMissingChunksInFiler: &findMissing,
		verifyNeedle:             &verify,
		forcePurging:             &force,
		writer:                   io.Discard,
		bucketsPath:              "/buckets",
		knownVolumeIds:           map[uint32]bool{7: true},
		env: &CommandEnv{option: &ShellOptions{
			FilerAddress:   startFiler(t, server),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		}},
	}
}

// changeAfterLog changes the tree once the end of the log that fsck reads is set.
type changeAfterLog struct {
	*treewalktest.Filer
	change func(f *treewalktest.Filer)
}

func (s *changeAfterLog) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	if s.change != nil {
		s.Skew = time.Minute // past that end
		s.change(s.Filer)
	}
	return s.Filer.SubscribeMetadata(req, stream)
}

// silentFiler does not say up to where a listing has every change.
type silentFiler struct {
	*treewalktest.Filer
}

type silentListing struct {
	filer_pb.SeaweedFiler_ListEntriesServer
}

func (s silentListing) Send(resp *filer_pb.ListEntriesResponse) error {
	return s.SeaweedFiler_ListEntriesServer.Send(&filer_pb.ListEntriesResponse{Entry: resp.Entry})
}

func (f silentFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	return f.Filer.ListEntries(req, silentListing{stream})
}

// The log is read by the clock of the filer, and not by that of the shell.
func TestVolumeFsckReadsTheLogByTheFilersClock(t *testing.T) {
	f := treewalktest.NewFiler()
	f.Skew = -time.Hour
	f.Mkdir("/d")
	var once sync.Once
	f.BeforeList = func(dir string) {
		if dir == "/d" { // "/" was read
			once.Do(func() {
				f.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/", Entry: &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Size: 1, Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 11, Cookie: 1}}}}})
			})
		}
	}
	c := fsckOf(t, silentFiler{f}, false)
	if err := c.collectFilerFileIdAndPaths(map[string]map[uint32]VInfo{"dn1": {7: {}}}, false, nil, 0, 0); err != nil {
		t.Fatal(err)
	}
	found := false
	if err := c.readFilerFileIdFile(7, func(needleId types.NeedleId, _ util.FullPath, _ []byte) { found = found || needleId == 11 }); err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Error("the chunk that came during the walk is not counted")
	}
}

// A walk misses a file that is moved from a directory it has not read yet into one that
// it has, and then the file's chunks look like orphans.
func TestVolumeFsckCountsAFileMovedDuringTheWalk(t *testing.T) {
	chunk := func(fileKey uint64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Size: 1, Fid: &filer_pb.FileId{VolumeId: 7, FileKey: fileKey, Cookie: 1}}
	}
	put := func(f *treewalktest.Filer, path util.FullPath, chunks ...*filer_pb.FileChunk) {
		dir, name := path.DirAndName()
		f.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}, Chunks: chunks}})
	}
	for _, tc := range []struct {
		name        string
		manifest    bool
		linked      bool // /late/g is another name of /late/f
		findMissing bool
		change      func(f *treewalktest.Filer)
		later       func(f *treewalktest.Filer) // after what fsck reads of the log
		unresolved  int64
		want        map[string]int // whose chunk 11 is, and how often
	}{
		{name: "moved", change: func(f *treewalktest.Filer) { f.Rename("/late/f", "/early/0") }, want: map[string]int{"/early/0": 1}},
		{name: "moved on", change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
			f.Rename("/early/0", "/early/1")
		}, want: map[string]int{"/early/0": 1, "/early/1": 1}},
		{name: "moved over another file", change: func(f *treewalktest.Filer) { f.Rename("/late/f", "/early/a") }, want: map[string]int{"/early/a": 1}},
		// the parts of a multipart upload go into an object that is there already
		{name: "uploaded over another file", change: func(f *treewalktest.Filer) {
			put(f, "/early/a", chunk(11))
			f.Remove("/late/f")
		}, want: map[string]int{"/early/a": 1}},
		// an append takes one chunk from the log, not all that the file has
		{name: "appended to", change: func(f *treewalktest.Filer) {
			put(f, "/late/f", chunk(11), chunk(12))
			put(f, "/late/f", chunk(11), chunk(12), chunk(13))
		}, want: map[string]int{"/late/f": 1}},
		{name: "moved and deleted", change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
			f.Remove("/early/0")
		}, want: map[string]int{"/early/0": 1}},
		// its manifest went with it, which is no reason to purge nothing
		{name: "moved and deleted, with a manifest", manifest: true, change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
			f.Remove("/early/0")
		}, want: map[string]int{}},
		// no volume server has the manifest here, so fsck must purge nothing
		{name: "moved, and moved on later, with a manifest", manifest: true, change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
		}, later: func(f *treewalktest.Filer) { f.Rename("/early/0", "/early/1") }, unresolved: 1, want: map[string]int{"/early/0": 1}},
		{name: "moved, and another one in its place later, with a manifest", manifest: true, change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
		}, later: func(f *treewalktest.Filer) {
			f.Rename("/early/0", "/early/1")
			put(f, "/early/0", chunk(12))
		}, unresolved: 1, want: map[string]int{"/early/0": 1}},
		// the other name has the chunks even so
		{name: "both names of a linked file moved and one replaced, with a manifest", manifest: true, linked: true, change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
			f.Rename("/late/g", "/early/1")
			put(f, "/early/0", chunk(12))
		}, unresolved: 1, want: map[string]int{"/early/1": 1}},
		// its chunks are gone, and no file misses them
		{name: "moved and deleted, for missing chunks", findMissing: true, change: func(f *treewalktest.Filer) {
			f.Rename("/late/f", "/early/0")
			f.Remove("/early/0")
		}, want: map[string]int{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := treewalktest.NewFiler()
			eleven := chunk(11)
			eleven.IsChunkManifest = tc.manifest
			put(f, "/late/f", eleven)
			if tc.linked {
				for _, name := range []string{"f", "g"} {
					f.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/late", Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{eleven}, HardLinkId: []byte("link")}})
				}
			}
			put(f, "/early/a", chunk(10))

			earlyIsRead := make(chan struct{})
			var once sync.Once
			f.Listed = func(dir, name string) {
				if dir == "/early" && name == "a" { // the last one: "0" and "1" come before it
					once.Do(func() { close(earlyIsRead) })
				}
			}
			var change sync.Once
			f.BeforeList = func(dir string) {
				if dir == "/late" {
					<-earlyIsRead
					change.Do(func() { tc.change(f) })
				}
			}

			c := fsckOf(t, &changeAfterLog{f, tc.later}, tc.findMissing)
			if err := c.collectFilerFileIdAndPaths(map[string]map[uint32]VInfo{"dn1": {7: {}}}, false, nil, 0, 0); err != nil {
				t.Fatal(err)
			}
			got := map[string]int{}
			if err := c.readFilerFileIdFile(7, func(needleId types.NeedleId, path util.FullPath, _ []byte) {
				if needleId == 11 {
					got[string(path)]++
				}
			}); err != nil {
				t.Fatal(err)
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("the chunk belongs to %v, want %v", got, tc.want)
			}
			if unresolved := c.unresolvedManifestEntries.Load(); unresolved != tc.unresolved {
				t.Errorf("%d manifests could not be read, want %d", unresolved, tc.unresolved)
			}
		})
	}
}

// uncertainFiler does not say up to where its log is complete, as an older version, or
// can not read its log.
type uncertainFiler struct {
	stubFilerServer
	old   bool
	lists atomic.Int32
}

func (f *uncertainFiler) Ping(ctx context.Context, req *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	if f.old {
		return &filer_pb.PingResponse{StartTimeNs: time.Now().UnixNano()}, nil
	}
	return f.stubFilerServer.Ping(ctx, req)
}

func (f *uncertainFiler) KvGet(context.Context, *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {
	return &filer_pb.KvGetResponse{}, nil
}

func (f *uncertainFiler) SubscribeMetadata(*filer_pb.SubscribeMetadataRequest, filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	return errors.New("no log")
}

func (f *uncertainFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.lists.Add(1)
	return f.stubFilerServer.ListEntries(req, stream)
}

// A file may have been moved unseen, so nothing is purged then. A run that only reports
// goes on.
func TestVolumeFsckWithoutTheMovedFiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		old   bool
		purge bool
		want  string
	}{
		{name: "older filer, report", old: true, want: "upgrade the filers"},
		{name: "older filer, purge", old: true, purge: true, want: "upgrade the filers"},
		{name: "no log, report", want: "no log"},
		{name: "no log, purge", purge: true, want: "no log"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &uncertainFiler{old: tc.old, stubFilerServer: stubFilerServer{entries: map[string]*filer_pb.Entry{
				"/file": {Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 1}, Size: 10}}},
			}}}
			volumes := &orphansTestServer{appendAtNs: map[uint64]uint64{1: 1, 2: 1}}
			env := orphansTestEnv(t, "", f, startConfigureReplicationTestVolumeServer(t, volumes, 7))
			args := []string{"-v", "-cutoffTimeAgo=0"}
			if tc.purge {
				args = append(args, "-reallyDeleteFromVolume")
			}
			var output bytes.Buffer
			err := (&commandVolumeFsck{}).Do(args, env, &output)
			require.Empty(t, volumes.deleted, output.String())
			if tc.purge {
				require.ErrorContains(t, err, tc.want)
				if tc.old {
					require.Zero(t, f.lists.Load(), "the filer was read before it was asked")
				}
				return
			}
			require.NoError(t, err)
			require.Contains(t, output.String(), "WARNING: files that are moved")
			require.Contains(t, output.String(), tc.want)
			require.Contains(t, output.String(), "7,0200000000", "the orphan is not reported")
		})
	}
}
