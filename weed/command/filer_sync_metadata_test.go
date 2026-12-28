package command

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// entryFiler keeps entries by path: the source cluster answers lookups from
// it, and the destination cluster is written into it.
type entryFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
	creates int
}

func (f *entryFiler) get(path string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[path]
}

func (f *entryFiler) put(dir string, entry *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[string(util.NewFullPath(dir, entry.Name))] = proto.Clone(entry).(*filer_pb.Entry)
}

func (f *entryFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if e := f.get(string(util.NewFullPath(req.Directory, req.Name))); e != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(e).(*filer_pb.Entry)}, nil
	}
	return nil, filer_pb.ErrNotFound
}

func (f *entryFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.put(req.Directory, req.Entry)
	f.mu.Lock()
	f.creates++
	f.mu.Unlock()
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *entryFiler) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.put(req.Directory, req.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func startEntryFiler(t *testing.T, entries map[string]*filer_pb.Entry) (*entryFiler, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &entryFiler{entries: entries}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, f)
	go server.Serve(listener)
	t.Cleanup(func() { server.Stop(); pb.InvalidateGrpcConnection(listener.Addr().String()) })
	return f, listener.Addr().String()
}

// An object lock set or changed after the upload, and the latest version
// pointer a versioned PUT sets on the .versions directory, are in-place
// metadata updates. They must reach a destination that already holds the
// version, whether filer.sync replicates deletes or not. Without deletes the
// copy is the one that outlives the source's, so it keeps the longer
// retention; with deletes it mirrors the source.
func TestFilerSyncCarriesInPlaceMetadataUpdates(t *testing.T) {
	now := time.Now().Unix()
	const day = int64(24 * 3600)
	version := func(fileId, sourceFileId string, retainUntil, wormTsNs int64) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "v_1",
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, FileSize: 341},
			Chunks: []*filer_pb.FileChunk{{
				FileId: fileId, SourceFileId: sourceFileId, Size: 341, ETag: "etag-of-v_1",
			}},
			Extended: map[string][]byte{
				s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeGovernance),
				s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(retainUntil, 10)),
			},
			WormEnforcedAtTsNs: wormTsNs,
		}
	}
	versionsDir := func(latest string) *filer_pb.Entry {
		e := &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1000}}
		if latest != "" {
			e.Extended = map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte(latest)}
		}
		return e
	}
	const dir, versionsPath, versionPath = "/buckets/b", "/buckets/b/o.versions", "/buckets/b/o.versions/v_1"

	for _, tt := range []struct {
		name      string
		deletes   bool
		wantUntil int64
	}{
		{"deletes not replicated", false, now + 8*day},
		{"deletes replicated", true, now + 6*day},
	} {
		t.Run(tt.name, func(t *testing.T) {
			src, srcAddr := startEntryFiler(t, map[string]*filer_pb.Entry{})
			dst, dstAddr := startEntryFiler(t, map[string]*filer_pb.Entry{
				versionsPath: versionsDir(""),
				versionPath:  version("7,01", "5,01", now+7*day, 0),
			})
			filerSource := &source.FilerSource{}
			if err := filerSource.DoInitialize(srcAddr, srcAddr, dir, false); err != nil {
				t.Fatalf("source: %v", err)
			}
			filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
			dataSink := &filersink.FilerSink{}
			if err := dataSink.DoInitialize("", dstAddr, dir, "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false); err != nil {
				t.Fatalf("sink: %v", err)
			}
			dataSink.SetSourceFiler(filerSource)
			processFn := genProcessFunction(dir, dir, nil, nil, nil, nil, dataSink, tt.deletes, false)

			apply := func(parent string, oldEntry, newEntry *filer_pb.Entry) {
				t.Helper()
				src.put(parent, newEntry)
				if err := processFn(&filer_pb.SubscribeMetadataResponse{
					Directory: parent,
					EventNotification: &filer_pb.EventNotification{
						OldEntry: oldEntry, NewEntry: newEntry, NewParentPath: parent,
					},
				}); err != nil {
					t.Fatalf("process: %v", err)
				}
			}
			// PutObjectRetention seconds after the upload: 7 days become 8
			apply(versionsPath, version("5,01", "", now+7*day, 0), version("5,01", "", now+8*day, 42))
			// the PUT sets the latest version pointer on the .versions directory
			apply(dir, versionsDir(""), versionsDir("v_1"))
			// a later PutObjectRetention with a governance bypass shortens it to 6
			apply(versionsPath, version("5,01", "", now+8*day, 42), version("5,01", "", now+6*day, 43))

			copied := dst.get(versionPath)
			if until, _ := strconv.ParseInt(string(copied.GetExtended()[s3_constants.ExtRetentionUntilDateKey]), 10, 64); until != tt.wantUntil {
				t.Fatalf("retain until %d, want %d", until, tt.wantUntil)
			}
			if copied.GetWormEnforcedAtTsNs() != 43 {
				t.Fatalf("WORM stamp %d, want the source's 43", copied.GetWormEnforcedAtTsNs())
			}
			if c := copied.GetChunks(); len(c) != 1 || c[0].GetFileIdString() != "7,01" {
				t.Fatalf("the copy must keep its chunk, got %v", c)
			}
			if latest := dst.get(versionsPath).GetExtended()[s3_constants.ExtLatestVersionFileNameKey]; string(latest) != "v_1" {
				t.Fatalf("latest version pointer %q, want v_1", latest)
			}
			dst.mu.Lock()
			creates := dst.creates
			dst.mu.Unlock()
			if creates != 0 {
				t.Fatalf("existing entries must be updated, not created again: %d creates", creates)
			}
		})
	}
}

// filer.sync replays events after a restart, or from -a.fromTsMs. An event
// older than what the destination already took must not roll it back: not
// the tags, not the latest version pointer, and not the source file id of a
// chunk that the source stored again under a new file id.
func TestFilerSyncOlderReplayKeepsLaterMetadata(t *testing.T) {
	const dir, versionsPath, versionPath = "/buckets/b", "/buckets/b/o.versions", "/buckets/b/o.versions/v_1"
	version := func(fileId, sourceFileId, tag string, commitTsNs int64) *filer_pb.Entry {
		e := &filer_pb.Entry{
			Name:       "v_1",
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, FileSize: 341},
			Chunks: []*filer_pb.FileChunk{{
				FileId: fileId, SourceFileId: sourceFileId, Size: 341, ETag: "etag-of-v_1",
			}},
			CommitTsNs: commitTsNs,
		}
		if tag != "" {
			e.Extended = map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "t": []byte(tag)}
		}
		return e
	}
	versionsDir := func(latest string, commitTsNs int64) *filer_pb.Entry {
		e := &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1000}, CommitTsNs: commitTsNs}
		if latest != "" {
			e.Extended = map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte(latest)}
		}
		return e
	}
	// the source's log: tag 1 and pointer v_1, then tag 2 with the chunk
	// stored again under a new file id, and pointer v_2
	tag1, pointer1 := version("5,01", "", "1", 100), versionsDir("v_1", 110)
	tag2, pointer2 := version("9,02", "", "2", 200), versionsDir("v_2", 210)

	_, srcAddr := startEntryFiler(t, map[string]*filer_pb.Entry{versionPath: tag2, versionsPath: pointer2})
	dst, dstAddr := startEntryFiler(t, map[string]*filer_pb.Entry{
		versionsPath: versionsDir("", 0),
		versionPath:  version("7,01", "5,01", "", 0),
	})
	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize(srcAddr, srcAddr, dir, false); err != nil {
		t.Fatalf("source: %v", err)
	}
	filerSource.SetGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	dataSink := &filersink.FilerSink{}
	if err := dataSink.DoInitialize("", dstAddr, dir, "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false); err != nil {
		t.Fatalf("sink: %v", err)
	}
	dataSink.SetSourceFiler(filerSource)
	processFn := genProcessFunction(dir, dir, nil, nil, nil, nil, dataSink, false, false)
	apply := func(parent string, oldEntry, newEntry *filer_pb.Entry) {
		t.Helper()
		if err := processFn(&filer_pb.SubscribeMetadataResponse{
			Directory: parent,
			EventNotification: &filer_pb.EventNotification{
				OldEntry: oldEntry, NewEntry: newEntry, NewParentPath: parent,
			},
		}); err != nil {
			t.Fatalf("process: %v", err)
		}
	}

	// the later events first, then the earlier ones replayed
	apply(versionsPath, tag1, tag2)
	apply(dir, pointer1, pointer2)
	apply(versionsPath, version("5,01", "", "", 50), tag1)
	apply(dir, versionsDir("", 60), pointer1)

	copied := dst.get(versionPath)
	if tag := string(copied.GetExtended()[s3_constants.AmzObjectTaggingPrefix+"t"]); tag != "2" {
		t.Fatalf("tag %q, want the later 2", tag)
	}
	if c := copied.GetChunks(); len(c) != 1 || c[0].GetFileIdString() != "7,01" || c[0].GetSourceFileIdString() != "9,02" {
		t.Fatalf("the copy must keep its chunk naming 9,02, got %v", c)
	}
	if latest := dst.get(versionsPath).GetExtended()[s3_constants.ExtLatestVersionFileNameKey]; string(latest) != "v_2" {
		t.Fatalf("latest version pointer %q, want the later v_2", latest)
	}
	dst.mu.Lock()
	creates := dst.creates
	dst.mu.Unlock()
	if creates != 0 {
		t.Fatalf("existing entries must be updated, not created again: %d creates", creates)
	}
}
