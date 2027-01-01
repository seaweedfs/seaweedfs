package weed_server

import (
	"context"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func newAssignTestServer(fc *filer.FilerConf, diskType string) *FilerServer {
	return &FilerServer{
		option: &FilerOption{
			DiskType: diskType,
		},
		filer: &filer.Filer{
			DirBucketsPath:    "/buckets",
			FilerConf:         fc,
			MaxFilenameLength: 255,
		},
	}
}

func TestResolveAssignStorageOptionUsesBucketRuleBeforeFilerDiskDefault(t *testing.T) {
	fc := filer.NewFilerConf()
	if err := fc.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/zot",
		DiskType:       "disk",
	}); err != nil {
		t.Fatalf("set location conf: %v", err)
	}

	fs := newAssignTestServer(fc, "hdd")

	so, err := fs.resolveAssignStorageOption(context.Background(), &filer_pb.AssignVolumeRequest{
		Path: "/buckets/zot/.uploads/upload-id/0001_part.part",
	})
	if err != nil {
		t.Fatalf("resolve assign storage option: %v", err)
	}

	if got, want := so.Collection, "zot"; got != want {
		t.Fatalf("collection = %q, want %q", got, want)
	}
	if got, want := so.DiskType, "disk"; got != want {
		t.Fatalf("disk type = %q, want %q", got, want)
	}
}

func TestResolveAssignStorageOptionFallsBackToFilerDiskDefault(t *testing.T) {
	fs := newAssignTestServer(filer.NewFilerConf(), "hdd")

	so, err := fs.resolveAssignStorageOption(context.Background(), &filer_pb.AssignVolumeRequest{
		Path: "/tmp/unmatched/file.bin",
	})
	if err != nil {
		t.Fatalf("resolve assign storage option: %v", err)
	}

	if got, want := so.DiskType, "hdd"; got != want {
		t.Fatalf("disk type = %q, want %q", got, want)
	}
}

// What the filer stores on its own, the content of a remote object or the chunk
// manifest of an entry, goes to its -disk like an upload.
func TestFilerDiskDefaultIsForWhatTheFilerStoresItself(t *testing.T) {
	fs := newAssignTestServer(filer.NewFilerConf(), "ssd")

	cached, err := fs.detectStorageOption(context.Background(), "/buckets/b", "", "", 0, "", "", "", "")
	if err != nil {
		t.Fatalf("detect storage option: %v", err)
	}
	manifest, err := fs.applyStorageDefaultsToEntry(context.Background(), &filer.Entry{FullPath: "/dir/file.bin"})
	if err != nil {
		t.Fatalf("apply storage defaults: %v", err)
	}
	if cached.DiskType != "ssd" || manifest.DiskType != "ssd" {
		t.Fatalf("disk of a cached object %q, of a manifest %q, want ssd", cached.DiskType, manifest.DiskType)
	}
}

// A read-only path is a verdict, not a transport failure: it must come back as a
// successful RPC (so clients neither retry nor fail over) carrying READ_ONLY.
func TestAssignVolumeReadOnlyReturnsErrorCode(t *testing.T) {
	fc := filer.NewFilerConf()
	if err := fc.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/overquota",
		ReadOnly:       true,
	}); err != nil {
		t.Fatalf("set location conf: %v", err)
	}

	fs := newAssignTestServer(fc, "")

	resp, err := fs.AssignVolume(context.Background(), &filer_pb.AssignVolumeRequest{
		Path: "/buckets/overquota/x",
	})
	if err != nil {
		t.Fatalf("AssignVolume err = %v, want a response", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_READ_ONLY {
		t.Fatalf("AssignVolume error_code = %v, want %v", resp.ErrorCode, filer_pb.FilerError_READ_ONLY)
	}
	// Clients that predate error_code still get the old message.
	if want := "assign volume: read only: /buckets/overquota"; !strings.HasPrefix(resp.Error, want) {
		t.Fatalf("AssignVolume error = %q, want prefix %q", resp.Error, want)
	}
	if err := filer_pb.AssignVolumeResponseError(resp); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("AssignVolumeResponseError = %v, want ErrReadOnly", err)
	}
}

// A create on a read-only path must come back as a coded response, like
// AssignVolume. A gRPC error reaches clients as codes.Unknown, and they retry
// that like a filer outage.
func TestCreateEntryReadOnlyReturnsErrorCode(t *testing.T) {
	fc := filer.NewFilerConf()
	if err := fc.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/overquota",
		ReadOnly:       true,
	}); err != nil {
		t.Fatalf("set location conf: %v", err)
	}

	fs := newAssignTestServer(fc, "")

	resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/buckets/overquota/dir",
		Entry: &filer_pb.Entry{
			Name:       "x",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644},
		},
	})
	if err != nil {
		t.Fatalf("CreateEntry err = %v, want a response", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_READ_ONLY {
		t.Fatalf("CreateEntry error_code = %v, want %v", resp.ErrorCode, filer_pb.FilerError_READ_ONLY)
	}
	if want := "read only: /buckets/overquota"; !strings.HasPrefix(resp.Error, want) {
		t.Fatalf("CreateEntry error = %q, want prefix %q", resp.Error, want)
	}
}

// A bucket over quota still takes deletes. In a versioned bucket a delete stores
// a marker, so the flag quota enforcement sets lets that through and nothing else.
func TestOverQuotaBucketTakesDeleteRecords(t *testing.T) {
	const bucketRule = "/buckets/bkt/"
	marker := &filer_pb.Entry{
		Name:       "v_1",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0770},
		Extended:   map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")},
	}
	markerFolder := &filer_pb.Entry{
		Name:        "k" + s3_constants.VersionsFolder,
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: 0770 | uint32(os.ModeDir)},
		Extended:    map[string][]byte{s3_constants.ExtLatestVersionIsDeleteMarker: []byte("true")},
	}
	// deleting the latest version makes the folder name an older one, or none
	versionFolder := proto.Clone(markerFolder).(*filer_pb.Entry)
	versionFolder.Extended = map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte("v_0")}
	emptyFolder := proto.Clone(markerFolder).(*filer_pb.Entry)
	emptyFolder.Extended = nil
	plainFolder := proto.Clone(markerFolder).(*filer_pb.Entry)
	plainFolder.Name = "k"
	emptyObject := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileMode: 0770}}
	// entries carrying a delete's attribute without being what a delete stores
	remoteMarker := proto.Clone(marker).(*filer_pb.Entry)
	remoteMarker.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud", RemoteSize: 1 << 20}
	linkedMarker := proto.Clone(marker).(*filer_pb.Entry)
	linkedMarker.HardLinkId, linkedMarker.HardLinkCounter = []byte("link"), 2
	markedObject := &filer_pb.Entry{Name: "k", Attributes: marker.Attributes, Extended: marker.Extended}
	pointingFile := &filer_pb.Entry{Name: markerFolder.Name, Attributes: emptyObject.Attributes, Extended: markerFolder.Extended}

	for _, tc := range []struct {
		name  string
		quota int64
		rules []string // read-only
		dir   string
		entry *filer_pb.Entry
		taken bool
	}{
		{"delete marker", 1, []string{bucketRule}, "/buckets/bkt/k.versions", marker, true},
		{"versions folder naming a marker", 1, []string{bucketRule}, "/buckets/bkt", markerFolder, true},
		{"versions folder naming an older version", 1, []string{bucketRule}, "/buckets/bkt", versionFolder, true},
		{"versions folder naming none", 1, []string{bucketRule}, "/buckets/bkt", emptyFolder, true},
		{"other folder naming a marker", 1, []string{bucketRule}, "/buckets/bkt", plainFolder, false},
		{"empty object", 1, []string{bucketRule}, "/buckets/bkt", emptyObject, false},
		{"remote-backed marker", 1, []string{bucketRule}, "/buckets/bkt/k.versions", remoteMarker, false},
		{"hard link to a file, marked as one", 1, []string{bucketRule}, "/buckets/bkt/k.versions", linkedMarker, false},
		{"object marked as a delete marker", 1, []string{bucketRule}, "/buckets/bkt", markedObject, false},
		{"file marked as a versions folder", 1, []string{bucketRule}, "/buckets/bkt", pointingFile, false},
		{"locked by hand, no quota", 0, []string{bucketRule}, "/buckets/bkt/k.versions", marker, false},
		{"locked by hand, quota disabled", -1, []string{bucketRule}, "/buckets/bkt/k.versions", marker, false},
		{"locked above the bucket", 1, []string{bucketRule, "/buckets/"}, "/buckets/bkt/k.versions", marker, false},
		{"locked inside the bucket", 1, []string{bucketRule, "/buckets/bkt/k"}, "/buckets/bkt/k.versions", marker, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _ := newTxnTestServer(t, map[string]*filer.Entry{
				"/buckets/bkt": {Attr: filer.Attr{Mode: os.ModeDir | 0755}, Quota: tc.quota},
			})
			for _, prefix := range tc.rules {
				mustSetObjectTxnStorageConf(t, fs, &filer_pb.FilerConf_PathConf{LocationPrefix: prefix, ReadOnly: true})
			}
			want := filer_pb.FilerError_READ_ONLY
			if tc.taken {
				want = filer_pb.FilerError_OK
			}

			created, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
				Directory: tc.dir,
				Entry:     proto.Clone(tc.entry).(*filer_pb.Entry),
			})
			if err != nil || created.ErrorCode != want || tc.taken && created.Error != "" {
				t.Errorf("CreateEntry = %v %q %v, want %v", created.GetErrorCode(), created.GetError(), err, want)
			}

			resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey: "/buckets/bkt/k",
				Mutations: []*filer_pb.ObjectMutation{
					{Type: filer_pb.ObjectMutation_PUT, Directory: tc.dir, Entry: proto.Clone(tc.entry).(*filer_pb.Entry)},
				},
			})
			if err != nil || resp.ErrorCode != want || tc.taken && resp.Error != "" {
				t.Errorf("ObjectTransaction = %v %q %v, want %v", resp.GetErrorCode(), resp.GetError(), err, want)
			}
			_, err = fs.filer.FindEntry(context.Background(), util.NewFullPath(tc.dir, tc.entry.Name))
			if (err == nil) != tc.taken {
				t.Errorf("stored = %v (%v), want %v", err == nil, err, tc.taken)
			}
		})
	}
}

// lookupHookStore calls onLookup when bucket b is looked up.
type lookupHookStore struct {
	*renameTestStore
	onLookup func()
}

func (s *lookupHookStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if p == "/buckets/bkt" {
		s.onLookup()
	}
	return s.renameTestStore.FindEntry(ctx, p)
}

// A lock that arrives while the bucket's quota is read refuses the marker: the
// exemption is judged on the rules that refuse.
func TestOverQuotaExemptionSeesTheRulesThatRefuse(t *testing.T) {
	rules := func(prefixes ...string) *filer.FilerConf {
		fc := filer.NewFilerConf()
		for _, prefix := range prefixes {
			if err := fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: prefix, ReadOnly: true}); err != nil {
				t.Fatalf("set location conf: %v", err)
			}
		}
		return fc
	}
	store := &lookupHookStore{renameTestStore: newRenameTestStore()}
	store.entries["/buckets/bkt"] = &filer.Entry{FullPath: "/buckets/bkt", Attr: filer.Attr{Mode: os.ModeDir | 0755}, Quota: 1}
	f := newRenameTestFiler(t, store)
	f.DirBucketsPath, f.FilerConf = "/buckets", rules("/buckets/bkt/")
	fs := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	// as a filer.conf reload does, during the lookup
	store.onLookup = func() { f.FilerConf = rules("/buckets/bkt/", "/buckets/bkt/k") }

	resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/buckets/bkt/k.versions",
		Entry: &filer_pb.Entry{Name: "v_1", Attributes: &filer_pb.FuseAttributes{FileMode: 0770},
			Extended: map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")}},
	})
	if err != nil || resp.ErrorCode != filer_pb.FilerError_READ_ONLY {
		t.Fatalf("CreateEntry = %v %q %v, want READ_ONLY", resp.GetErrorCode(), resp.GetError(), err)
	}
}

func TestResolveAssignStorageOptionKeepsScopedCallerInPathCollection(t *testing.T) {
	fs := newAssignTestServer(filer.NewFilerConf(), "hdd")
	scoped := withScopeKeepOnly(context.Background())
	path := "/buckets/zot/file.bin"

	for _, collection := range []string{"", "zot"} {
		so, err := fs.resolveAssignStorageOption(scoped, &filer_pb.AssignVolumeRequest{Path: path, Collection: collection})
		if err != nil || so.Collection != "zot" {
			t.Fatalf("scoped assign with collection %q: so=%+v err=%v, want collection zot", collection, so, err)
		}
	}
	if _, err := fs.resolveAssignStorageOption(scoped, &filer_pb.AssignVolumeRequest{Path: path, Collection: "other"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("scoped assign into another collection: %v, want PermissionDenied", err)
	}
	if resp, err := fs.AssignVolume(scoped, &filer_pb.AssignVolumeRequest{Path: path, Collection: "other", Count: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("scoped AssignVolume into another collection: resp=%v err=%v, want PermissionDenied", resp, err)
	}
	store := newRenameTestStore()
	fs.filer = newRenameTestFiler(t, store)
	fs.filer.DirBucketsPath = "/buckets"
	so, err := fs.resolveAssignStorageOption(context.Background(), &filer_pb.AssignVolumeRequest{Path: path, Collection: "other"})
	if err != nil || so.Collection != "other" {
		t.Fatalf("unscoped assign: so=%+v err=%v, want collection other", so, err)
	}
}

// The estimate of a token that is bound to a path is at most what an upload there takes.
func TestAssignEstimateOfScopedCaller(t *testing.T) {
	const mib = 1 << 20
	fs := newAssignTestServer(filer.NewFilerConf(), "hdd")
	scoped := withScopeKeepOnly(context.Background())
	for _, tc := range []struct {
		ctx          context.Context
		maxMB        int
		count        int32
		size         uint64
		wantN, wantB uint64
	}{
		{scoped, 4, 1, 2 * mib, 1, 2 * mib},
		{scoped, 4, 1, 1 << 62, 1, 4 * mib},
		{scoped, 0, 1, 1 << 62, 1, 4 * mib},
		{scoped, 512, 3, 1 << 62, 1, 512 * mib},
		{scoped, 4, 50, 2 * mib, 50, 2 * mib},
		{scoped, 4, math.MaxInt32, 2 * mib, 128, 2 * mib},
		{scoped, 4, math.MaxInt32, 0, 64, 0},
		{context.Background(), 4, 1000, 1 << 40, 1000, 1 << 40},
	} {
		fs.option.MaxMB = tc.maxMB
		request, alternative := fs.assignRequests(tc.ctx, &operation.StorageOption{DataCenter: "dc1"}, &filer_pb.AssignVolumeRequest{Count: tc.count, ExpectedDataSize: tc.size})
		for _, r := range []*operation.VolumeAssignRequest{request, alternative} {
			if r == nil || r.Count != tc.wantN || r.ExpectedDataSize != tc.wantB {
				t.Errorf("%d of %d bytes with -maxMB=%d: %+v, want %d of %d", tc.count, tc.size, tc.maxMB, r, tc.wantN, tc.wantB)
			}
		}
	}
}

func TestAssignVolumePlacementOnly(t *testing.T) {
	fs := newAssignTestServer(filer.NewFilerConf(), "hdd")
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(filer_pb.PlacementOnlyKey, "true"))
	resp, err := fs.AssignVolume(ctx, &filer_pb.AssignVolumeRequest{Path: "/buckets/zot/alice/file", Count: 1})
	if err != nil || resp.GetCollection() != "zot" || resp.GetFileId() != "" || resp.GetLocation() != nil {
		t.Fatalf("placement-only response %v, %v", resp, err)
	}
}

// A bucket of that name keeps the collection when it is deleted.
func TestAssignMarksACollectionNamedOutsideItsBucket(t *testing.T) {
	store := newRenameTestStore()
	fs := newAssignTestServer(filer.NewFilerConf(), "")
	fs.filer = newRenameTestFiler(t, store)
	fs.filer.DirBucketsPath = "/buckets"
	fs.filer.MasterClient.FilerGroup = ""
	for _, tc := range []struct {
		path, collection string
		marked           bool
	}{
		{"/share/plan.txt", "", false},
		{"/buckets/zot/plan.txt", "", false},
		{"/buckets/zot/plan.txt", "zot", false},
		{"/share/plan.txt", "zot", true},
	} {
		if _, err := fs.resolveAssignStorageOption(context.Background(), &filer_pb.AssignVolumeRequest{Path: tc.path, Collection: tc.collection}); err != nil {
			t.Fatalf("%+v: %v", tc, err)
		}
		_, err := fs.filer.FindEntry(context.Background(), filer.SharedCollectionsDir+"/zot")
		if marked := err == nil; marked != tc.marked {
			t.Errorf("%+v: marked %v (%v)", tc, marked, err)
		}
	}
}

// S3 makes its buckets exclusively, which is a transaction on some stores.
func TestExclusiveCreateOfABucketMarksACollectionThatIsThere(t *testing.T) {
	for name, newStore := range map[string]func(t *testing.T) filer.FilerStore{
		"map":      func(t *testing.T) filer.FilerStore { return newRenameTestStore() },
		"leveldb2": newLevelDB2Store,
	} {
		t.Run(name, func(t *testing.T) {
			fs, _ := newReuseManifestServer(t, newStore(t))
			fs.filer.DirBucketsPath = "/buckets"
			fs.filer.MasterClient.FilerGroup = ""
			for _, bucket := range []string{"there-first", "normal"} {
				now := time.Now().Unix()
				resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
					Directory: "/buckets",
					OExcl:     true,
					Entry:     &filer_pb.Entry{Name: bucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Crtime: now, Mtime: now}},
				})
				if err != nil || resp.Error != "" {
					t.Fatalf("make %s: %v %v", bucket, resp, err)
				}
				_, err = fs.filer.FindEntry(context.Background(), util.NewFullPath(filer.SharedCollectionsDir, bucket))
				if marked := err == nil; marked != (bucket == "there-first") {
					t.Errorf("%s: marked %v (%v)", bucket, marked, err)
				}
			}
		})
	}
}

func TestUpdateOfABucketDoesNotMarkItsCollection(t *testing.T) {
	now := time.Now().Unix()
	ifExists := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}}
	// the fake master lists its collection
	bucket := func(how string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "there-first", IsDirectory: true, Extended: map[string][]byte{"how": []byte(how)},
			Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Crtime: now, Mtime: now}}
	}
	create := func(req *filer_pb.CreateEntryRequest) func(*FilerServer, string) (string, error) {
		return func(fs *FilerServer, how string) (string, error) {
			req.Directory, req.Entry = "/buckets", bucket(how)
			resp, err := fs.CreateEntry(context.Background(), req)
			return resp.GetError(), err
		}
	}
	mutate := func(req *filer_pb.ObjectTransactionRequest, m *filer_pb.ObjectMutation) func(*FilerServer, string) (string, error) {
		return func(fs *FilerServer, how string) (string, error) {
			m.Directory = "/buckets"
			if m.Type == filer_pb.ObjectMutation_PUT {
				m.Entry = bucket(how)
			} else {
				m.Name, m.SetExtended = "there-first", map[string][]byte{"how": []byte(how)}
			}
			req.LockKey, req.Mutations = "/buckets/there-first", []*filer_pb.ObjectMutation{m}
			resp, err := fs.ObjectTransaction(context.Background(), req)
			return resp.GetError(), err
		}
	}
	updates := map[string]func(*FilerServer, string) (string, error){
		"create":             create(&filer_pb.CreateEntryRequest{}),
		"conditional create": create(&filer_pb.CreateEntryRequest{Condition: ifExists}),
		"update": func(fs *FilerServer, how string) (string, error) {
			_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/buckets", Entry: bucket(how)})
			return "", err
		},
		"put":             mutate(&filer_pb.ObjectTransactionRequest{}, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT}),
		"conditional put": mutate(&filer_pb.ObjectTransactionRequest{Condition: ifExists}, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT}),
		"patch":           mutate(&filer_pb.ObjectTransactionRequest{}, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED}),
	}
	for store, newStore := range map[string]func(t *testing.T) filer.FilerStore{
		"map":      func(t *testing.T) filer.FilerStore { return newRenameTestStore() },
		"leveldb2": newLevelDB2Store,
	} {
		for how, update := range updates {
			t.Run(store+"/"+how, func(t *testing.T) {
				fs, _ := newReuseManifestServer(t, newStore(t))
				fs.filer.DirBucketsPath = "/buckets"
				fs.filer.MasterClient.FilerGroup = ""
				ctx := context.Background()
				if err := fs.filer.Store.InsertEntry(ctx, filer.FromPbEntry("/buckets", bucket(""))); err != nil {
					t.Fatal(err)
				}
				if refused, err := update(fs, how); err != nil || refused != "" {
					t.Fatalf("update: %v %v", refused, err)
				}
				if entry, err := fs.filer.FindEntry(ctx, "/buckets/there-first"); err != nil || string(entry.Extended["how"]) != how {
					t.Fatalf("not updated: %v %v", entry, err)
				}
				if _, err := fs.filer.FindEntry(ctx, filer.SharedCollectionsDir+"/there-first"); !errors.Is(err, filer_pb.ErrNotFound) {
					t.Errorf("the collection is marked (%v)", err)
				}
			})
		}
	}
}
