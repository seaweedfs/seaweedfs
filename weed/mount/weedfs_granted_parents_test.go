package mount

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func scopedToken(key security.SigningKey, id string, prefixes ...string) security.EncodedJwt {
	return security.GenJwtForFilerScope(key, time.Hour, id, prefixes, nil)
}

func TestNewGrantedParents(t *testing.T) {
	key := randomFilerKey(t)
	for _, tt := range []struct {
		name     string
		root     string
		token    security.EncodedJwt
		prefixes []string
		names    map[string][]string
	}{
		{name: "one name starts with the other", root: "/buckets", token: scopedToken(key, "t", "/buckets/a/u10", "/buckets/a/u1"),
			prefixes: []string{"/buckets/a/u1", "/buckets/a/u10"},
			names:    map[string][]string{"/buckets": {"a"}, "/buckets/a": {"u1", "u10"}}},
		{name: "read prefixes too", root: "/", token: security.GenJwtForFilerScope(key, time.Hour, "t", []string{"/b/u1"}, []string{"/b/p/w"}),
			prefixes: []string{"/b/p/w", "/b/u1"},
			names:    map[string][]string{"/": {"b"}, "/b": {"p", "u1"}, "/b/p": {"w"}}},
		{name: "a prefix below another", root: "/b", token: scopedToken(key, "t", "/b/x/y/z", "/b/x", "/b/x-1"),
			prefixes: []string{"/b/x", "/b/x-1"},
			names:    map[string][]string{"/b": {"x", "x-1"}}},
		{name: "a prefix elsewhere", root: "/b", token: scopedToken(key, "t", "/b/x", "/c/y", "/bb"),
			prefixes: []string{"/b/x"},
			names:    map[string][]string{"/b": {"x"}}},
		{name: "the root is granted", root: "/b", token: scopedToken(key, "t", "/b", "/b/x")},
		{name: "the root is below a prefix", root: "/b/x/y", token: scopedToken(key, "t", "/b/x")},
		{name: "an empty root", root: "", token: scopedToken(key, "t", "/b/x")},
		{name: "a relative root", root: "b", token: scopedToken(key, "t", "/b/x")},
		{name: "nothing granted below the root", root: "/b", token: scopedToken(key, "t", "/c")},
		{name: "not scoped", root: "/b", token: security.GenJwtForFilerAdmin(key, 3600)},
		{name: "a prefix the filer refuses", root: "/b", token: scopedToken(key, "t", "/b/x", "/b/../c")},
		{name: "undecodable", root: "/b", token: "opaque-token"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := newGrantedParents(tt.root, tt.token)
			if tt.prefixes == nil {
				if p != nil {
					t.Fatalf("made up %+v, want nothing", p)
				}
				return
			}
			if p == nil {
				t.Fatal("made up nothing")
			}
			if !slices.Equal(p.prefixes, tt.prefixes) {
				t.Errorf("prefixes = %v, want %v", p.prefixes, tt.prefixes)
			}
			if len(p.names) != len(tt.names) {
				t.Errorf("names = %v, want %v", p.names, tt.names)
			}
			for dir, names := range tt.names {
				if !slices.Equal(p.names[dir], names) {
					t.Errorf("names in %s = %v, want %v", dir, p.names[dir], names)
				}
			}
		})
	}
}

// scopedFiler holds directories and, as a filer does with a scoped token,
// refuses every path outside the token's prefixes, and a create that has it
// check for a missing directory outside them. It records what it refused and was
// asked to change.
type scopedFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	subscribed chan *filer_pb.SubscribeMetadataRequest

	mu      sync.Mutex
	dirs    []string
	refused []string
	created []string
}

func (f *scopedFiler) admit(ctx context.Context, path string) error {
	md, _ := metadata.FromIncomingContext(ctx)
	prefixes, ok := security.FilerTokenPrefixes(security.EncodedJwt(strings.TrimPrefix(joinAuthorization(md), "Bearer ")))
	if ok && security.MetadataPathInScope(path, prefixes) {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refused = append(f.refused, path)
	return status.Errorf(codes.PermissionDenied, "%s is outside the token's scope", path)
}

func (f *scopedFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Capabilities: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityCreateChecksDirectory)}}, nil
}

func (f *scopedFiler) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	path := string(util.NewFullPath(in.Directory, in.Name))
	if err := f.admit(ctx, path); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !slices.Contains(f.dirs, path) {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: in.Name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o700), Crtime: 1}}}, nil
}

func (f *scopedFiler) ListEntries(in *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if err := f.admit(stream.Context(), in.Directory); err != nil {
		return err
	}
	stream.SetTrailer(metadata.Pairs(filer_pb.ListSnapshotTsNsTrailerKey, "4242"))
	return nil
}

func (f *scopedFiler) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	path := string(util.NewFullPath(in.Directory, in.Entry.Name))
	if err := f.admit(ctx, path); err != nil {
		return nil, err
	}
	f.mu.Lock()
	missing := !slices.Contains(f.dirs, in.Directory)
	f.mu.Unlock()
	if missing && !in.SkipCheckParentDirectory {
		if err := f.admit(ctx, in.Directory); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, path)
	f.dirs = append(f.dirs, path)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *scopedFiler) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return &filer_pb.UpdateEntryResponse{}, f.admit(ctx, string(util.NewFullPath(in.Directory, in.Entry.Name)))
}

func (f *scopedFiler) SubscribeMetadata(in *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	for _, p := range append([]string{in.PathPrefix}, in.PathPrefixes...) {
		if p != "/etc/seaweedfs/filer.conf" {
			if err := f.admit(stream.Context(), p); err != nil {
				return err
			}
		}
	}
	f.subscribed <- in
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (f *scopedFiler) refusals() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.refused)
}

// newScopedMount is a mount of "/" with the token in the returned file, on a
// filer that has dirs.
func newScopedMount(t *testing.T, token security.EncodedJwt, dirs ...string) (wfs *WFS, fake *scopedFiler, tokenFile string) {
	t.Helper()
	wfs = newInvalidateTestWFS(t)
	fake = &scopedFiler{subscribed: make(chan *filer_pb.SubscribeMetadataRequest, 4), dirs: dirs}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
	wfs.option.FilerMountRootPath = "/"
	wfs.option.MountMode = os.ModeDir | 0o750
	wfs.option.MountUid, wfs.option.MountGid = 1000, 7
	wfs.option.MountMtime, wfs.option.MountCtime = time.Unix(11, 0), time.Unix(12, 0)
	tokenFile = filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, tokenFile, string(token))
	wfs.option.FilerTokenSource = security.FilerTokenFile(tokenFile)
	wfs.parents.Store(newGrantedParents("/", token))
	return wfs, fake, tokenFile
}

// listNames lists dir as a readdir does: it caches the directory and reads the
// cache.
func listNames(t *testing.T, wfs *WFS, dir util.FullPath) (names []string) {
	t.Helper()
	wfs.inodeToPath.Lookup(dir, 12, true, false, 0, true) // only a directory the kernel knows is cached
	if err := wfs.ensureDirectoryVisited(context.Background(), dir); err != nil {
		t.Fatalf("list %s: %v", dir, err)
	}
	if _, err := wfs.metaCache.ListDirectoryEntries(context.Background(), dir, "", false, 100, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	}); err != nil {
		t.Fatalf("read the listing of %s: %v", dir, err)
	}
	return names
}

func TestMadeUpParentsShowOnlyGrantedPrefixes(t *testing.T) {
	token := scopedToken(randomFilerKey(t), "t", "/b/a/u1", "/b/a/missing", "/c/w")
	wfs, fake, _ := newScopedMount(t, token, "/b/a/u1", "/b/a/u10", "/b/a/u2", "/c/w")
	ctx := context.Background()

	// Before anything is listed, then from the cached listings.
	for _, listed := range []bool{false, true} {
		if listed {
			for dir, want := range map[util.FullPath][]string{"/": {"b", "c"}, "/b": {"a"}, "/b/a": {"u1"}, "/c": {"w"}} {
				if got := listNames(t, wfs, dir); !slices.Equal(got, want) {
					t.Errorf("names in %s = %v, want %v", dir, got, want)
				}
			}
		}
		for _, missing := range []util.FullPath{"/x", "/b/x", "/b/a/u10", "/b/a/u2", "/b/a/missing"} {
			if _, _, code := wfs.lookupEntry(ctx, missing); code != fuse.ENOENT {
				t.Errorf("listed=%v: lookup of %s = %v, want ENOENT", listed, missing, code)
			}
		}
		parent, _, code := wfs.lookupEntry(ctx, "/b/a")
		if code != fuse.OK {
			t.Fatalf("listed=%v: lookup of a parent = %v", listed, code)
		}
		if !parent.IsDirectory() || parent.Mode.Perm() != 0o750 || parent.Uid != 1000 || parent.Gid != 7 || parent.Crtime.Unix() != 12 {
			t.Errorf("listed=%v: a parent is %+v, want the attributes of the root", listed, parent.Attr)
		}
		granted, _, code := wfs.lookupEntry(ctx, "/b/a/u1")
		if code != fuse.OK || granted.Mode.Perm() != 0o700 {
			t.Errorf("listed=%v: lookup of a granted prefix = %v %+v, want the filer's entry", listed, code, granted)
		}
	}
	if refused := fake.refusals(); len(refused) != 0 {
		t.Errorf("the filer was asked for %v", refused)
	}
	if !wfs.RootIsMadeUp() {
		t.Error("the root is not reported as made up")
	}
	if tsNs, err := wfs.filerLogPosition(); err != nil || tsNs != 4242 {
		t.Errorf("log position = %d, %v, want that of a granted prefix", tsNs, err)
	}
}

// A listing is read in pages, from a name on, and by prefix.
func TestMadeUpListingHonorsRange(t *testing.T) {
	token := scopedToken(randomFilerKey(t), "t", "/u1", "/u10", "/u2", "/v")
	wfs, _, _ := newScopedMount(t, token, "/u1", "/u10", "/u2", "/v")
	for _, tt := range []struct {
		prefix, from string
		inclusive    bool
		limit        uint32
		want         []string
	}{
		{want: []string{"u1", "u10", "u2", "v"}},
		{prefix: "u1", want: []string{"u1", "u10"}},
		{from: "u10", want: []string{"u2", "v"}},
		{from: "u10", inclusive: true, want: []string{"u10", "u2", "v"}},
		{from: "u1", limit: 2, want: []string{"u10", "u2"}},
	} {
		var got []string
		err := wfs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.SeaweedList(context.Background(), client, "/", tt.prefix, func(entry *filer_pb.Entry, _ bool) error {
				got = append(got, entry.Name)
				return nil
			}, tt.from, tt.inclusive, tt.limit)
		})
		if err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("%+v: listed %v, %v", tt, got, err)
		}
	}
}

func TestMadeUpParentsRefuseChanges(t *testing.T) {
	token := scopedToken(randomFilerKey(t), "t", "/a/u1", "/a/new")
	wfs, fake, _ := newScopedMount(t, token, "/a", "/a/u1", "/a/u10")
	dir := wfs.inodeToPath.Lookup("/a", 12, true, false, 0, true)
	own := wfs.inodeToPath.Lookup("/a/u1", 1, true, false, 0, true)
	file := wfs.inodeToPath.Lookup("/a/u1/f", 1, false, false, 0, true)
	in := func(node uint64) fuse.InHeader { return fuse.InHeader{NodeId: node} }

	for name, change := range map[string]func() fuse.Status{
		"mkdir": func() fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in(dir)}, "x", &fuse.EntryOut{})
		},
		"mkdir in the root": func() fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in(1)}, "x", &fuse.EntryOut{})
		},
		"mkdir of a name that starts like a prefix": func() fuse.Status {
			return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in(dir)}, "u10", &fuse.EntryOut{})
		},
		"create": func() fuse.Status {
			return wfs.Create(nil, &fuse.CreateIn{InHeader: in(dir)}, "x", &fuse.CreateOut{})
		},
		"mknod": func() fuse.Status {
			return wfs.Mknod(nil, &fuse.MknodIn{InHeader: in(dir)}, "x", &fuse.EntryOut{})
		},
		"symlink": func() fuse.Status {
			h := in(dir)
			return wfs.Symlink(nil, &h, "target", "x", &fuse.EntryOut{})
		},
		"link": func() fuse.Status {
			return wfs.Link(nil, &fuse.LinkIn{InHeader: in(dir), Oldnodeid: file}, "x", &fuse.EntryOut{})
		},
		"unlink": func() fuse.Status {
			h := in(dir)
			return wfs.Unlink(nil, &h, "u10")
		},
		"rmdir of a parent": func() fuse.Status {
			h := in(1)
			return wfs.Rmdir(nil, &h, "a")
		},
		"rename into a parent": func() fuse.Status {
			return wfs.Rename(nil, &fuse.RenameIn{InHeader: in(own), Newdir: dir}, "f", "x")
		},
		"rename out of a parent": func() fuse.Status {
			return wfs.Rename(nil, &fuse.RenameIn{InHeader: in(1), Newdir: own}, "a", "x")
		},
		"setattr": func() fuse.Status {
			return wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: in(dir), Valid: fuse.FATTR_MODE, Mode: 0o777}}, &fuse.AttrOut{})
		},
		"setxattr": func() fuse.Status {
			return wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: in(dir)}, "user.x", []byte("1"))
		},
		"removexattr": func() fuse.Status {
			h := in(dir)
			return wfs.RemoveXAttr(nil, &h, "user.x")
		},
	} {
		if code := change(); code != fuse.EACCES {
			t.Errorf("%s = %v, want EACCES", name, code)
		}
	}
	wfs.saveDirTimes(dir, "/a", time.Now())
	if refused := fake.refusals(); len(refused) != 0 {
		t.Errorf("the filer was asked for %v", refused)
	}
	// The prefix itself is the filer's to decide.
	if code := wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: in(dir)}, "new", &fuse.EntryOut{}); code != fuse.OK || !slices.Equal(fake.created, []string{"/a/new"}) {
		t.Errorf("mkdir of a granted prefix = %v, created %v", code, fake.created)
	}
}

// A made-up parent is shown whether the filer has it or not. Without it, what is
// stored at the granted prefix would be in no listing above, so it is refused.
func TestGrantedPrefixNeedsItsParentOnTheFiler(t *testing.T) {
	for _, tt := range []struct {
		name string
		dirs []string
		made bool
	}{
		{"the filer has the parent", []string{"/a"}, true},
		{"the filer lacks the parent", nil, false},
	} {
		for kind, create := range map[string]func(wfs *WFS, dir uint64) fuse.Status{
			"mkdir": func(wfs *WFS, dir uint64) fuse.Status {
				return wfs.Mkdir(nil, &fuse.MkdirIn{InHeader: fuse.InHeader{NodeId: dir}}, "new", &fuse.EntryOut{})
			},
			"mknod": func(wfs *WFS, dir uint64) fuse.Status {
				return wfs.Mknod(nil, &fuse.MknodIn{InHeader: fuse.InHeader{NodeId: dir}, Mode: syscall.S_IFREG | 0o644}, "new", &fuse.EntryOut{})
			},
			"symlink": func(wfs *WFS, dir uint64) fuse.Status {
				return wfs.Symlink(nil, &fuse.InHeader{NodeId: dir}, "target", "new", &fuse.EntryOut{})
			},
		} {
			t.Run(tt.name+"/"+kind, func(t *testing.T) {
				wfs, fake, _ := newScopedMount(t, scopedToken(randomFilerKey(t), "t", "/a/new"), tt.dirs...)
				dir := wfs.inodeToPath.Lookup("/a", 12, true, false, 0, true)
				code := create(wfs, dir)
				if stored := slices.Contains(fake.created, "/a/new"); (code == fuse.OK) != tt.made || stored != tt.made {
					t.Errorf("%s = %v, stored %v, want it made: %v", kind, code, stored, tt.made)
				}
			})
		}
	}
}

// The made-up parents follow the token: a folder appears once the token grants
// it and disappears once it no longer does. The subscription follows the granted
// prefixes, and both the mount's listings and the kernel's are read again.
func TestMadeUpParentsFollowTheToken(t *testing.T) {
	oldInterval := filerTokenPollInterval
	filerTokenPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { filerTokenPollInterval = oldInterval })

	key := randomFilerKey(t)
	wfs, fake, tokenFile := newScopedMount(t, scopedToken(key, "1", "/a/u1"), "/a/u1", "/a/u10", "/p/w")
	notifies := recordKernelNotifies(t)
	wfs.fuseServer = &fuse.Server{}
	dir := wfs.inodeToPath.Lookup("/a", 12, true, false, 0, true)
	wfs.inodeToPath.Lookup("/p", 12, true, false, 0, true)
	wfs.followMetadataUpdates(time.Unix(0, 1), &meta_cache.MetadataFollower{
		PathPrefixToWatch: "/etc/seaweedfs/filer.conf",
		ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
	})
	t.Cleanup(wfs.stopMetadataFollow)

	for i, step := range []struct {
		name      string
		grant     []string
		root, a   []string
		wantDrops bool
	}{
		{name: "first token", grant: []string{"/a/u1"}, root: []string{"a"}, a: []string{"u1"}},
		{name: "a prefix more", grant: []string{"/a/u1", "/a/u10"}, root: []string{"a"}, a: []string{"u1", "u10"}, wantDrops: true},
		{name: "the same renewed", grant: []string{"/a/u10", "/a/u1"}, root: []string{"a"}, a: []string{"u1", "u10"}},
		{name: "a prefix less, and one under another parent", grant: []string{"/a/u10", "/p/w"}, root: []string{"a", "p"}, a: []string{"u10"}, wantDrops: true},
		{name: "a parent less", grant: []string{"/a/u10"}, root: []string{"a"}, a: []string{"u10"}, wantDrops: true},
	} {
		mark := notifies.count()
		if i > 0 {
			writeMountTokenFile(t, tokenFile, string(scopedToken(key, step.name, step.grant...)))
		}
		var in *filer_pb.SubscribeMetadataRequest
		select {
		case in = <-fake.subscribed:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: no subscription arrived, refused %v", step.name, fake.refusals())
		}
		want := append(slices.Sorted(slices.Values(step.grant)), "/etc/seaweedfs/filer.conf")
		if got := append([]string{in.PathPrefix}, in.PathPrefixes...); !slices.Equal(got, want) {
			t.Errorf("%s: subscribed to %v, want %v", step.name, got, want)
		}
		if dropped := slices.Contains(notifies.since(mark), dir); dropped != step.wantDrops {
			t.Errorf("%s: kernel listing of a parent dropped = %v, want %v", step.name, dropped, step.wantDrops)
		}
		if got := listNames(t, wfs, "/"); !slices.Equal(got, step.root) {
			t.Errorf("%s: names in the root = %v, want %v", step.name, got, step.root)
		}
		if got := listNames(t, wfs, "/a"); !slices.Equal(got, step.a) {
			t.Errorf("%s: names in a parent = %v, want %v", step.name, got, step.a)
		}
	}
	if refused := fake.refusals(); len(refused) != 0 {
		t.Errorf("the filer was asked for %v", refused)
	}
}
