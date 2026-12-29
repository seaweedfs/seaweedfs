package mount

import (
	"context"
	"maps"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// directoryCheckFiler notes for every create whether the filer may skip the
// check of its parents.
type directoryCheckFiler struct {
	*exclusiveCreateFiler
	capabilities    []string
	capabilitiesErr error
	silent          bool            // no answer to GetFilerConfiguration
	asked           int             // calls of GetFilerConfiguration, under mu
	skips           map[string]bool // by the entry's name, under mu
}

func (s *directoryCheckFiler) GetFilerConfiguration(ctx context.Context, _ *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	s.mu.Lock()
	s.asked++
	s.mu.Unlock()
	if s.silent {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if s.capabilitiesErr != nil {
		return nil, s.capabilitiesErr
	}
	return &filer_pb.GetFilerConfigurationResponse{Capabilities: s.capabilities}, nil
}

func (s *directoryCheckFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	s.skips[r.Entry.Name] = r.SkipCheckParentDirectory
	s.mu.Unlock()
	return s.exclusiveCreateFiler.CreateEntry(ctx, r)
}

// Another mount may have deleted the directory a moment ago. A filer that does
// not look for it by itself is asked to check it, whatever is created there.
func TestCreatesHaveAnOlderFilerCheckTheirDirectory(t *testing.T) {
	defer func(wait time.Duration) { filerCapsWait = wait }(filerCapsWait)
	for _, tc := range []struct {
		name         string
		capabilities []string
		err          error
		silent       bool
		skip         bool
	}{
		{name: "filers that look for it", capabilities: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityCreateChecksDirectory)}, skip: true},
		{name: "a filer that looks for it beside an older one", capabilities: []string{filer_pb.CapabilityCreateChecksDirectory}},
		{name: "an older filer", capabilities: []string{filer_pb.CapabilityRenameNoReplace}},
		{name: "a filer that cannot tell", err: status.Error(codes.Unimplemented, "GetFilerConfiguration")},
		{name: "a filer that does not answer", silent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Even the filer that does not answer has to get the question in
			// this time, on a busy machine too.
			filerCapsWait = 10 * time.Second
			if tc.silent {
				filerCapsWait = time.Second
			}
			fake := &directoryCheckFiler{exclusiveCreateFiler: newExclusiveCreateFiler(), capabilities: tc.capabilities, capabilitiesErr: tc.err, silent: tc.silent, skips: map[string]bool{}}
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, fake)
			header := createIn(0).InHeader
			cancel := make(chan struct{})

			if st := wfs.Mkdir(cancel, &fuse.MkdirIn{InHeader: header, Mode: 0o755}, "directory", &fuse.EntryOut{}); st != fuse.OK {
				t.Fatalf("Mkdir = %v", st)
			}
			if st := wfs.Symlink(cancel, &header, "target", "symlink", &fuse.EntryOut{}); st != fuse.OK {
				t.Fatalf("Symlink = %v", st)
			}
			node := &fuse.EntryOut{}
			if st := wfs.Mknod(cancel, &fuse.MknodIn{InHeader: header, Mode: syscall.S_IFREG | 0o644}, "node", node); st != fuse.OK {
				t.Fatalf("Mknod = %v", st)
			}
			if st := wfs.Link(cancel, &fuse.LinkIn{InHeader: header, Oldnodeid: node.NodeId}, "link", &fuse.EntryOut{}); st != fuse.OK {
				t.Fatalf("Link = %v", st)
			}
			file := &fuse.CreateOut{}
			if st := wfs.Create(cancel, createIn(syscall.O_WRONLY|syscall.O_CREAT), "file", file); st != fuse.OK {
				t.Fatalf("Create = %v", st)
			}
			if fake.stored("/file") != nil {
				t.Fatal("the file is to be stored by its flush")
			}
			if st := wfs.Flush(cancel, &fuse.FlushIn{InHeader: fuse.InHeader{NodeId: file.NodeId, Caller: header.Caller}, Fh: file.Fh}); st != fuse.OK {
				t.Fatalf("Flush = %v", st)
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()
			want := map[string]bool{"directory": tc.skip, "symlink": tc.skip, "node": tc.skip, "link": tc.skip, "file": tc.skip}
			if !maps.Equal(fake.skips, want) {
				t.Fatalf("creates that skip the parents: %v, want %v", fake.skips, want)
			}
			if fake.asked != 1 {
				t.Fatalf("the filer was asked %d times what it can do, want once for all the creates", fake.asked)
			}
		})
	}
}

// No reply says that the filer looked for the directory. A filer downgraded
// since, or an older one after a failover, is noticed all the same.
func TestCreateNoticesAnOlderFilerAfterANewerOne(t *testing.T) {
	for _, tc := range []struct {
		name  string
		age   time.Duration
		filer int32
		skip  bool
	}{
		{"just read", 0, 0, true},
		{"read a while ago", filerCapsRecheck, 0, false},
		{"read from another filer", 0, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &directoryCheckFiler{exclusiveCreateFiler: newExclusiveCreateFiler(), skips: map[string]bool{}}
			wfs, _ := newCreateTestWFS(t)
			startFakeFiler(t, wfs, fake)
			wfs.filerCapsNow.Store(&filerCapabilities{names: []string{filer_pb.OfEveryFiler(filer_pb.CapabilityCreateChecksDirectory)}, readAt: time.Now().Add(-tc.age), filer: tc.filer})

			if st := wfs.Mkdir(make(chan struct{}), &fuse.MkdirIn{InHeader: createIn(0).InHeader, Mode: 0o755}, "directory", &fuse.EntryOut{}); st != fuse.OK {
				t.Fatalf("Mkdir = %v", st)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if want := map[string]bool{"directory": tc.skip}; !maps.Equal(fake.skips, want) {
				t.Fatalf("creates that skip the parents: %v, want %v", fake.skips, want)
			}
		})
	}
}
