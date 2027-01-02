package mount

import (
	"context"
	"io"
	"os"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// grantedParents is what a mount shows above the prefixes its filer token
// grants, when its root is a parent of some of them. The filer refuses a scoped
// token everything outside its prefixes, their parents included, so the mount
// makes the parents up, from its root down, as it does the attributes of the
// root: each shows only the names that lead to a granted prefix. They come from
// the token's unverified claims and decide only what is shown. Access stays
// with the filer.
//
// A nil *grantedParents is a mount without made-up parents. It never changes
// once made: a token with other prefixes gives the mount a new one.
type grantedParents struct {
	prefixes []string            // granted below the root, sorted, none below another
	names    map[string][]string // made-up directory => its names, sorted
}

// newGrantedParents returns nil unless root is a parent of a prefix the token
// grants and not itself inside one. An empty -filer.path is no parent: walking
// up from a prefix never reaches it.
func newGrantedParents(root string, token security.EncodedJwt) *grantedParents {
	granted, ok := security.FilerTokenPrefixes(token)
	if !ok || len(granted) == 0 || root == "" || security.MetadataPathInScope(root, granted) {
		return nil
	}
	slices.Sort(granted)
	p := &grantedParents{names: make(map[string][]string)}
	for _, prefix := range granted {
		// A prefix sorts before those below it.
		if !security.MetadataPathInScope(prefix, []string{root}) || security.MetadataPathInScope(prefix, p.prefixes) {
			continue
		}
		p.prefixes = append(p.prefixes, prefix)
		for child := util.FullPath(prefix); string(child) != root; {
			dir, name := child.DirAndName()
			if !slices.Contains(p.names[dir], name) {
				p.names[dir] = append(p.names[dir], name)
			}
			child = util.FullPath(dir)
		}
	}
	if len(p.prefixes) == 0 {
		return nil
	}
	for _, names := range p.names {
		slices.Sort(names)
	}
	return p
}

// has reports whether dir is a made-up directory.
func (p *grantedParents) has(dir util.FullPath) bool {
	return p != nil && p.names[string(dir)] != nil
}

// hides reports whether path is a name in a made-up directory that leads to no
// granted prefix.
func (p *grantedParents) hides(path util.FullPath) bool {
	dir, name := path.DirAndName()
	return p.has(util.FullPath(dir)) && !slices.Contains(p.names[dir], name)
}

// refusesChange reports whether path cannot be created, renamed or deleted
// because it is a name in a made-up directory. A granted prefix is left to the
// filer, which lets a token that may write it do all three.
func (p *grantedParents) refusesChange(path util.FullPath) bool {
	return p.has(path) || p.hides(path)
}

func (p *grantedParents) equal(other *grantedParents) bool {
	if p == nil || other == nil {
		return p == other
	}
	return slices.Equal(p.prefixes, other.prefixes)
}

// RootIsMadeUp reports whether the mount's root is only a parent of what its
// filer token grants, so that the filer refuses calls that name it.
func (wfs *WFS) RootIsMadeUp() bool {
	return wfs.parents.Load().has(wfs.MountRoot())
}

// madeUpNode reports whether inode is a made-up directory.
func (wfs *WFS) madeUpNode(inode uint64) bool {
	p := wfs.parents.Load()
	if p == nil {
		return false
	}
	path, _ := wfs.inodeToPath.GetPath(inode)
	return p.has(path)
}

// madeUpEntry is the entry of a made-up directory, with the attributes of the
// mount's root and the ids as the filer would send them.
func (wfs *WFS) madeUpEntry(name string) *filer_pb.Entry {
	entry := &filer_pb.Entry{
		Name:        name,
		IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    wfs.option.MountMtime.Unix(),
			FileMode: uint32(os.ModeDir | wfs.option.MountMode),
			Uid:      wfs.option.MountUid,
			Gid:      wfs.option.MountGid,
			Crtime:   wfs.option.MountCtime.Unix(),
		},
	}
	if wfs.option.UidGidMapper != nil {
		wfs.mapPbIdFromLocalToFiler(entry)
	}
	return entry
}

// grantedParentsClient answers the lookups and listings of made-up directories
// in place of the filer. Everything else goes to the filer.
type grantedParentsClient struct {
	filer_pb.SeaweedFilerClient
	wfs *WFS
}

func (c *grantedParentsClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	parents := c.wfs.parents.Load()
	path := util.NewFullPath(in.Directory, in.Name)
	if parents.has(path) {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: c.wfs.madeUpEntry(path.Name())}, nil
	}
	if parents.hides(path) {
		return nil, filer_pb.ErrNotFound
	}
	return c.SeaweedFilerClient.LookupDirectoryEntry(ctx, in, opts...)
}

func (c *grantedParentsClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	parents, dir := c.wfs.parents.Load(), util.FullPath(in.Directory)
	if !parents.has(dir) {
		return c.SeaweedFilerClient.ListEntries(ctx, in, opts...)
	}
	listing := &madeUpListing{ctx: ctx}
	for _, name := range parents.names[string(dir)] {
		if !strings.HasPrefix(name, in.Prefix) || name < in.StartFromFileName || name == in.StartFromFileName && !in.InclusiveStartFrom {
			continue
		}
		if in.Limit > 0 && len(listing.entries) >= int(in.Limit) {
			break
		}
		entry := c.wfs.madeUpEntry(name)
		if !parents.has(dir.Child(name)) {
			// A granted prefix: the filer has it or not.
			resp, err := filer_pb.LookupEntry(ctx, c.SeaweedFilerClient, &filer_pb.LookupDirectoryEntryRequest{Directory: in.Directory, Name: name})
			if err == filer_pb.ErrNotFound || status.Code(err) == codes.PermissionDenied {
				// Refused: a newer token no longer grants it, and the mount is
				// about to follow.
				continue
			}
			if err != nil {
				return nil, err
			}
			entry = resp.Entry
		}
		listing.entries = append(listing.entries, entry)
	}
	return listing, nil
}

// madeUpListing streams the entries of a made-up directory. It tells no
// snapshot position, as the names come from the token and each granted prefix
// from a lookup of its own.
type madeUpListing struct {
	ctx     context.Context
	entries []*filer_pb.Entry
}

func (l *madeUpListing) Recv() (*filer_pb.ListEntriesResponse, error) {
	if len(l.entries) == 0 {
		return nil, io.EOF
	}
	entry := l.entries[0]
	l.entries = l.entries[1:]
	return &filer_pb.ListEntriesResponse{Entry: entry}, nil
}

func (l *madeUpListing) Header() (metadata.MD, error) { return nil, nil }
func (l *madeUpListing) Trailer() metadata.MD         { return nil }
func (l *madeUpListing) CloseSend() error             { return nil }
func (l *madeUpListing) Context() context.Context     { return l.ctx }
func (l *madeUpListing) SendMsg(any) error            { return io.EOF }
func (l *madeUpListing) RecvMsg(any) error            { return io.EOF }
