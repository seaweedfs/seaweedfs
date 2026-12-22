package shell

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type bucketAdoptTestFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer

	collection string
	filerGroup string

	mu       sync.Mutex
	entries  map[util.FullPath]*filer_pb.Entry
	ops      []string
	renames  []*filer_pb.AtomicRenameEntryRequest
	onRename func() error
	saves    int
	failSave int
}

func newBucketAdoptTestFilerServer(t *testing.T, rules ...*filer_pb.FilerConf_PathConf) *bucketAdoptTestFilerServer {
	s := &bucketAdoptTestFilerServer{entries: map[util.FullPath]*filer_pb.Entry{}}
	s.put("/", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 7}})
	s.put("/", &filer_pb.Entry{Name: "afile"})
	s.put("/buckets", &filer_pb.Entry{Name: "taken", IsDirectory: true})
	if len(rules) > 0 {
		var buf bytes.Buffer
		require.NoError(t, filer.ProtoToText(&buf, &filer_pb.FilerConf{Version: filer.FilerConfVersion, Locations: rules}))
		s.put(filer.DirectoryEtcSeaweedFS, &filer_pb.Entry{Name: filer.FilerConfName, Content: buf.Bytes()})
	}
	return s
}

func (s *bucketAdoptTestFilerServer) put(dir string, entry *filer_pb.Entry) {
	s.entries[util.NewFullPath(dir, entry.Name)] = entry
}

func (s *bucketAdoptTestFilerServer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets", Collection: s.collection, FilerGroup: s.filerGroup}, nil
}

func (s *bucketAdoptTestFilerServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.entries[util.NewFullPath(req.Directory, req.Name)]}, nil
}

func (s *bucketAdoptTestFilerServer) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.put(req.Directory, req.Entry)
	s.ops = append(s.ops, "save "+s.ruleText())
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *bucketAdoptTestFilerServer) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saves++; s.saves == s.failSave {
		return nil, status.Error(codes.Unavailable, "save refused")
	}
	s.put(req.Directory, req.Entry)
	s.ops = append(s.ops, "save "+s.ruleText())
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (s *bucketAdoptTestFilerServer) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renames = append(s.renames, req)
	s.ops = append(s.ops, "rename")
	if s.onRename != nil {
		if err := s.onRename(); err != nil {
			return nil, err
		}
	}
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (s *bucketAdoptTestFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	s.mu.Lock()
	var children []*filer_pb.Entry
	for p, entry := range s.entries {
		if dir, _ := p.DirAndName(); dir == req.Directory && entry.Name > req.StartFromFileName {
			children = append(children, entry)
		}
	}
	s.mu.Unlock()
	sort.Slice(children, func(i, j int) bool { return children[i].Name < children[j].Name })
	for _, entry := range children {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

// ruleText lists the saved rule prefixes, in trie order.
func (s *bucketAdoptTestFilerServer) ruleText() string {
	var prefixes []string
	for _, rule := range s.savedConf().ToProto().Locations {
		prefixes = append(prefixes, rule.LocationPrefix)
	}
	return strings.Join(prefixes, " ")
}

func (s *bucketAdoptTestFilerServer) savedConf() *filer.FilerConf {
	fc := filer.NewFilerConf()
	if entry := s.entries[util.NewFullPath(filer.DirectoryEtcSeaweedFS, filer.FilerConfName)]; entry != nil {
		_ = fc.LoadFromBytes(entry.Content)
	}
	return fc
}

func runBucketAdopt(t *testing.T, s *bucketAdoptTestFilerServer, args ...string) (string, error) {
	t.Helper()
	commandEnv, cleanup := newFsTestCommandEnv(t, s)
	defer cleanup()
	var output bytes.Buffer
	err := (&commandS3BucketAdopt{}).Do(args, commandEnv, &output)
	return output.String(), err
}

func TestS3BucketAdoptMovesDirectoryAndPathRules(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/", Replication: "001"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol", Worm: proto.Bool(true)},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/other/", Collection: "othercol"},
	)

	out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-name", "mybucket", "-apply")
	require.NoError(t, err)
	assert.Contains(t, out, "move /mydata => /buckets/mybucket")
	assert.Contains(t, out, "new writes go to collection mycol")

	require.Len(t, s.renames, 1)
	assert.Equal(t, "/", s.renames[0].OldDirectory)
	assert.Equal(t, "mydata", s.renames[0].OldName)
	assert.Equal(t, "/buckets", s.renames[0].NewDirectory)
	assert.Equal(t, "mybucket", s.renames[0].NewName)
	assert.True(t, s.renames[0].FailIfTargetExists)

	// The bucket's rules are in place before the move, and the old ones only go after it.
	assert.Equal(t, []string{
		"save / /buckets/mybucket/ /buckets/mybucket/logs/ /mydata/ /mydata/logs/ /other/",
		"rename",
		"save / /buckets/mybucket/ /buckets/mybucket/logs/ /other/",
	}, s.ops)

	fc := s.savedConf()
	bucketRule, found := fc.GetLocationConf("/buckets/mybucket/")
	require.True(t, found)
	assert.Equal(t, "mycol", bucketRule.Collection)
	assert.Equal(t, "001", bucketRule.Replication, "inherited settings stay with the directory")
	assert.True(t, bucketRule.GetWorm())
	logsRule, found := fc.GetLocationConf("/buckets/mybucket/logs/")
	require.True(t, found)
	assert.Equal(t, "7d", logsRule.Ttl)
	otherRule, found := fc.GetLocationConf("/other/")
	require.True(t, found)
	assert.Equal(t, "othercol", otherRule.Collection)
}

func TestS3BucketAdoptCollection(t *testing.T) {
	t.Run("defaults to the filer collection", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t)
		s.collection = "shared"
		out, err := runBucketAdopt(t, s, "-dir", "/mydata")
		require.NoError(t, err)
		assert.Contains(t, out, "new writes go to collection shared")
		assert.NotContains(t, out, "will delete collection")
		assert.Contains(t, out, "simulation mode")
		assert.Empty(t, s.ops, "nothing changes without -apply")
	})

	t.Run("warns when only the bucket writes to it", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t)
		out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-collection", "mycol", "-apply")
		require.NoError(t, err)
		assert.Contains(t, out, "deleting bucket mydata will delete collection mycol")
		bucketRule, found := s.savedConf().GetLocationConf("/buckets/mydata/")
		require.True(t, found)
		assert.Equal(t, "mycol", bucketRule.Collection)
	})

	t.Run("another bucket writing to it keeps it", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t)
		out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-collection", "taken")
		require.NoError(t, err)
		assert.NotContains(t, out, "will delete collection")

		s = newBucketAdoptTestFilerServer(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/taken/", Collection: "mycol"})
		out, err = runBucketAdopt(t, s, "-dir", "/mydata", "-collection", "mycol")
		require.NoError(t, err)
		assert.NotContains(t, out, "will delete collection")
	})

	t.Run("a rule outside the bucket keeps it", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/other/", Collection: "mycol"})
		out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-collection", "mycol")
		require.NoError(t, err)
		assert.NotContains(t, out, "will delete collection")
	})

	t.Run("no collection writes no rule", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t)
		out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.NoError(t, err)
		assert.Contains(t, out, "new S3 writes go to collection mydata")
		assert.Equal(t, []string{"rename"}, s.ops, "filer.conf is left alone")
	})
}

func TestS3BucketAdoptRefuses(t *testing.T) {
	for _, tc := range []struct {
		args []string
		err  string
	}{
		{[]string{"-dir", "/buckets/taken"}, "/buckets/taken overlaps the buckets folder /buckets"},
		{[]string{"-dir", "/", "-name", "root"}, "/ overlaps the buckets folder /buckets"},
		{[]string{"-dir", "/etc/seaweedfs"}, "/etc/seaweedfs holds filer configuration"},
		{[]string{"-dir", "/afile"}, "/afile is not a directory"},
		{[]string{"-dir", "/missing"}, "lookup /missing: filer: no entry is found in filer store"},
		{[]string{"-dir", "/mydata", "-name", "taken"}, "bucket taken already exists"},
		{[]string{"-dir", "/mydata", "-name", "My_Bucket"}, ""},
		{[]string{"-dir", "/mydata", "-collection", CollectionDefault}, "a bucket cannot write to the collection with no name"},
	} {
		s := newBucketAdoptTestFilerServer(t)
		_, err := runBucketAdopt(t, s, append(tc.args, "-apply")...)
		require.Error(t, err, tc.args)
		if tc.err != "" {
			assert.EqualError(t, err, tc.err, tc.args)
		}
		assert.Empty(t, s.ops, tc.args)
	}
}

func TestS3BucketAdoptFailedMove(t *testing.T) {
	rules := func() []*filer_pb.FilerConf_PathConf {
		return []*filer_pb.FilerConf_PathConf{
			{LocationPrefix: "/mydata/", Collection: "mycol"},
			{LocationPrefix: "/buckets/mydata/", Replication: "010"},
		}
	}
	checkUndone := func(t *testing.T, s *bucketAdoptTestFilerServer) {
		t.Helper()
		assert.Equal(t, []string{"save /buckets/mydata/ /mydata/", "rename", "save /buckets/mydata/ /mydata/"}, s.ops)
		bucketRule, found := s.savedConf().GetLocationConf("/buckets/mydata/")
		require.True(t, found)
		assert.True(t, proto.Equal(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Replication: "010"}, bucketRule), "%v", bucketRule)
	}

	t.Run("a bucket created meanwhile gets its rules back", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		s.onRename = func() error {
			s.put("/buckets", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 99}})
			return status.Error(codes.Unknown, "/buckets/mydata: entry already exists")
		}
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "move /mydata => /buckets/mydata")
		checkUndone(t, s)
	})

	t.Run("nothing moved", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		s.onRename = func() error { return status.Error(codes.Unavailable, "store down") }
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "store down")
		checkUndone(t, s)
	})

	t.Run("part of the directory moved", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		s.onRename = func() error {
			s.put("/buckets", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 7}})
			return status.Error(codes.Unavailable, "store down")
		}
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "only part of /mydata moved, move the rest into /buckets/mydata with fs.mv")
		assert.Equal(t, []string{"save /buckets/mydata/ /mydata/", "rename"}, s.ops)
		bucketRule, found := s.savedConf().GetLocationConf("/buckets/mydata/")
		require.True(t, found)
		assert.Equal(t, "mycol", bucketRule.Collection, "the moved part keeps its collection")
	})
}

func TestS3BucketAdoptRemovesOldRulesFromCurrentConf(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
	)
	s.onRename = func() error {
		fc := s.savedConf()
		fc.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/meanwhile/", ReadOnly: true})
		var buf bytes.Buffer
		require.NoError(t, fc.ToText(&buf))
		s.put(filer.DirectoryEtcSeaweedFS, &filer_pb.Entry{Name: filer.FilerConfName, Content: buf.Bytes()})
		return nil
	}
	_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.NoError(t, err)
	assert.Equal(t, "/buckets/mydata/ /buckets/mydata/logs/ /meanwhile/", s.ruleText(), "a rule saved during the move stays")

	s = newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
	)
	s.failSave = 2
	_, err = runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.ErrorContains(t, err, "moved /mydata => /buckets/mydata, but remove its old path rules /mydata/ /mydata/logs/ with fs.configure -delete: ")
}

func TestS3BucketAdoptReportsSettingsFromRulesAbove(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/", Ttl: "7d", VolumeGrowthCount: 2},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol", VolumeGrowthCount: 3},
	)
	out, err := runBucketAdopt(t, s, "-dir", "/mydata")
	require.NoError(t, err)
	assert.Contains(t, out, `other path rules change new writes to the bucket: ttl "" => "7d"`+"\n")

	s = newBucketAdoptTestFilerServer(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Ttl: "7d"})
	out, err = runBucketAdopt(t, s, "-dir", "/mydata", "-collection", "mycol")
	require.NoError(t, err)
	assert.NotContains(t, out, "other path rules change")
}

func TestS3BucketAdoptKeepsRuleWithoutTrailingSlash(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata", Collection: "mycol"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs", Ttl: "7d"},
	)
	out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.NoError(t, err)
	assert.Contains(t, out, "path rule /mydata stays: without a trailing slash it also matches other paths starting with /mydata\n")
	assert.Contains(t, out, "move path rule /mydata/logs => /buckets/mydata/logs\n")
	assert.NotContains(t, out, "will delete collection", "the rule that stays still writes to mycol")
	assert.Equal(t, "/buckets/mydata/ /buckets/mydata/logs /mydata", s.ruleText())
	bucketRule, found := s.savedConf().GetLocationConf("/buckets/mydata/")
	require.True(t, found)
	assert.Equal(t, "mycol", bucketRule.Collection)
}
