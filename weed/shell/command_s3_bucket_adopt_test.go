package shell

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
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

	mu         sync.Mutex
	entries    map[util.FullPath]*filer_pb.Entry
	ops        []string
	renames    []*filer_pb.AtomicRenameEntryRequest
	onRename   func() error
	beforeSave func() // runs once, as the next save of filer.conf arrives
	saves      int
	failSave   int
}

func newBucketAdoptTestFilerServer(t *testing.T, rules ...*filer_pb.FilerConf_PathConf) *bucketAdoptTestFilerServer {
	s := &bucketAdoptTestFilerServer{entries: map[util.FullPath]*filer_pb.Entry{}}
	s.put("/", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 7}})
	s.put("/", &filer_pb.Entry{Name: "plainfile"})
	s.put("/buckets", &filer_pb.Entry{Name: "taken", IsDirectory: true})
	if len(rules) > 0 {
		var buf bytes.Buffer
		require.NoError(t, filer.ProtoToText(&buf, &filer_pb.FilerConf{Version: filer.FilerConfVersion, Locations: rules}))
		s.put(filer.DirectoryEtcSeaweedFS, &filer_pb.Entry{
			Name: filer.FilerConfName, Content: buf.Bytes(),
			Attributes: &filer_pb.FuseAttributes{Md5: util.Md5(buf.Bytes())},
		})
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
	if req.OExcl && s.entries[util.NewFullPath(req.Directory, req.Entry.Name)] != nil {
		return &filer_pb.CreateEntryResponse{Error: "EEXIST", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	if ttl, _ := needle.ReadTTL(s.savedConf().MatchStorageRule(string(util.NewFullPath(req.Directory, req.Entry.Name))).GetTtl()); req.RequireNoTtl && ttl.Minutes() != 0 {
		return &filer_pb.CreateEntryResponse{Error: "ttl not allowed", ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED}, nil
	}
	s.put(req.Directory, req.Entry)
	if req.Directory == filer.DirectoryEtcSeaweedFS {
		s.ops = append(s.ops, "save "+s.ruleText())
	} else {
		s.ops = append(s.ops, "create "+string(util.NewFullPath(req.Directory, req.Entry.Name)))
	}
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *bucketAdoptTestFilerServer) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saves++; s.saves == s.failSave {
		return nil, status.Error(codes.Unavailable, "save refused")
	}
	if run := s.beforeSave; run != nil {
		s.beforeSave = nil
		run()
	}
	for _, clause := range req.GetCondition().GetClauses() {
		current := s.entries[util.NewFullPath(req.Directory, req.Entry.Name)]
		if clause.Kind == filer_pb.WriteCondition_IF_ETAG_MATCH && (current == nil || clause.Etags[0] != filer.ETag(current)) {
			return nil, status.Error(codes.FailedPrecondition, "precondition failed")
		}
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

func (s *bucketAdoptTestFilerServer) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := util.NewFullPath(req.Directory, req.Name)
	for child := range s.entries {
		if dir, _ := child.DirAndName(); dir == string(p) && !req.IsRecursive {
			return &filer_pb.DeleteEntryResponse{Error: "fail to delete non-empty folder: " + string(p)}, nil
		}
	}
	delete(s.entries, p)
	s.ops = append(s.ops, fmt.Sprintf("delete %s data=%v", p, req.IsDeleteData))
	return &filer_pb.DeleteEntryResponse{}, nil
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

// saveAnotherRule adds the rule /meanwhile/ to filer.conf, as another writer.
func (s *bucketAdoptTestFilerServer) saveAnotherRule(t *testing.T) {
	s.saveRule(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/meanwhile/", ReadOnly: true})
}

// saveRule sets rule in filer.conf, as another writer.
func (s *bucketAdoptTestFilerServer) saveRule(t *testing.T, rule *filer_pb.FilerConf_PathConf) {
	fc := s.savedConf()
	require.NoError(t, fc.SetLocationConf(rule))
	var buf bytes.Buffer
	require.NoError(t, fc.ToText(&buf))
	s.put(filer.DirectoryEtcSeaweedFS, &filer_pb.Entry{
		Name: filer.FilerConfName, Content: buf.Bytes(),
		Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), Md5: util.Md5(buf.Bytes())},
	})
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
	assert.Contains(t, out, "S3 requests do not enforce the WORM path rules of the files moved to /buckets/mybucket/ /buckets/mybucket/logs/")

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
		assert.NotContains(t, out, "WORM")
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
		{[]string{"-dir", "/plainfile"}, "/plainfile is not a directory"},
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

	t.Run("a rule changed meanwhile stays", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		changed := &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Collection: "mycol", Replication: "010", Ttl: "1d"}
		s.onRename = func() error {
			s.saveRule(t, changed)
			return status.Error(codes.Unavailable, "store down")
		}
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "store down; path rules /buckets/mydata/ changed since they were saved and are left")
		bucketRule, found := s.savedConf().GetLocationConf("/buckets/mydata/")
		require.True(t, found)
		assert.True(t, proto.Equal(changed, bucketRule), "%v", bucketRule)
	})

	t.Run("the undo restores a rule saved just before the command's save", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		s.beforeSave = func() {
			s.saveRule(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Replication: "001"})
		}
		s.onRename = func() error { return status.Error(codes.Unavailable, "store down") }
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.EqualError(t, err, "move /mydata => /buckets/mydata: rpc error: code = Unavailable desc = store down")
		bucketRule, found := s.savedConf().GetLocationConf("/buckets/mydata/")
		require.True(t, found)
		assert.True(t, proto.Equal(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Replication: "001"}, bucketRule), "%v", bucketRule)
	})

	t.Run("an undo that cannot save names what to put back", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		s.onRename = func() error { return status.Error(codes.Unavailable, "store down") }
		s.failSave = 2
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "undo the path rules still as saved under /buckets/mydata/ by hand: remove /buckets/mydata/ with fs.configure -delete and add back {")
		require.Regexp(t, `"replication":\s*"010"`, err.Error())
	})

	t.Run("an undo that cannot save leaves a rule changed meanwhile", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t,
			&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol"},
			&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
		)
		s.onRename = func() error {
			s.saveRule(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/logs/", Ttl: "1d"})
			return status.Error(codes.Unavailable, "store down")
		}
		s.failSave = 2
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "remove /buckets/mydata/ with fs.configure -delete")
		require.ErrorContains(t, err, "leave /buckets/mydata/logs/, changed since")
		assert.NotContains(t, err.Error(), "remove /buckets/mydata/logs/")
	})

	t.Run("part of the directory moved", func(t *testing.T) {
		s := newBucketAdoptTestFilerServer(t, rules()...)
		s.onRename = func() error {
			s.put("/buckets", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 7}})
			return status.Error(codes.Unavailable, "store down")
		}
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "only part of /mydata moved, run the command again to move the rest")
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
		s.saveAnotherRule(t)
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
	require.ErrorContains(t, err, "moved /mydata => /buckets/mydata, but its old path rules /mydata/ /mydata/logs/ are left, run the command again to remove them: ")
}

func TestS3BucketAdoptKeepsOldRulesChangedAfterTheCopy(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
	)
	s.onRename = func() error {
		s.saveRule(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "30d"})
		return nil
	}
	_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.EqualError(t, err, "moved /mydata => /buckets/mydata, but its old path rules /mydata/logs/ changed since they were copied under /buckets/mydata/ and are left: compare them with fs.configure and remove them with -delete")
	assert.Equal(t, "/buckets/mydata/ /buckets/mydata/logs/ /mydata/logs/", s.ruleText())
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

func TestS3BucketAdoptResumesInterruptedMove(t *testing.T) {
	rules := []*filer_pb.FilerConf_PathConf{
		{LocationPrefix: "/mydata/", Collection: "mycol"},
		{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
		{LocationPrefix: "/buckets/mydata/", Collection: "mycol"},
		{LocationPrefix: "/buckets/mydata/logs/", Ttl: "7d"},
	}
	chunks := []*filer_pb.FileChunk{{FileId: "3,01637037d6"}}
	interrupted := func(t *testing.T) *bucketAdoptTestFilerServer {
		s := newBucketAdoptTestFilerServer(t, rules...)
		// the rename stopped after it stored /mydata/logs/b.log under its new name
		s.put("/buckets", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 7}})
		s.put("/buckets/mydata", &filer_pb.Entry{Name: "a.txt", Attributes: &filer_pb.FuseAttributes{Inode: 8}})
		s.put("/buckets/mydata", &filer_pb.Entry{Name: "logs", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Crtime: 1700000000}})
		s.put("/buckets/mydata/logs", &filer_pb.Entry{Name: "a.log", Attributes: &filer_pb.FuseAttributes{Inode: 10}})
		s.put("/buckets/mydata/logs", &filer_pb.Entry{Name: "b.log", Attributes: &filer_pb.FuseAttributes{Inode: 11}, Chunks: chunks})
		s.put("/mydata", &filer_pb.Entry{Name: "logs", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Crtime: 1700000000}})
		s.put("/mydata/logs", &filer_pb.Entry{Name: "b.log", Attributes: &filer_pb.FuseAttributes{Inode: 11}, Chunks: chunks})
		s.put("/mydata/logs", &filer_pb.Entry{Name: "c.log", Attributes: &filer_pb.FuseAttributes{Inode: 12, TtlSec: 604800}})
		s.put("/mydata", &filer_pb.Entry{Name: "z.txt", Attributes: &filer_pb.FuseAttributes{Inode: 13}})
		return s
	}

	t.Run("moves the rest", func(t *testing.T) {
		s := interrupted(t)
		out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.NoError(t, err)
		assert.Contains(t, out, "move the rest of /mydata => /buckets/mydata, an earlier run moved part of it")
		assert.Empty(t, s.renames, "the filer renames nothing from outside a bucket into one")
		assert.Equal(t, []string{
			"delete /mydata/logs/b.log data=false",
			"create /buckets/mydata/logs/c.log",
			"delete /mydata/logs/c.log data=false",
			"delete /mydata/logs data=false",
			"create /buckets/mydata/z.txt",
			"delete /mydata/z.txt data=false",
			"delete /mydata data=false",
			"save /buckets/mydata/ /buckets/mydata/logs/",
		}, s.ops, "the rules saved before the move are not saved again")
		assert.True(t, proto.Equal(&filer_pb.Entry{Name: "c.log", Attributes: &filer_pb.FuseAttributes{Inode: 12, TtlSec: 604800}}, s.entries["/buckets/mydata/logs/c.log"]))
	})

	t.Run("dry run", func(t *testing.T) {
		s := interrupted(t)
		out, err := runBucketAdopt(t, s, "-dir", "/mydata")
		require.NoError(t, err)
		assert.Contains(t, out, "move the rest of /mydata => /buckets/mydata")
		assert.Empty(t, s.ops)
	})

	t.Run("an entry in both places that differs stays", func(t *testing.T) {
		s := interrupted(t)
		s.put("/buckets/mydata/logs", &filer_pb.Entry{Name: "b.log", Attributes: &filer_pb.FuseAttributes{Inode: 11}, Chunks: []*filer_pb.FileChunk{{FileId: "4,02"}}})
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "left /mydata/logs/b.log: each is a remote entry, a hard link already under /buckets/mydata/logs, differs from the entry of its name there, or has no ttl where the path rules set one")
		require.ErrorContains(t, err, "only part of /mydata moved")
		assert.NotNil(t, s.entries["/mydata/logs/b.log"])
		assert.NotNil(t, s.entries["/buckets/mydata/logs/b.log"])
	})

	t.Run("a hard link in both places stays", func(t *testing.T) {
		s := interrupted(t)
		s.entries["/mydata/logs/b.log"].HardLinkId = []byte("link")
		s.entries["/buckets/mydata/logs/b.log"].HardLinkId = []byte("link")
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "left /mydata/logs/b.log: ")
		assert.NotContains(t, s.ops, "delete /mydata/logs/b.log data=false")
	})

	t.Run("a file without the ttl its new path gets stays", func(t *testing.T) {
		s := interrupted(t)
		s.entries["/mydata/logs/c.log"].Attributes.TtlSec = 0
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.ErrorContains(t, err, "left /mydata/logs/c.log: ")
		assert.NotContains(t, s.ops, "create /buckets/mydata/logs/c.log")
		assert.NotNil(t, s.entries["/mydata/logs/c.log"])
	})

	t.Run("a zero ttl rule moves a file without a ttl", func(t *testing.T) {
		s := interrupted(t)
		s.entries["/mydata/logs/c.log"].Attributes.TtlSec = 0
		conf := s.savedConf()
		conf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Ttl: "0m"})
		conf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/logs/", Ttl: "0m"})
		var buf bytes.Buffer
		require.NoError(t, conf.ToText(&buf))
		s.put(filer.DirectoryEtcSeaweedFS, &filer_pb.Entry{Name: filer.FilerConfName, Content: buf.Bytes()})
		_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
		require.NoError(t, err)
		assert.Contains(t, s.ops, "create /buckets/mydata/logs/c.log")
	})
}

func TestS3BucketAdoptFinishesMovedDirectory(t *testing.T) {
	rules := func(withBucket bool) []*filer_pb.FilerConf_PathConf {
		r := []*filer_pb.FilerConf_PathConf{
			{LocationPrefix: "/mydata/", Collection: "mycol"},
			{LocationPrefix: "/mydata/logs/", Ttl: "7d"},
		}
		if withBucket {
			r = append(r,
				&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Collection: "mycol"},
				&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/logs/", Ttl: "7d"})
		}
		return r
	}
	moved := func(s *bucketAdoptTestFilerServer) {
		delete(s.entries, "/mydata")
		s.put("/buckets", &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 7}})
	}

	s := newBucketAdoptTestFilerServer(t, rules(true)...)
	moved(s)
	out, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.NoError(t, err)
	assert.Contains(t, out, "/mydata already moved to /buckets/mydata, its old path rules are left")
	assert.Equal(t, []string{"save /buckets/mydata/ /buckets/mydata/logs/"}, s.ops)

	s = newBucketAdoptTestFilerServer(t, rules(false)...)
	moved(s)
	_, err = runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	assert.EqualError(t, err, "lookup /mydata: filer: no entry is found in filer store", "the bucket was not made from /mydata")
	assert.Empty(t, s.ops)

	s = newBucketAdoptTestFilerServer(t, append(rules(false),
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Collection: "mycol", Replication: "010"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/logs/", Ttl: "7d"})...)
	moved(s)
	out, err = runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.NoError(t, err, "the first run merged its bucket rule into the one there")
	assert.Contains(t, out, "/mydata already moved to /buckets/mydata, its old path rules are left")
	assert.Equal(t, []string{"save /buckets/mydata/ /buckets/mydata/logs/"}, s.ops)

	s = newBucketAdoptTestFilerServer(t, rules(true)...)
	delete(s.entries, "/mydata")
	s.put("/buckets", &filer_pb.Entry{Name: "mydata"})
	_, err = runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	assert.EqualError(t, err, "lookup /mydata: filer: no entry is found in filer store", "a file at the bucket path is not the moved directory")
	assert.Empty(t, s.ops)
}

func TestSameMovedEntry(t *testing.T) {
	const from, to = util.FullPath("/mydata"), util.FullPath("/buckets/mydata")
	dir := func(crtime int64, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "mydata", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Crtime: crtime, Inode: inode}}
	}
	same := func(source, moved *filer_pb.Entry) bool { return sameMovedEntry(source, moved, from, to) }
	source := dir(1700000000, 0)
	assert.True(t, same(source, dir(1700000000, 0)))
	assert.True(t, same(source, dir(1700000000, from.AsInode(1700000000))))
	assert.True(t, same(source, dir(1700000000, to.AsInode(1700000000))), "moved by an older filer")
	assert.False(t, same(source, dir(1700000000, 5)), "another directory made in the same second")
	assert.True(t, same(dir(1700000000, 4), dir(1700000000, 4)))
	assert.False(t, same(dir(1700000000, 4), dir(1700000000, 5)))
	assert.False(t, same(source, dir(1700000001, 0)))
	assert.False(t, same(source, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Crtime: 1700000000}}))
}

func TestS3BucketAdoptChecksWormRetentionOfRulesSavedMeanwhile(t *testing.T) {
	for _, tc := range []struct {
		name            string
		bucket, another *filer_pb.FilerConf_PathConf
		want            string
	}{
		{
			name:    "under the bucket",
			bucket:  &filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol", Worm: proto.Bool(true)},
			another: &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/logs/", Worm: proto.Bool(false)},
			want:    "/buckets/mydata/logs/ /mydata/",
		},
		{
			name:    "under the directory",
			bucket:  &filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Collection: "mycol"},
			another: &filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", Worm: proto.Bool(true)},
			want:    "/mydata/ /mydata/logs/",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newBucketAdoptTestFilerServer(t, tc.bucket)
			s.beforeSave = func() { s.saveRule(t, tc.another) }
			_, err := runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
			assert.EqualError(t, err, "save filer.conf: path rules would shorten the WORM retention of the files moved to /buckets/mydata/logs/")
			assert.Empty(t, s.renames)
			assert.Equal(t, tc.want, s.ruleText())
		})
	}
}

func TestS3BucketAdoptRefusesShorterWormRetention(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/", Worm: proto.Bool(true), WormRetentionTimeSeconds: 86400},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Worm: proto.Bool(true)},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/logs/", WormRetentionTimeSeconds: 3600},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/keep/", WormRetentionTimeSeconds: 172800},
	)
	_, err := runBucketAdopt(t, s, "-dir", "/mydata")
	assert.EqualError(t, err, "path rules would shorten the WORM retention of the files moved to /buckets/mydata/", "kept for good, then for a day")
	assert.Empty(t, s.ops)

	s = newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Worm: proto.Bool(true)},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/logs/", Worm: proto.Bool(false)},
	)
	_, err = runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	assert.EqualError(t, err, "path rules would shorten the WORM retention of the files moved to /buckets/mydata/logs/", "a rule already under the bucket path")
	assert.Empty(t, s.ops)

	s = newBucketAdoptTestFilerServer(t,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/", Worm: proto.Bool(true), WormRetentionTimeSeconds: 86400},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/mydata/", Worm: proto.Bool(true), WormRetentionTimeSeconds: 3600},
	)
	_, err = runBucketAdopt(t, s, "-dir", "/mydata", "-apply")
	require.NoError(t, err, "the bucket rule keeps the directory's own retention")

	assert.False(t, wormShortened(&filer_pb.FilerConf_PathConf{}, &filer_pb.FilerConf_PathConf{}))
	assert.True(t, wormShortened(&filer_pb.FilerConf_PathConf{Worm: proto.Bool(true)}, &filer_pb.FilerConf_PathConf{Worm: proto.Bool(false)}))
	assert.True(t, wormShortened(&filer_pb.FilerConf_PathConf{Worm: proto.Bool(true), WormRetentionTimeSeconds: 7200}, &filer_pb.FilerConf_PathConf{Worm: proto.Bool(true), WormRetentionTimeSeconds: 3600}))
	assert.False(t, wormShortened(&filer_pb.FilerConf_PathConf{Worm: proto.Bool(true), WormRetentionTimeSeconds: 3600}, &filer_pb.FilerConf_PathConf{Worm: proto.Bool(true)}))
}

func TestS3BucketAdoptWarnsAboutCollectionOfExistingBucketRule(t *testing.T) {
	s := newBucketAdoptTestFilerServer(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mydata/", Collection: "leftover"})
	out, err := runBucketAdopt(t, s, "-dir", "/mydata")
	require.NoError(t, err)
	assert.Contains(t, out, `collection "" => "leftover"`)
	assert.Contains(t, out, "new writes go to collection leftover")
	assert.Contains(t, out, "deleting bucket mydata will delete collection leftover")
	assert.NotContains(t, out, "new S3 writes go to collection mydata")
}
