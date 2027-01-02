package shell

import (
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func newTestFileFilter(include, exclude string) *FileFilter {
	defaultInt64 := int64(-1)
	return &FileFilter{
		include:     &include,
		exclude:     &exclude,
		minSize:     &defaultInt64,
		maxSize:     &defaultInt64,
		minAge:      &defaultInt64,
		maxAge:      &defaultInt64,
		minCacheAge: &defaultInt64,
		now:         time.Now().Unix(),
	}
}

func testFileEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{},
	}
}

func testDirEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        name,
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{},
	}
}

func TestPlanLocalToRemoteSync(t *testing.T) {
	tests := []struct {
		name              string
		dirToCopy         string
		localFiles        map[string]*filer_pb.Entry
		remoteFiles       map[string]bool // path -> isDirectory
		forceUpdate       bool
		deleteExtraneous  bool
		fileFilter        *FileFilter
		wantFilesToCopy   []string
		wantFilesToDelete []string
	}{
		{
			name:      "copy local-only files, no delete flag",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
				"/mnt/b.txt": testFileEntry("b.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/b.txt":      false,
				"/mnt/orphan.txt": false,
			},
			fileFilter:      newTestFileFilter("", ""),
			wantFilesToCopy: []string{"/mnt/a.txt"},
		},
		{
			name:      "delete flag removes remote-only files",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.txt":       false,
				"/mnt/orphan.txt":  false,
				"/mnt/orphan2.txt": false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", ""),
			wantFilesToDelete: []string{"/mnt/orphan.txt", "/mnt/orphan2.txt"},
		},
		{
			name:       "delete with empty local storage removes all remote files",
			dirToCopy:  "/mnt",
			localFiles: map[string]*filer_pb.Entry{},
			remoteFiles: map[string]bool{
				"/mnt/orphan.txt": false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", ""),
			wantFilesToDelete: []string{"/mnt/orphan.txt"},
		},
		{
			name:      "delete respects include pattern",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.pdf": testFileEntry("a.pdf"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.pdf":      false,
				"/mnt/orphan.pdf": false,
				"/mnt/keep.txt":   false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("*.pdf", ""),
			wantFilesToDelete: []string{"/mnt/orphan.pdf"},
		},
		{
			name:      "delete respects exclude pattern",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.txt":      false,
				"/mnt/orphan.txt": false,
				"/mnt/keep.bak":   false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", "*.bak"),
			wantFilesToDelete: []string{"/mnt/orphan.txt"},
		},
		{
			name:      "delete ignores size/age filters",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.txt":      false,
				"/mnt/orphan.txt": false,
			},
			deleteExtraneous: true,
			fileFilter: func() *FileFilter {
				ff := newTestFileFilter("", "")
				minSize := int64(1000000) // would exclude orphan.txt from copying if it applied to deletion
				ff.minSize = &minSize
				return ff
			}(),
			wantFilesToDelete: []string{"/mnt/orphan.txt"},
		},
		{
			name:      "delete removes orphaned files, directory entries left alone",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.txt":               false,
				"/mnt/old":                 true,
				"/mnt/old/sub":             true,
				"/mnt/old/sub/orphan.txt":  false,
				"/mnt/old/sub2":            true,
				"/mnt/old/sub2/orphan.txt": false,
			},
			deleteExtraneous: true,
			fileFilter:       newTestFileFilter("", ""),
			wantFilesToDelete: []string{
				"/mnt/old/sub/orphan.txt",
				"/mnt/old/sub2/orphan.txt",
			},
		},
		{
			name:      "exclude pattern protects remote files under nested directory",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.txt":          false,
				"/mnt/old":            true,
				"/mnt/old/orphan.txt": false,
				"/mnt/old/keep.bak":   false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", "*.bak"),
			wantFilesToDelete: []string{"/mnt/old/orphan.txt"},
		},
		{
			name:      "remote files outside -dir are never deleted",
			dirToCopy: "/mnt/foo",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/foo/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/foo/a.txt":      false,
				"/mnt/foo/orphan.txt": false,
				"/mnt/foobar/b.txt":   false, // sibling sharing the "foo" key prefix, must be left alone
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", ""),
			wantFilesToDelete: []string{"/mnt/foo/orphan.txt"},
		},
		{
			name:      "directory present locally is not deleted",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/dir": testDirEntry("dir"),
			},
			remoteFiles: map[string]bool{
				"/mnt/dir": true,
			},
			deleteExtraneous: true,
			fileFilter:       newTestFileFilter("", ""),
		},
		{
			name:      "forceUpdate copies files that exist on remote",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles: map[string]bool{
				"/mnt/a.txt": false,
			},
			forceUpdate:     true,
			fileFilter:      newTestFileFilter("", ""),
			wantFilesToCopy: []string{"/mnt/a.txt"},
		},
		{
			name:      "local directories are not copied",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/dir":   testDirEntry("dir"),
				"/mnt/a.txt": testFileEntry("a.txt"),
			},
			remoteFiles:     map[string]bool{},
			fileFilter:      newTestFileFilter("", ""),
			wantFilesToCopy: []string{"/mnt/a.txt"},
		},
		{
			name:      "delete keeps the markers of the directories that exist",
			dirToCopy: "/mnt",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt":           testDirEntry("mnt"),
				"/mnt/dir":       testDirEntry("dir"),
				"/mnt/dir/a.txt": testFileEntry("a.txt"),
				"/mnt/file":      testFileEntry("file"),
			},
			remoteFiles: map[string]bool{
				"/mnt/":          false, // the marker of the mounted prefix
				"/mnt/dir/":      false,
				"/mnt/dir/a.txt": false,
				"/mnt/file":      false,
				"/mnt/file/":     false, // a file has that name now
				"/mnt/gone/":     false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", ""),
			wantFilesToDelete: []string{"/mnt/file/", "/mnt/gone/"},
		},
		{
			name:       "delete below a directory keeps its marker",
			dirToCopy:  "/mnt/dir",
			localFiles: map[string]*filer_pb.Entry{"/mnt/dir": testDirEntry("dir")},
			remoteFiles: map[string]bool{
				"/mnt/dir/":   false,
				"/mnt/dir2/":  false,
				"/mnt/dir/x/": false,
			},
			deleteExtraneous:  true,
			fileFilter:        newTestFileFilter("", ""),
			wantFilesToDelete: []string{"/mnt/dir/x/"},
		},
		{
			name: "force update leaves a file whose content is only on the remote",
			localFiles: map[string]*filer_pb.Entry{
				"/mnt/cached":   mountedFile("v1", "cached"),
				"/mnt/uncached": mountedFile("v1"),
			},
			remoteFiles:     map[string]bool{"/mnt/cached": false, "/mnt/uncached": false},
			dirToCopy:       "/mnt",
			forceUpdate:     true,
			fileFilter:      newTestFileFilter("", ""),
			wantFilesToCopy: []string{"/mnt/cached"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan := planLocalToRemoteSync(tt.localFiles, tt.remoteFiles, util.FullPath(tt.dirToCopy), tt.forceUpdate, tt.deleteExtraneous, tt.fileFilter)
			if !reflect.DeepEqual(plan.filesToCopy, tt.wantFilesToCopy) {
				t.Errorf("filesToCopy = %v, want %v", plan.filesToCopy, tt.wantFilesToCopy)
			}
			if !reflect.DeepEqual(plan.filesToDelete, tt.wantFilesToDelete) {
				t.Errorf("filesToDelete = %v, want %v", plan.filesToDelete, tt.wantFilesToDelete)
			}
		})
	}
}

type keyListRemote struct {
	remote_storage.RemoteStorageClient
	keys []string
}

func (r *keyListRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}

func (r *keyListRemote) HasBucket() bool { return true }

func (r *keyListRemote) Traverse(loc *remote_pb.RemoteStorageLocation, visit remote_storage.VisitFunc) error {
	for _, key := range r.keys {
		if strings.HasPrefix(key, loc.Path) {
			dir, name := util.FullPath(key).DirAndName()
			if err := visit(dir, name, false, &filer_pb.RemoteEntry{}); err != nil {
				return err
			}
		}
	}
	return nil
}

// The marker of the directory given with -dir goes with that directory.
func TestRemoteCopyLocalDeletesTheMarkerOfAMissingDir(t *testing.T) {
	remote_storage.RemoteStorageClientMakers["keylisttest"] = &keyListRemote{keys: []string{"/dir/", "/gone/", "/gone/a.txt"}}
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, "keylisttest") })
	// remote.mount -dir=/mnt/ keys the mount with the slash
	for _, mountDir := range []string{"/mnt", "/mnt/"} {
		testRemoteCopyLocalDeletes(t, mountDir)
	}
}

func testRemoteCopyLocalDeletes(t *testing.T, mountDir string) {
	commandEnv := newRemoteCopyLocalTestEnv(t, "keylisttest", map[string]*remote_pb.RemoteStorageLocation{
		mountDir: {Name: "keylisttest", Bucket: "b", Path: "/"},
	}, "/mnt/dir")

	for dir, want := range map[string][]string{
		"/mnt":       {"DELETE: /mnt/gone/", "DELETE: /mnt/gone/a.txt"},
		"/mnt/":      {"DELETE: /mnt/gone/", "DELETE: /mnt/gone/a.txt"},
		"/mnt/dir":   nil,
		"/mnt/dir/":  nil,
		"/mnt/gone":  {"DELETE: /mnt/gone/", "DELETE: /mnt/gone/a.txt"},
		"/mnt/gone/": {"DELETE: /mnt/gone/", "DELETE: /mnt/gone/a.txt"},
	} {
		if deletes := remoteCopyLocalDeletes(t, commandEnv, dir); !reflect.DeepEqual(deletes, want) {
			t.Errorf("mount %s, -dir=%s: %q, want %q", mountDir, dir, deletes, want)
		}
	}
}

// Only the trailing slash of -dir is dropped, so a mount keyed with a doubled
// slash is still found under its parent mount.
func TestRemoteCopyLocalFindsTheMountKeyedAsGiven(t *testing.T) {
	remote_storage.RemoteStorageClientMakers["nestedmounttest"] = &keyListRemote{keys: []string{"/a/sub/x.txt", "/b/x.txt"}}
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, "nestedmounttest") })
	commandEnv := newRemoteCopyLocalTestEnv(t, "nestedmounttest", map[string]*remote_pb.RemoteStorageLocation{
		"/mnt":      {Name: "nestedmounttest", Bucket: "b", Path: "/a"},
		"/mnt//sub": {Name: "nestedmounttest", Bucket: "b", Path: "/b"},
	})
	for _, dir := range []string{"/mnt//sub", "/mnt//sub/"} {
		if deletes, want := remoteCopyLocalDeletes(t, commandEnv, dir), []string{"DELETE: /mnt//sub/x.txt"}; !reflect.DeepEqual(deletes, want) {
			t.Errorf("-dir=%s: %q, want %q", dir, deletes, want)
		}
	}
}

// A mount keyed exactly as -dir wins over one keyed with more or fewer trailing slashes.
func TestRemoteCopyLocalPrefersTheMountKeyedExactly(t *testing.T) {
	remote_storage.RemoteStorageClientMakers["exactmounttest"] = &keyListRemote{keys: []string{"/a/x.txt", "/b/y.txt", "/c/z.txt"}}
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, "exactmounttest") })
	commandEnv := newRemoteCopyLocalTestEnv(t, "exactmounttest", map[string]*remote_pb.RemoteStorageLocation{
		"/mnt":   {Name: "exactmounttest", Bucket: "b", Path: "/a"},
		"/mnt/":  {Name: "exactmounttest", Bucket: "b", Path: "/b"},
		"/mnt//": {Name: "exactmounttest", Bucket: "b", Path: "/c"},
	})
	for dir, want := range map[string]string{
		"/mnt":   "DELETE: /mnt/x.txt",
		"/mnt/":  "DELETE: /mnt/y.txt",
		"/mnt//": "DELETE: /mnt/z.txt",
	} {
		deletes := remoteCopyLocalDeletes(t, commandEnv, dir)
		if !reflect.DeepEqual(deletes, []string{want}) {
			t.Errorf("-dir=%s: %q, want %q", dir, deletes, want)
		}
	}
}

func newRemoteCopyLocalTestEnv(t *testing.T, remoteName string, mappings map[string]*remote_pb.RemoteStorageLocation, dirs ...string) *CommandEnv {
	filerServer := newFsDuTestFilerServer()
	for _, dir := range dirs {
		filerServer.addDir(dir)
	}
	for name, message := range map[string]proto.Message{
		filer.REMOTE_STORAGE_MOUNT_FILE:               &remote_pb.RemoteStorageMapping{Mappings: mappings},
		remoteName + filer.REMOTE_STORAGE_CONF_SUFFIX: &remote_pb.RemoteConf{Name: remoteName, Type: remoteName},
	} {
		content, err := proto.Marshal(message)
		if err != nil {
			t.Fatal(err)
		}
		filerServer.addEntry(filer.DirectoryEtcRemote, &filer_pb.Entry{Name: name, Content: content})
	}
	return newFsDuTestCommandEnv(t, filerServer)
}

func remoteCopyLocalDeletes(t *testing.T, commandEnv *CommandEnv, dir string) (deletes []string) {
	var out strings.Builder
	if err := (&commandRemoteCopyLocal{}).Do([]string{"-dir=" + dir, "-delete", "-dryRun"}, commandEnv, &out); err != nil {
		t.Fatalf("-dir=%s: %v", dir, err)
	}
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.HasPrefix(line, "DELETE: ") {
			deletes = append(deletes, line)
		}
	}
	return deletes
}

type uploadRemote struct {
	*objectRemote
	duringUpload func()
}

func (r *uploadRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}

func (r *uploadRemote) WriteFile(*remote_pb.RemoteStorageLocation, *filer_pb.Entry, io.Reader) (*filer_pb.RemoteEntry, error) {
	r.duringUpload()
	return remoteStamp("v1"), nil
}

func TestRemoteCopyLocalKeepsWhatIsWrittenMeanwhile(t *testing.T) {
	file := func(content string) *filer_pb.Entry {
		return &filer_pb.Entry{Content: []byte(content), Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))}}
	}
	for _, written := range []string{"", "new"} {
		fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{"/mnt/a": file("old")}, nil)
		remote_storage.RemoteStorageClientMakers[conf.Type] = &uploadRemote{fake.remote, func() {
			if written != "" {
				fake.write("/mnt/a", file(written))
			}
		}}
		err := (&commandRemoteCopyLocal{}).doLocalToRemoteCopy(newFsDuTestCommandEnv(t, fake), io.Discard, "/mnt", loc, "/mnt", conf, 1, false, false, false, newTestFileFilter("", ""))

		entry, want := fake.entries["/mnt/a"], "old"
		if written != "" {
			want = written
		}
		if string(entry.Content) != want || (entry.RemoteEntry == nil) != (written != "") || (err == nil) != (written == "") {
			t.Errorf("written meanwhile %q: content %q, remote %v, error %v", written, entry.Content, entry.RemoteEntry, err)
		}
		// the remote has the file by now, so only -forceUpdate copies it again
		if err != nil && !strings.Contains(err.Error(), "-forceUpdate") {
			t.Errorf("the error does not say how to copy the file again: %v", err)
		}
	}
}

func TestFileFilter_matchesName(t *testing.T) {
	tests := []struct {
		name     string
		include  string
		exclude  string
		fileName string
		want     bool
	}{
		{"no filters", "", "", "a.txt", true},
		{"include match", "*.pdf", "", "a.pdf", true},
		{"include mismatch", "*.pdf", "", "a.txt", false},
		{"exclude match", "", "*.tmp", "a.tmp", false},
		{"exclude mismatch", "", "*.tmp", "a.txt", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ff := newTestFileFilter(tt.include, tt.exclude)
			if got := ff.matchesName(tt.fileName); got != tt.want {
				t.Errorf("matchesName(%q) = %v, want %v", tt.fileName, got, tt.want)
			}
		})
	}
}

// A lazy mount lists only what has been asked for, so -delete would remove the
// remote files the filer never saw. Pulling the whole mount lists them.
func TestRemoteCopyLocalDeleteWaitsForTheMetadataOfALazyMount(t *testing.T) {
	fake, conf, _ := newMountFiler(t, nil, map[string]string{"/a": "v1", "/b": "v1"})
	content, err := proto.Marshal(conf)
	if err != nil {
		t.Fatal(err)
	}
	fake.write(filer.DirectoryEtcRemote+"/"+conf.Name+filer.REMOTE_STORAGE_CONF_SUFFIX, &filer_pb.Entry{Content: content})
	env := newFsDuTestCommandEnv(t, fake)

	run := func(command interface {
		Do([]string, *CommandEnv, io.Writer) error
	}, args ...string) (string, error) {
		var out strings.Builder
		err := command.Do(args, env, &out)
		return out.String(), err
	}
	must := func(out string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	mount := func(args ...string) {
		t.Helper()
		must(run(&commandRemoteMount{}, append([]string{"-dir=/mnt", "-remote=" + conf.Name + "/b", "-nonempty"}, args...)...))
	}
	wantRefused := func(step string) {
		t.Helper()
		if _, err := run(&commandRemoteCopyLocal{}, "-dir=/mnt", "-delete", "-dryRun"); err == nil || !strings.Contains(err.Error(), "remote.meta.sync -dir=/mnt") {
			t.Fatalf("%s: -delete error %v, want one that names remote.meta.sync", step, err)
		}
	}
	wantAllowed := func(step string) {
		t.Helper()
		if out := must(run(&commandRemoteCopyLocal{}, "-dir=/mnt", "-delete", "-dryRun")); !strings.Contains(out, "Files to delete from remote: 0") {
			t.Fatalf("%s: %s", step, out)
		}
	}

	mount("-metadataStrategy=lazy")
	wantRefused("lazy mount")
	must(run(&commandRemoteMetaSync{}, "-dir=/mnt/sub"))
	wantRefused("one folder pulled")

	// remounted while the metadata is pulled: the new mount is left alone
	fake.remote.beforeListing = func() {
		fake.remote.beforeListing = nil
		mount("-metadataStrategy=lazy", "-listingCacheTTL=60")
	}
	must(run(&commandRemoteMetaSync{}, "-dir=/mnt"))
	wantRefused("remounted during the pull")

	must(run(&commandRemoteMetaSync{}, "-dir=/mnt"))
	wantAllowed("whole mount pulled")

	mount("-metadataStrategy=eager")
	wantAllowed("eager mount")
}
