package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const writeOnceDir, writeOnceName = "/b/keep/sub", "locked.txt"

func writeOnceEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0644}, Content: []byte("new")}
}

// answeredError is the error that an answer holds, with or without a code.
func answeredError(text string, code filer_pb.FilerError) error {
	if sentinel := filer_pb.FilerErrorToSentinel(code); sentinel != nil {
		return sentinel
	}
	if text != "" {
		return errors.New(text)
	}
	return nil
}

func deleteWriteOnce(fs *FilerServer, req *filer_pb.DeleteEntryRequest) error {
	resp, err := fs.DeleteEntry(context.Background(), req)
	if err != nil {
		return err
	}
	return answeredError(resp.Error, filer_pb.FilerError_OK)
}

func transactWriteOnce(fs *FilerServer, fromOtherCluster bool, mutations ...*filer_pb.ObjectMutation) error {
	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: writeOnceDir + "/" + writeOnceName, Mutations: mutations, IsFromOtherCluster: fromOtherCluster,
	})
	if err != nil {
		return err
	}
	return answeredError(resp.Error, resp.ErrorCode)
}

// writeOnceCalls change or replace the file, each as a gateway, a shell or a mount
// sends it, or as filer.sync does.
var writeOnceCalls = map[string]func(fs *FilerServer, fromOtherCluster bool) error{
	"create": func(fs *FilerServer, fromOtherCluster bool) error {
		return createWriteOnce(fs, writeOnceDir, writeOnceEntry(writeOnceName), fromOtherCluster)
	},
	"create with a slash too many": func(fs *FilerServer, fromOtherCluster bool) error {
		return createWriteOnce(fs, "/b//keep/sub/", writeOnceEntry(writeOnceName), fromOtherCluster)
	},
	"create below it": func(fs *FilerServer, fromOtherCluster bool) error {
		return createWriteOnce(fs, writeOnceDir+"/"+writeOnceName+"/a", writeOnceEntry("child"), fromOtherCluster)
	},
	"update": func(fs *FilerServer, fromOtherCluster bool) error {
		_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: writeOnceDir, Entry: writeOnceEntry(writeOnceName), IsFromOtherCluster: fromOtherCluster})
		return err
	},
	"delete": func(fs *FilerServer, fromOtherCluster bool) error {
		return deleteWriteOnce(fs, &filer_pb.DeleteEntryRequest{Directory: writeOnceDir, Name: writeOnceName, IsDeleteData: true, IsFromOtherCluster: fromOtherCluster})
	},
	"delete of the folder above": func(fs *FilerServer, fromOtherCluster bool) error {
		return deleteWriteOnce(fs, &filer_pb.DeleteEntryRequest{Directory: "/", Name: "b", IsRecursive: true, IgnoreRecursiveError: true, IsFromOtherCluster: fromOtherCluster})
	},
	"rename": func(fs *FilerServer, fromOtherCluster bool) error {
		return renameWriteOnce(fs, writeOnceDir+"/"+writeOnceName, "/out/moved", fromOtherCluster)
	},
	"rename over it": func(fs *FilerServer, fromOtherCluster bool) error {
		return renameWriteOnce(fs, "/b/open.txt", writeOnceDir+"/"+writeOnceName, fromOtherCluster)
	},
	"rename of the folder above": func(fs *FilerServer, fromOtherCluster bool) error {
		return renameWriteOnce(fs, "/b", "/out/b", fromOtherCluster)
	},
	"object put": func(fs *FilerServer, fromOtherCluster bool) error {
		return transactWriteOnce(fs, fromOtherCluster, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: writeOnceDir, Entry: writeOnceEntry(writeOnceName)})
	},
	"object put below it": func(fs *FilerServer, fromOtherCluster bool) error {
		return transactWriteOnce(fs, fromOtherCluster, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: writeOnceDir + "/" + writeOnceName, Entry: writeOnceEntry("child")})
	},
	"object delete after a put": func(fs *FilerServer, fromOtherCluster bool) error {
		return transactWriteOnce(fs, fromOtherCluster,
			&filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: "/b/keep/sub/.versions", Entry: writeOnceEntry("v_null")},
			&filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: writeOnceDir, Name: writeOnceName, IsDeleteData: true})
	},
	"object content": func(fs *FilerServer, fromOtherCluster bool) error {
		return transactWriteOnce(fs, fromOtherCluster, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: writeOnceDir, Name: writeOnceName, SetContent: true, Content: []byte("new")})
	},
}

func createWriteOnce(fs *FilerServer, dir string, entry *filer_pb.Entry, fromOtherCluster bool) error {
	resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: entry, IsFromOtherCluster: fromOtherCluster})
	if err != nil {
		return err
	}
	return answeredError(resp.Error, resp.ErrorCode)
}

func renameWriteOnce(fs *FilerServer, source, target util.FullPath, fromOtherCluster bool) error {
	oldDir, oldName := source.DirAndName()
	newDir, newName := target.DirAndName()
	req := &filer_pb.AtomicRenameEntryRequest{OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName}
	if fromOtherCluster {
		req.Signatures = []int32{7}
	}
	_, err := fs.AtomicRenameEntry(context.Background(), req)
	return err
}

func TestGrpcWritesKeepWriteOnceFiles(t *testing.T) {
	for name, call := range writeOnceCalls {
		for _, tc := range []struct {
			name             string
			stamped          time.Time
			mode             uint32
			retention        uint64
			fromOtherCluster bool
			kept             bool
		}{
			{name: "write-once", stamped: time.Now(), mode: 0444, kept: true},
			{name: "read-only but not under the rule yet", mode: 0444},
			{name: "after its time", stamped: time.Now().Add(-time.Hour), mode: 0444, retention: 60},
			{name: "S3 retention only", stamped: time.Now(), mode: 0660},
			{name: "from another cluster", stamped: time.Now(), mode: 0444, fromOtherCluster: true},
		} {
			t.Run(name+", "+tc.name, func(t *testing.T) {
				server, store := newWormTreeServer(t, tc.stamped, tc.retention)
				before := store.entries[writeOnceDir+"/"+writeOnceName]
				before.Mode = 0
				before.Mode |= filer.PbToEntryAttribute(&filer_pb.FuseAttributes{FileMode: tc.mode}).Mode

				err := call(server, tc.fromOtherCluster)
				if !tc.kept {
					if err != nil {
						t.Fatalf("refused: %v", err)
					}
					return
				}
				if !errors.Is(err, filer_pb.ErrReadOnly) && status.Code(err) != codes.PermissionDenied {
					t.Errorf("answered with %v", err)
				}
				entry, err := store.FindEntry(context.Background(), writeOnceDir+"/"+writeOnceName)
				if err != nil || string(entry.Content) != "kept" || entry.IsDirectory() || entry.WORMEnforcedAtTsNs != tc.stamped.UnixNano() {
					t.Errorf("the file after it: %+v, %v", entry, err)
				}
				if len(store.entries) != 6 {
					t.Errorf("a refused call stored something: %d entries", len(store.entries))
				}
			})
		}
	}
}

// A mount sends the last writes after the chmod, and the shell moves chunks.
func TestGrpcWritesOfTheWriteOnceFileItself(t *testing.T) {
	stamp := time.Now()
	same := func() *filer_pb.Entry {
		entry := writeOnceEntry(writeOnceName)
		entry.Attributes.FileMode, entry.WormEnforcedAtTsNs = 0444, stamp.UnixNano()
		return entry
	}
	longer := same()
	longer.WormEnforcedAtTsNs++
	longer.Extended = map[string][]byte{s3_constants.ExtRetentionUntilDateKey: []byte("9999999999")}
	for name, tc := range map[string]struct {
		call func(fs *FilerServer) error
		kept bool
	}{
		"create": {call: func(fs *FilerServer) error { return createWriteOnce(fs, writeOnceDir, same(), false) }},
		"update": {call: func(fs *FilerServer) error {
			_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: writeOnceDir, Entry: same()})
			return err
		}},
		"S3 retention": {call: func(fs *FilerServer) error {
			_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: writeOnceDir, Entry: longer})
			return err
		}},
		"S3 tag": {call: func(fs *FilerServer) error {
			return transactWriteOnce(fs, false, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: writeOnceDir, Name: writeOnceName, SetExtended: map[string][]byte{"k": []byte("v")}})
		}},
		"copy of another write-once file": {kept: true, call: func(fs *FilerServer) error {
			return createWriteOnce(fs, writeOnceDir, proto.Clone(longer).(*filer_pb.Entry), false)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			server, store := newWormTreeServer(t, stamp, 0)
			store.entries[writeOnceDir+"/"+writeOnceName].Mode = 0444
			if err := tc.call(server); errors.Is(err, filer_pb.ErrReadOnly) != tc.kept || !tc.kept && err != nil {
				t.Errorf("answered with %v", err)
			}
			entry, err := store.FindEntry(context.Background(), writeOnceDir+"/"+writeOnceName)
			if err != nil || entry.WORMEnforcedAtTsNs < stamp.UnixNano() || tc.kept && string(entry.Content) != "kept" {
				t.Errorf("the file after it: %+v, %v", entry, err)
			}
		})
	}
}

// The tests above rely on it: a store's own errors have no code.
func TestAnsweredErrorWithoutACode(t *testing.T) {
	server, store := newWormTreeServer(t, time.Time{}, 0)
	server.filer.Store = filer.NewFilerStoreWrapper(failingDeleteStore{store})
	if err := writeOnceCalls["delete"](server, false); err == nil {
		t.Error("a delete that the store failed is taken for done")
	}
	if err := writeOnceCalls["object delete after a put"](server, false); err == nil {
		t.Error("an object delete that the store failed is taken for done")
	}
}

type failingDeleteStore struct{ *renameTestStore }

func (failingDeleteStore) DeleteEntry(context.Context, util.FullPath) error {
	return errors.New("store error")
}

// A directory can be an object: one with keys below it, or the key "dir/". Each
// can be empty.
func TestGrpcDeletesKeepWriteOnceDirectoryObjects(t *testing.T) {
	for name, tc := range map[string]struct {
		mark func(entry *filer.Entry)
		kept bool
	}{
		"bare directory": {func(*filer.Entry) {}, false},
		"empty object": {func(entry *filer.Entry) {
			entry.Extended = map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")}
		}, true},
		"object":       {func(entry *filer.Entry) { entry.Content = []byte("data") }, true},
		"empty marker": {func(entry *filer.Entry) { entry.Mime = s3_constants.FolderMimeType }, true},
	} {
		for call, remove := range map[string]func(fs *FilerServer) error{
			"delete": func(fs *FilerServer) error {
				return deleteWriteOnce(fs, &filer_pb.DeleteEntryRequest{Directory: "/b/keep", Name: "dir", IsRecursive: true})
			},
			"delete of the folder above": func(fs *FilerServer) error {
				return deleteWriteOnce(fs, &filer_pb.DeleteEntryRequest{Directory: "/b", Name: "keep", IsRecursive: true})
			},
			"object delete": func(fs *FilerServer) error {
				return transactWriteOnce(fs, false, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: "/b/keep", Name: "dir", IsRecursive: true})
			},
		} {
			t.Run(name+", "+call, func(t *testing.T) {
				server, store := newWormTreeServer(t, time.Time{}, 0)
				dir := newDirectoryEntry("/b/keep/dir", 20)
				dir.Mode = os.ModeDir | 0555
				dir.WORMEnforcedAtTsNs = time.Now().UnixNano()
				tc.mark(dir)
				store.entries["/b/keep/dir"] = dir
				err := remove(server)
				if refused := errors.Is(err, filer_pb.ErrReadOnly) || status.Code(err) == codes.PermissionDenied; refused != tc.kept || !refused && err != nil {
					t.Errorf("answered with %v", err)
				}
				if _, found := store.entries["/b/keep/dir"]; found != tc.kept {
					t.Errorf("directory there: %v, want %v", found, tc.kept)
				}
			})
		}
	}
}

// Earlier filers stored names with empty and dot segments. A call keeps the
// write-once file there, and the one that its event would be taken for.
func TestWriteOnceFilesUnderOtherSpellingsOfThePath(t *testing.T) {
	for _, dir := range []string{"/b//keep/sub", "/b/./keep/sub", "/b/keep/sub/", "/b/keep/sub/.", "/b/x/../keep/sub", writeOnceDir} {
		for call, change := range map[string]func(fs *FilerServer) error{
			"delete": func(fs *FilerServer) error {
				return deleteWriteOnce(fs, &filer_pb.DeleteEntryRequest{Directory: dir, Name: writeOnceName})
			},
			"object delete": func(fs *FilerServer) error {
				return transactWriteOnce(fs, false, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: writeOnceName})
			},
			"object content": func(fs *FilerServer) error {
				return transactWriteOnce(fs, false, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: dir, Name: writeOnceName, SetContent: true, Content: []byte("new")})
			},
			"object put": func(fs *FilerServer) error {
				return transactWriteOnce(fs, false, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: writeOnceEntry(writeOnceName)})
			},
			"rename": func(fs *FilerServer) error {
				_, err := fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: dir, OldName: writeOnceName, NewDirectory: "/out", NewName: "moved"})
				return err
			},
			"http delete": func(fs *FilerServer) error {
				rec := httptest.NewRecorder()
				fs.DeleteHandler(rec, &http.Request{Method: http.MethodDelete, URL: &url.URL{Path: string(util.NewFullPath(dir, writeOnceName))}})
				if rec.Code == http.StatusForbidden {
					return filer_pb.ErrReadOnly
				}
				if rec.Code >= 400 {
					return fmt.Errorf("%d %s", rec.Code, rec.Body)
				}
				return nil
			},
		} {
			spelled := util.NewFullPath(dir, writeOnceName)
			for _, kept := range []util.FullPath{spelled, writeOnceDir + "/" + writeOnceName} {
				t.Run(call+" "+string(spelled)+" with "+string(kept), func(t *testing.T) {
					server, store := newWormTreeServer(t, time.Time{}, 0)
					file := newFileEntry(string(spelled), 20)
					file.Content = []byte("kept")
					store.entries[string(spelled)] = file
					store.entries[string(kept)].Mode = 0444
					store.entries[string(kept)].WORMEnforcedAtTsNs = time.Now().UnixNano()

					err := change(server)
					entry := store.entries[string(kept)]
					if entry == nil || string(entry.Content) != "kept" {
						t.Errorf("the file is %+v after %v", entry, err)
					}
					refused := errors.Is(err, filer_pb.ErrReadOnly) || status.Code(err) == codes.PermissionDenied
					// It deletes the file as spelled and sends no event for it.
					free := call == "http delete" && kept != spelled
					// These know only the clean path, a transaction unless the folder has a dot segment.
					clean := call == "delete" || strings.HasPrefix(call, "object ") && !util.FullPath(dir).HasDotSegment()
					free = free || clean && kept != writeOnceDir+"/"+writeOnceName
					if refused == free || free && err != nil {
						t.Errorf("answered with %v", err)
					}
				})
			}
		}
	}
}

// The answer to a transaction can get lost, and its sender repeats it.
func TestRefusalForAWriteOnceFileIsReplayed(t *testing.T) {
	server, store := newWormTreeServer(t, time.Now(), 0)
	store.entries[writeOnceDir+"/"+writeOnceName].Mode = 0444
	for _, m := range []*filer_pb.ObjectMutation{
		{Type: filer_pb.ObjectMutation_PUT, Directory: writeOnceDir, Entry: writeOnceEntry(writeOnceName)},
		{Type: filer_pb.ObjectMutation_DELETE, Directory: writeOnceDir, Name: writeOnceName},
		{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: writeOnceDir, Name: writeOnceName, SetContent: true},
	} {
		for try := 0; try < 2; try++ {
			resp, err := server.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey: writeOnceDir + "/" + writeOnceName, RequestId: m.Type.String(), Mutations: []*filer_pb.ObjectMutation{m},
			})
			if err != nil || resp.ErrorCode != filer_pb.FilerError_READ_ONLY || resp.FailedMutation == nil {
				t.Errorf("%v, try %d: %v, %v", m.Type, try, resp, err)
			}
		}
	}
}

// Another filer makes the file write-once after this one has checked the patch.
func TestPatchKeepsAFileThatBecameWriteOnceMeanwhile(t *testing.T) {
	for _, stores := range conflictStores {
		for _, alone := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/alone=%v", stores.name, alone), func(t *testing.T) {
				a, b, store, _ := stores.filers(t)
				for _, fs := range []*FilerServer{a, b} {
					if err := fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/ckpt/run/", Worm: proto.Bool(true)}); err != nil {
						t.Fatal(err)
					}
				}
				file := newFileEntry("/ckpt/run/f", 101)
				file.Content, file.Mode = []byte("kept"), 0644
				store.entries["/ckpt/run/f"] = file
				stamp := time.Now().UnixNano()
				meanwhile(store, "/ckpt/run/f", 1, func() {
					entry := file.ToProtoEntry()
					entry.Attributes.FileMode, entry.WormEnforcedAtTsNs = 0444, stamp
					if _, err := b.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/ckpt/run", Entry: entry}); err != nil {
						t.Error(err)
					}
				})
				req := patchOfF("a", nil, "k", "v")
				req.Mutations[0].SetContent, req.Mutations[0].Content = true, []byte("new")
				if !alone { // not in a store transaction
					req.Mutations = append(req.Mutations, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/ckpt/run", Name: "none"})
				}
				for try := 0; try < 2; try++ {
					resp, err := a.ObjectTransaction(context.Background(), req)
					if err != nil || resp.ErrorCode != filer_pb.FilerError_READ_ONLY {
						t.Errorf("try %d: %v, %v", try, resp, err)
					}
				}
				if entry := storedEntry(t, store, "/ckpt/run/f"); string(entry.Content) != "kept" || entry.WORMEnforcedAtTsNs != stamp {
					t.Errorf("the file after it: %+v", entry)
				}
			})
		}
	}
}

func TestPatchKeepsTheStampOfAWriteOnceFile(t *testing.T) {
	stamp := time.Now()
	for _, tc := range []struct {
		stamp int64
		kept  bool
	}{{1, true}, {stamp.UnixNano() + 1, false}} {
		server, store := newWormTreeServer(t, stamp, 0)
		store.entries[writeOnceDir+"/"+writeOnceName].Mode = 0444
		err := transactWriteOnce(server, false, &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: writeOnceDir, Name: writeOnceName, WormEnforcedAtTsNs: tc.stamp})
		if errors.Is(err, filer_pb.ErrReadOnly) != tc.kept || !tc.kept && err != nil {
			t.Errorf("stamp %d: %v", tc.stamp, err)
		}
	}
}
