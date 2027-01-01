package weed_server

import (
	"context"
	"errors"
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

func transactWriteOnce(fs *FilerServer, fromOtherCluster bool, mutations ...*filer_pb.ObjectMutation) error {
	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: writeOnceDir + "/" + writeOnceName, Mutations: mutations, IsFromOtherCluster: fromOtherCluster,
	})
	if err == nil && resp.Error != "" {
		return filer_pb.FilerErrorToSentinel(resp.ErrorCode)
	}
	return err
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
		_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: writeOnceDir, Name: writeOnceName, IsDeleteData: true, IsFromOtherCluster: fromOtherCluster})
		return err
	},
	"delete of the folder above": func(fs *FilerServer, fromOtherCluster bool) error {
		_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "b", IsRecursive: true, IgnoreRecursiveError: true, IsFromOtherCluster: fromOtherCluster})
		return err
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
	if err == nil && resp.Error != "" {
		return filer_pb.FilerErrorToSentinel(resp.ErrorCode)
	}
	return err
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
