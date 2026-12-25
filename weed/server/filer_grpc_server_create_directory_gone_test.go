package weed_server

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A mount asks to skip the directory of an entry it creates: it has seen it.
// Another filer deleted that directory since. The create makes it again, or no
// listing would show the entry.
func TestCreateMakesADirectoryAnotherFilerDeleted(t *testing.T) {
	ifAbsent := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}}
	for _, tt := range []struct {
		name string
		ask  func(*filer_pb.CreateEntryRequest)
	}{
		{"create", func(*filer_pb.CreateEntryRequest) {}},
		{"create if absent", func(req *filer_pb.CreateEntryRequest) { req.Condition = ifAbsent }},
		{"mkdir", func(req *filer_pb.CreateEntryRequest) {
			req.OExcl, req.Entry.IsDirectory = true, true
			req.Entry.Attributes.FileMode = uint32(os.ModeDir | 0755)
		}},
	} {
		txnStore := newVersionedTxnStore()
		for _, st := range []struct {
			name  string
			store filer.FilerStore
			rows  *renameTestStore
		}{
			{"a store that keeps no transaction", newRenameTestStore(), nil},
			{"a store that refuses conflicting commits", txnStore, txnStore.renameTestStore},
		} {
			t.Run(tt.name+", "+st.name, func(t *testing.T) {
				rows := st.rows
				if rows == nil {
					rows = st.store.(*renameTestStore)
				}
				rows.entries["/D"] = newDirectoryEntry("/D", 101)
				server := &FilerServer{filer: newRenameTestFiler(t, st.store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
				req := raceTestCreateRequest("/D/run/rank1/f", true)
				tt.ask(req)
				resp, err := server.CreateEntry(context.Background(), req)
				if err != nil || resp.GetError() != "" {
					t.Fatalf("create: %v %s", err, resp.GetError())
				}
				if made := resp.GetMetadataEvent().GetEventNotification().GetNewEntry(); made.GetName() != "f" {
					t.Errorf("the answer is the event of %q, want that of the entry", made.GetName())
				}
				if resp.GetLogTsNs() <= resp.GetMetadataEvent().GetTsNs() {
					t.Error("the answer's log position is from before the directory was made")
				}
				if !raceTestHas(rows, "/D/run/rank1/f") {
					t.Error("the entry is not stored")
				}
				requireNoOrphans(t, rows)
			})
		}
	}
}

// The filer says so, for a mount to ask an older one to check the parents.
func TestFilerAdvertisesThatACreateChecksItsDirectory(t *testing.T) {
	resp, err := newCheckWithMasterFilerServer().GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatalf("GetFilerConfiguration: %v", err)
	}
	if !slices.Contains(resp.GetCapabilities(), filer_pb.CapabilityCreateChecksDirectory) {
		t.Fatalf("capabilities %v lack %q", resp.GetCapabilities(), filer_pb.CapabilityCreateChecksDirectory)
	}
}

// The directory is read while the entry is written, not before: the create of
// a file in a directory that is there takes no longer for it.
func TestCreateLooksForItsDirectoryWhileItWrites(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/D"] = newDirectoryEntry("/D", 101)
	server := newRaceTestServer(t, store)
	store.afterFind = func(p util.FullPath) {
		for wait := time.Now(); p == "/D" && !raceTestHas(store, "/D/a"); time.Sleep(time.Millisecond) {
			if time.Since(wait) > 5*time.Second {
				t.Error("the write waits for the directory")
				return
			}
		}
	}
	if err := createOf(server, "/D/a", true)(); err != nil {
		t.Fatalf("create: %v", err)
	}
}

// A create for a scoped token does not make a directory outside its grant.
func TestScopedCreateDoesNotMakeADeletedDirectoryOutsideItsGrant(t *testing.T) {
	for _, tt := range []struct {
		name, grant string
		makes       bool
	}{
		{"outside", "/data/proj/ws", false},
		{"inside", "/data", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := newRenameTestStore()
			server, scope := newScopeRetentionServer(t, store)
			insertScopeTestEntry(t, server, "/data", os.ModeDir|0755, 0)
			if err := scopedCreate(t, server, scope, tt.grant, raceTestCreateRequest("/data/proj/ws/x", true)); err != nil {
				t.Fatalf("create: %v", err)
			}
			if made := raceTestHas(store, "/data/proj"); made != tt.makes {
				t.Errorf("/data/proj made = %v, want %v", made, tt.makes)
			}
		})
	}
}

// Nor does the check of the grant bring it in from a remote mount.
func TestScopedCreateLeavesARemoteDirectoryOutsideItsGrant(t *testing.T) {
	server, store, _ := remoteMountServer(t, map[string]*filer_pb.RemoteEntry{
		"/m/proj/ws": {StorageName: "r1", RemoteSize: 10, RemoteMtime: 1700000000, RemoteETag: `"ws"`},
	})
	scope := newFilerGrpcScope(scopeConfig{
		signingKey: func() security.SigningKey { return security.SigningKey(scopeTestKey) },
	}, server)
	if err := scopedCreate(t, server, scope, "/data/m/proj/ws", raceTestCreateRequest("/data/m/proj/ws/x", true)); err != nil {
		t.Fatalf("create: %v", err)
	}
	if !raceTestHas(store, "/data/m/proj/ws/x") || raceTestHas(store, "/data/m/proj") {
		t.Errorf("entry stored = %v, want it; /data/m/proj made = %v", raceTestHas(store, "/data/m/proj/ws/x"), raceTestHas(store, "/data/m/proj"))
	}
}
