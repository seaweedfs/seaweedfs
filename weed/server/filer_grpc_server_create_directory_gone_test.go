package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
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

// createOwner takes the creates that another filer passes on.
type createOwner struct {
	filer_pb.UnimplementedSeaweedFilerServer
	moved chan *filer_pb.CreateEntryRequest
}

func (o *createOwner) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	o.moved <- req
	return &filer_pb.CreateEntryResponse{}, nil
}

// A client that asks to skip the parents goes by the filer it asked. That one
// passes the create on to the owner of its path, or of its lock, which may be
// older, or not followed any more.
func TestCreatePassedOnToAnOlderFilerChecksItsParents(t *testing.T) {
	for _, tc := range []struct {
		name string
		peer func(ma *filer.MetaAggregator, owner pb.ServerAddress)
		skip bool
	}{
		{"an owner that looks for the directory", func(ma *filer.MetaAggregator, owner pb.ServerAddress) {
			ma.TrackPeerForTesting(owner)
			ma.NotePeerStoreForTesting(owner, true, filer_pb.CapabilityCreateChecksDirectory)
		}, true},
		{"an older owner", func(ma *filer.MetaAggregator, owner pb.ServerAddress) {
			ma.TrackPeerForTesting(owner)
			ma.NotePeerStoreForTesting(owner, true, filer_pb.CapabilityRenameNoReplace)
		}, false},
		{"an owner that is not followed", func(ma *filer.MetaAggregator, owner pb.ServerAddress) {}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _ := createRouteServer(t)
			owner := &createOwner{moved: make(chan *filer_pb.CreateEntryRequest, 1)}
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			srv := grpc.NewServer()
			filer_pb.RegisterSeaweedFilerServer(srv, owner)
			go func() { _ = srv.Serve(lis) }()
			address := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
			t.Cleanup(func() {
				srv.Stop()
				pb.InvalidateGrpcConnection(address.ToGrpcAddress())
			})
			setRing(fs, 0, []pb.ServerAddress{fs.option.Host, address})
			fs.filer.MetaAggregator = filer.NewMetaAggregator(fs.filer, fs.option.Host, fs.grpcDialOption)
			tc.peer(fs.filer.MetaAggregator, address)

			name, lock := peerOwnedName(t, fs), ""
			for i := 0; lock == ""; i++ {
				if key := fmt.Sprintf("lock-%d", i); fs.filer.Dlm.LockRing.GetPrimary(key) == address {
					lock = key
				}
			}
			for how, req := range map[string]*filer_pb.CreateEntryRequest{
				"the path's owner": {OExcl: true},
				"the lock's owner": {LockName: lock, LockToken: "token"},
			} {
				req.Directory, req.Entry, req.SkipCheckParentDirectory = "/test", &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}, true
				if resp, err := fs.CreateEntry(context.Background(), req); err != nil || resp.GetError() != "" {
					t.Fatalf("%s: resp=%v err=%v", how, resp, err)
				}
				select {
				case got := <-owner.moved:
					if !got.IsMoved || got.SkipCheckParentDirectory != tc.skip {
						t.Errorf("%s got moved=%v skip=%v, want true and %v", how, got.IsMoved, got.SkipCheckParentDirectory, tc.skip)
					}
				default:
					t.Errorf("%s did not get the create", how)
				}
			}
			r := httptest.NewRequest(http.MethodPut, "/test/"+name+"?refuseObjectLocked=true&skipCheckParentDir=true", nil)
			if _, err, _ := fs.saveMetaData(r.Context(), r, name, "", &operation.StorageOption{}, 4, nil, nil, 3, []byte("new")); err != nil {
				t.Fatalf("upload: %v", err)
			}
			if got := <-owner.moved; !got.IsMoved || got.SkipCheckParentDirectory != tc.skip {
				t.Errorf("an upload: got moved=%v skip=%v, want true and %v", got.IsMoved, got.SkipCheckParentDirectory, tc.skip)
			}
		})
	}
}

// The filer says so, and whether every filer does. A mount that cannot tell
// which of them takes its create asks for the check while one is older, and
// sends no RENAME_NOREPLACE, which that one takes for a plain rename. While
// one does not run a directory's rename again that collided with another write,
// it saves the directory's times at once: another mount may rename there.
func TestFilerAdvertisesWhatEveryFilerDoes(t *testing.T) {
	const self, peer = pb.ServerAddress("self:8888.18888"), pb.ServerAddress("peer:8888.18888")
	for _, capability := range []string{filer_pb.CapabilityCreateChecksDirectory, filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityRenameRunsAgain} {
		for _, tc := range []struct {
			name  string
			peers func(ma *filer.MetaAggregator)
			every bool
		}{
			{"the only filer", func(ma *filer.MetaAggregator) {}, true},
			{"a peer that does too", func(ma *filer.MetaAggregator) {
				ma.TrackPeerForTesting(peer)
				ma.NotePeerStoreForTesting(peer, true, capability)
			}, true},
			{"an older peer", func(ma *filer.MetaAggregator) {
				ma.TrackPeerForTesting(peer)
				ma.NotePeerStoreForTesting(peer, true, filer_pb.CapabilityAppendConditions)
			}, false},
			{"a peer not yet connected", func(ma *filer.MetaAggregator) { ma.TrackPeerForTesting(peer) }, false},
		} {
			t.Run(capability+"/"+tc.name, func(t *testing.T) {
				fs := newCheckWithMasterFilerServer()
				fs.filer.MetaAggregator = filer.NewMetaAggregator(fs.filer, self, nil)
				fs.filer.MetaAggregator.TrackPeerForTesting(self)
				tc.peers(fs.filer.MetaAggregator)
				resp, err := fs.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
				if err != nil {
					t.Fatalf("GetFilerConfiguration: %v", err)
				}
				for name, want := range map[string]bool{capability: true, filer_pb.OfEveryFiler(capability): tc.every} {
					if got := slices.Contains(resp.GetCapabilities(), name); got != want {
						t.Errorf("capabilities %v have %q: %v, want %v", resp.GetCapabilities(), name, got, want)
					}
				}
			})
		}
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

// Another filer on the same store removes or renames the directory while the entry
// is on its way to the store. It cannot see the entry yet, and has looked there for
// the last time. So the create looks for the directory once the entry is stored.
func TestCreateLooksForItsDirectoryAfterItsWriteToASharedStore(t *testing.T) {
	const file = util.FullPath("/ckpt/old/f")
	for name, take := range map[string]func(h *linkingFilers) error{
		"removed": func(h *linkingFilers) error {
			resp, err := h.fsA.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/ckpt", Name: "old"})
			if err == nil && resp.GetError() != "" {
				err = errors.New(resp.GetError())
			}
			return err
		},
		"renamed": func(h *linkingFilers) error { return h.renameOn(h.addrA, "old", "new") },
	} {
		t.Run(name, func(t *testing.T) {
			store := newRenameTestStore()
			store.putDirectory("old", 0)
			h := newLinkingFilers(t, store)
			looked := make(chan struct{})
			once := sync.OnceFunc(func() { close(looked) })
			store.afterFind = func(p util.FullPath) {
				if p == "/ckpt/old" {
					once()
				}
			}
			write := newPausePoint(file, nil)
			created := make(chan error, 1)
			go func() {
				resp, err := h.fsB.CreateEntry(context.WithValue(context.Background(), pauseKey{}, write), raceTestCreateRequest(file, true))
				if err == nil && resp.GetError() != "" {
					err = errors.New(resp.GetError())
				}
				created <- err
			}()
			<-write.reached
			select { // a look beside the write would find the directory now
			case <-looked:
			case <-time.After(100 * time.Millisecond):
			}
			if err := take(h); err != nil {
				t.Fatalf("the other filer: %v", err)
			}
			close(write.resume)
			if err := <-created; err != nil {
				t.Fatalf("create: %v", err)
			}
			if !raceTestHas(store, string(file)) {
				t.Error("the entry is not stored")
			}
			requireNoOrphans(t, store)
		})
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
