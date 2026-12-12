package mount

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type subscription struct {
	token   string
	sinceNs int64
}

// tokenSubscriberFiler reports every subscription it receives. The first one
// is sent event, then every subscription stays open until the mount ends it.
type tokenSubscriberFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	event      atomic.Pointer[filer_pb.SubscribeMetadataResponse]
	subscribed chan subscription
}

func (s *tokenSubscriberFiler) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	s.subscribed <- subscription{token: joinAuthorization(md), sinceNs: req.SinceNs}
	if event := s.event.Swap(nil); event != nil {
		if err := stream.Send(event); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func randomFilerKey(t *testing.T) security.SigningKey {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return security.SigningKey(hex.EncodeToString(b))
}

func nextSubscription(t *testing.T, subscribed <-chan subscription) subscription {
	t.Helper()
	select {
	case s := <-subscribed:
		return s
	case <-time.After(10 * time.Second):
		t.Fatal("no subscription arrived")
		return subscription{}
	}
}

// kernelNotifies records the inodes passed to kernelInodeNotify.
type kernelNotifies struct {
	mu     sync.Mutex
	inodes []uint64
}

func recordKernelNotifies(t *testing.T) *kernelNotifies {
	t.Helper()
	n := &kernelNotifies{}
	old := kernelInodeNotify
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, _, _ int64) fuse.Status {
		n.mu.Lock()
		n.inodes = append(n.inodes, inode)
		n.mu.Unlock()
		return fuse.OK
	}
	t.Cleanup(func() { kernelInodeNotify = old })
	return n
}

func (n *kernelNotifies) since(mark int) []uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]uint64(nil), n.inodes[mark:]...)
}

func (n *kernelNotifies) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.inodes)
}

// A replaced token ends the subscription and the follow resubscribes with it
// from the last applied event. Cached listings stay while the new grant covers
// the old one, and are read again when it may not, both the mount's own and
// those the kernel keeps for the directories it holds.
func TestMetadataSubscriptionResubscribesWithReplacedToken(t *testing.T) {
	oldInterval := filerTokenPollInterval
	filerTokenPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { filerTokenPollInterval = oldInterval })

	key := randomFilerKey(t)
	scoped := func(id string, prefixes ...string) security.EncodedJwt {
		return security.GenJwtForFilerScope(key, time.Hour, id, prefixes, nil)
	}
	tests := []struct {
		name     string
		next     security.EncodedJwt
		wantKeep bool
	}{
		{name: "renewed, same grant", next: scoped("renewed", "/"), wantKeep: true},
		{name: "broader grant", next: security.GenJwtForFilerAdmin(key, 3600), wantKeep: true},
		{name: "narrowed grant", next: scoped("narrowed", "/dir/sub"), wantKeep: false},
		{name: "undecodable", next: "opaque-token", wantKeep: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wfs, _ := newMetaSubscriberMount(t)
			notifies := recordKernelNotifies(t)
			wfs.fuseServer = &fuse.Server{}
			event := createdEvent("a")
			fake := &tokenSubscriberFiler{subscribed: make(chan subscription, 4)}
			fake.event.Store(event)
			wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
			path := filepath.Join(t.TempDir(), "token")
			first := scoped("first", "/")
			writeMountTokenFile(t, path, string(first))
			wfs.option.FilerTokenSource = security.FilerTokenFile(path)

			root, dir := util.FullPath("/"), util.FullPath("/dir")
			wfs.inodeToPath.MarkChildrenCached(root)
			dirInode := wfs.inodeToPath.Lookup(dir, time.Now().Unix(), true, false, 0, false)
			wfs.inodeToPath.MarkChildrenCached(dir)
			rootInode, _ := wfs.inodeToPath.GetInode(root)

			follower := &meta_cache.MetadataFollower{
				PathPrefixToWatch: "/etc/seaweedfs/",
				ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
			}
			wfs.followMetadataUpdates(time.Unix(0, 1), follower)
			t.Cleanup(func() {
				wfs.stopMetadataFollow()
				wfs.metaCache.Shutdown()
			})

			if got := nextSubscription(t, fake.subscribed); got.token != "Bearer "+string(first) || got.sinceNs != 1 {
				t.Fatalf("first subscription = %+v", got)
			}
			deadline := time.Now().Add(10 * time.Second)
			for {
				if entry, _, _ := wfs.metaCache.FindEntry(context.Background(), dir.Child("a")); entry != nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the event was never applied")
				}
				time.Sleep(10 * time.Millisecond)
			}

			mark := notifies.count()
			writeMountTokenFile(t, path, string(tt.next))
			got := nextSubscription(t, fake.subscribed)
			if got.token != "Bearer "+string(tt.next) {
				t.Fatal("resubscription did not present the replaced token")
			}
			if got.sinceNs != event.TsNs {
				t.Fatalf("resubscribed from %d, want the applied event's %d", got.sinceNs, event.TsNs)
			}
			if kept := wfs.inodeToPath.IsChildrenCached(dir); kept != tt.wantKeep {
				t.Fatalf("cached listing kept = %v, want %v", kept, tt.wantKeep)
			}
			notified := notifies.since(mark)
			if tt.wantKeep {
				if len(notified) != 0 {
					t.Fatalf("kernel listings dropped for inodes %v, want none", notified)
				}
			} else if !slices.Contains(notified, rootInode) || !slices.Contains(notified, dirInode) {
				t.Fatalf("kernel listings dropped for inodes %v, want root %d and dir %d", notified, rootInode, dirInode)
			}
			select {
			case extra := <-fake.subscribed:
				t.Fatalf("unexpected further subscription %+v", extra)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

// An unchanged token file never ends an open subscription.
func TestMetadataSubscriptionKeepsStreamWhileTokenUnchanged(t *testing.T) {
	oldInterval := filerTokenPollInterval
	filerTokenPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { filerTokenPollInterval = oldInterval })

	wfs, _ := newMetaSubscriberMount(t)
	fake := &tokenSubscriberFiler{subscribed: make(chan subscription, 4)}
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "steady-token")
	wfs.option.FilerTokenSource = security.FilerTokenFile(path)
	follower := &meta_cache.MetadataFollower{
		PathPrefixToWatch: "/etc/seaweedfs/",
		ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
	}
	wfs.followMetadataUpdates(time.Now(), follower)
	t.Cleanup(func() {
		wfs.stopMetadataFollow()
		wfs.metaCache.Shutdown()
	})

	if got := nextSubscription(t, fake.subscribed); got.token != "Bearer steady-token" {
		t.Fatalf("subscription token = %q", got.token)
	}
	// Rewriting the same token is not a replacement.
	writeMountTokenFile(t, path, "steady-token")
	select {
	case extra := <-fake.subscribed:
		t.Fatalf("subscription reopened without a token change: %+v", extra)
	case <-time.After(300 * time.Millisecond):
	}
}
