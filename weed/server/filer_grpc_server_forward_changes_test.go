package weed_server

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/peer"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Two filers that each keep their own store: a create that goes to the other one
// builds on a mkdir, a delete or a rename that only the first one has so far.
func TestForwardedCreateWaitsForTheChangesItBuildsOn(t *testing.T) {
	ctx := context.Background()
	c := newTwoFilers(t, func(fs *FilerServer) {
		store := newRenameTestStore()
		store.entries["/"] = newDirectoryEntry("/", 1)
		fs.filer.Store = filer.NewFilerStoreWrapper(store)
	})
	ring := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, time.Minute, ring)
	setRing(c.fsB, time.Minute, ring)
	ma := filer.NewMetaAggregator(c.fsB.filer, c.addrB, c.dial)
	c.fsB.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrA)
	ma.NotePeerStoreForTesting(c.addrA, false)

	// ownedByB returns a file in dir that A sends to B.
	ownedByB := func(dir string) util.FullPath {
		for i := range 1000 {
			p := util.FullPath(fmt.Sprintf("%s/f%d", dir, i))
			if c.fsA.filer.Dlm.LockRing.WriteOwner(entryRouteKey(p)) == c.addrB {
				return p
			}
		}
		t.Fatal("no path that B owns")
		return ""
	}
	insert := func(fs *FilerServer, entry *filer.Entry) {
		require.NoError(t, fs.filer.Store.InsertEntry(ctx, entry))
	}
	file := func(p util.FullPath) *filer.Entry {
		return &filer.Entry{FullPath: p, Attr: filer.Attr{Mode: 0o444, Inode: 7, Mtime: time.Now(), Crtime: time.Now()}}
	}
	create := func(p util.FullPath) {
		dir, name := p.DirAndName()
		resp, err := c.fsA.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: dir, OExcl: true,
			Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0o444}}})
		require.NoError(t, err)
		require.Empty(t, resp.Error)
	}

	// the directory arrives at B after the create of a file in it
	insert(c.fsA, newDirectoryEntry("/made", 2))
	madeByB := make(chan bool)
	go func() {
		time.Sleep(200 * time.Millisecond)
		_, err := c.fsB.filer.FindEntry(ctx, "/made")
		madeByB <- err == nil
		_ = c.fsB.filer.Store.InsertEntry(ctx, newDirectoryEntry("/made", 2))
	}()
	created := make(chan struct{})
	go func() { defer close(created); create(ownedByB("/made")) }()
	require.False(t, <-madeByB, "the owner made the directory again, with the mode of the file")
	<-created

	// so does the delete of a file whose name is used again
	for name, again := range map[string]func(p util.FullPath){
		"create": create,
		"link": func(p util.FullPath) {
			source := ownedByB("")
			insert(c.fsA, file(source))
			insert(c.fsB, file(source))
			dir, name := p.DirAndName()
			resp, err := c.fsA.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: "/", OldName: source.Name(), NewDirectory: dir, NewName: name, Inode: 7})
			require.NoError(t, err)
			require.Empty(t, resp.GetCreated().GetError())
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := "/" + name
			insert(c.fsA, newDirectoryEntry(dir, 3))
			insert(c.fsB, newDirectoryEntry(dir, 3))
			p := ownedByB(dir)
			insert(c.fsB, file(p))
			time.AfterFunc(200*time.Millisecond, func() { _ = c.fsB.filer.Store.DeleteEntry(ctx, p) })
			again(p)
		})
	}
}

func TestForwardedCreateChecksBeforeAndAfterTheWait(t *testing.T) {
	ctx := context.Background()
	c := newTwoFilers(t)
	setRing(c.fsB, time.Nanosecond, []pb.ServerAddress{c.addrA, c.addrB})
	ma := filer.NewMetaAggregator(c.fsB.filer, c.addrB, c.dial)
	c.fsB.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrA)
	ma.NotePeerStoreForTesting(c.addrA, false)

	t.Run("an expired entry stays for the create that holds the path", func(t *testing.T) {
		expired := &filer.Entry{FullPath: "/expired", Attr: filer.Attr{Mode: 0o644, TtlSec: 1, Crtime: time.Now().Add(-time.Hour)}}
		require.NoError(t, c.fsB.filer.Store.InsertEntry(ctx, expired))
		require.True(t, c.fsB.lacksEntry(ctx, expired.FullPath))
		_, err := c.fsB.filer.Store.FindEntry(ctx, expired.FullPath)
		require.NoError(t, err)
	})
	t.Run("the key gets another owner during the wait", func(t *testing.T) {
		key, looks := "", 0
		for i := 0; key == "" || c.fsB.writeOwner(key) != ""; i++ {
			key = entryRouteKey(util.FullPath(fmt.Sprintf("/moves-%d", i)))
		}
		fromA := peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}})
		err := c.fsB.awaitForwarderEvents(fromA, key, func() bool {
			if looks++; looks == 2 {
				c.fsB.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA}, 2)
				time.Sleep(time.Millisecond)
			}
			return looks < 2
		})
		require.True(t, filer_pb.IsNotWriteOwner(err), "got %v", err)
	})
}
