package filer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// peerFiler is a filer with a store of its own, which gets the changes of the
// others when a test delivers them.
type peerFiler struct {
	*Filer
	store     *stubFilerStore
	t         *testing.T
	addr      pb.ServerAddress
	logged    []*filer_pb.SubscribeMetadataResponse
	readTsNs  int64
	delivered map[*peerFiler]int
}

func newPeerFilers(t *testing.T, addrs ...pb.ServerAddress) (peers []*peerFiler) {
	for i, addr := range addrs {
		store := newStubFilerStore()
		store.deleteErrByPath = map[string]error{}
		f := newTestFiler(t, store, nil)
		f.EntryLockTable = util.NewLockTable[util.FullPath]()
		f.DirBucketsPath = "/buckets"
		f.Signature = int32(i + 1)
		f.MetaAggregator = newTestAggregator()
		f.MetaAggregator.filer, f.MetaAggregator.self = f, addr
		for _, other := range addrs {
			if other != addr {
				f.MetaAggregator.TrackPeerForTesting(other)
			}
		}
		peers = append(peers, &peerFiler{Filer: f, store: store, t: t, addr: addr, delivered: map[*peerFiler]int{}})
	}
	return peers
}

// events returns all that p has logged.
func (p *peerFiler) events() []*filer_pb.SubscribeMetadataResponse {
	p.t.Helper()
	if p.LocalMetaLogBuffer.LastTsNs.Load() == p.readTsNs {
		return p.logged
	}
	buf, _, _, err := p.LocalMetaLogBuffer.ReadFromBuffer(log_buffer.NewMessagePosition(max(p.readTsNs, 1), 0))
	if err != nil || buf == nil {
		p.t.Fatalf("read the log of %s: %v, %v", p.addr, buf, err)
	}
	for data := buf.Bytes(); len(data) > 4; {
		size := util.BytesToUint32(data[:4])
		logEntry, event := &filer_pb.LogEntry{}, &filer_pb.SubscribeMetadataResponse{}
		if err := proto.Unmarshal(data[4:4+size], logEntry); err != nil {
			p.t.Fatal(err)
		}
		data = data[4+size:]
		if logEntry.TsNs <= p.readTsNs {
			continue
		}
		if err := proto.Unmarshal(logEntry.Data, event); err != nil {
			p.t.Fatal(err)
		}
		p.logged, p.readTsNs = append(p.logged, event), logEntry.TsNs
	}
	return p.logged
}

// followOne applies the next change that from has logged, if there is one.
func (p *peerFiler) followOne(from *peerFiler) bool {
	p.t.Helper()
	events := from.events()
	next := p.delivered[from]
	if next == len(events) {
		return false
	}
	event := proto.Clone(events[next]).(*filer_pb.SubscribeMetadataResponse)
	if err := p.replay(from.addr, event, nil); err != nil {
		p.t.Fatalf("%s replays %v: %v", p.addr, event, err)
	}
	p.delivered[from]++
	return true
}

// follow applies all that from has logged.
func (p *peerFiler) follow(from *peerFiler) {
	p.t.Helper()
	for p.followOne(from) {
	}
}

// link is the log of a filer as another one reads it.
type link struct{ to, from *peerFiler }

func (l link) pending() bool { return l.to.delivered[l.from] < len(l.from.events()) }

func linksOf(peers []*peerFiler) (links []link) {
	for _, to := range peers {
		for _, from := range peers {
			if to != from {
				links = append(links, link{to, from})
			}
		}
	}
	return links
}

func pendingLinks(links []link) (pending []link) {
	for _, l := range links {
		if l.pending() {
			pending = append(pending, l)
		}
	}
	return pending
}

// followEachOther ends once nobody has logged anything new.
func followEachOther(peers ...*peerFiler) {
	links := linksOf(peers)
	for pending := pendingLinks(links); len(pending) > 0; pending = pendingLinks(links) {
		for _, l := range pending {
			l.to.follow(l.from)
		}
	}
}

func (p *peerFiler) create(entry *Entry) {
	p.t.Helper()
	if err := p.CreateEntry(context.Background(), entry, nil, false, false, nil, false, 0); err != nil {
		p.t.Fatalf("create %s on %s: %v", entry.FullPath, p.addr, err)
	}
}

func (p *peerFiler) remove(path util.FullPath) {
	p.t.Helper()
	if err := p.DeleteEntryMetaAndData(context.Background(), path, false, false, true, false, nil, time.Time{}); err != nil {
		p.t.Fatalf("delete %s on %s: %v", path, p.addr, err)
	}
}

func (p *peerFiler) stored(path util.FullPath) *Entry {
	p.t.Helper()
	entry, err := p.Store.FindEntry(context.Background(), path)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		p.t.Fatalf("find %s on %s: %v", path, p.addr, err)
	}
	return entry
}

func folderMarker(path util.FullPath) *Entry {
	return &Entry{FullPath: path, Attr: Attr{Mode: os.ModeDir | 0750, Uid: 7, Mime: s3_constants.FolderMimeType}}
}

func fileWithData(path util.FullPath) *Entry {
	return &Entry{FullPath: path, Attr: Attr{Mode: 0644, Uid: 9}, Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 1}}}
}

// A folder that is empty on one filer can already hold a file on another. The
// file stays, and every filer lists it, whichever log a third one reads first.
func TestReplayedDeleteOfEmptyFolderKeepsWhatIsInItHere(t *testing.T) {
	for _, bFirst := range []bool{true, false} {
		peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888", "filer-c:8888")
		a, b, c := peers[0], peers[1], peers[2]
		a.create(folderMarker("/buckets/bkt/day"))
		followEachOther(peers...)

		b.create(fileWithData("/buckets/bkt/day/k.versions/v1"))
		a.remove("/buckets/bkt/day")
		b.follow(a)
		if bFirst {
			c.follow(b)
		}
		c.follow(a)
		followEachOther(peers...)

		for _, p := range peers {
			if p.stored("/buckets/bkt/day/k.versions/v1") == nil || p.stored("/buckets/bkt/day/k.versions") == nil {
				t.Errorf("%s has lost the file (b first: %v)", p.addr, bFirst)
			}
			if pending := p.pendingDeletionCount(); pending != 0 {
				t.Errorf("%s deletes %d chunks (b first: %v)", p.addr, pending, bFirst)
			}
			folder := p.stored("/buckets/bkt/day")
			if folder == nil {
				t.Errorf("%s does not have the folder of the file (b first: %v)", p.addr, bFirst)
			} else if folder.Mime != "" || folder.Mode != os.ModeDir|0750 || folder.Uid != 7 {
				t.Errorf("%s has the folder %+v, want it as it was, without the marker (b first: %v)", p.addr, folder.Attr, bFirst)
			}
		}
	}
}

func TestReplayedDeleteOfEmptyFolderDeletesIt(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888")
	a, b := peers[0], peers[1]
	a.create(folderMarker("/buckets/bkt/day"))
	followEachOther(peers...)
	a.remove("/buckets/bkt/day")
	followEachOther(peers...)
	if b.stored("/buckets/bkt/day") != nil {
		t.Error("the folder stays on the peer")
	}
}

// The folder that stays is older than one that was made in its place since.
func TestFolderMadeAgainWinsOverTheOneThatStayed(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888")
	a, b := peers[0], peers[1]
	a.create(folderMarker("/buckets/bkt/day"))
	followEachOther(peers...)

	b.create(fileWithData("/buckets/bkt/day/k"))
	a.remove("/buckets/bkt/day")
	again := folderMarker("/buckets/bkt/day")
	again.Mode = os.ModeDir | 0700
	a.create(again)
	followEachOther(peers...)

	for _, p := range peers {
		if folder := p.stored("/buckets/bkt/day"); folder == nil || folder.Mime == "" || folder.Mode != os.ModeDir|0700 {
			t.Errorf("%s has the folder %+v, want the new one", p.addr, folder)
		}
		if p.stored("/buckets/bkt/day/k") == nil {
			t.Errorf("%s has lost the file", p.addr)
		}
	}
}

// The logs of two peers are read side by side: the folders can be deleted here
// before the file that was in them, which another filer had deleted earlier.
func TestFoldersKeptForAFileDeletedEarlierGo(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888", "filer-c:8888")
	a, b, c := peers[0], peers[1], peers[2]
	a.create(folderMarker("/dir"))
	a.create(folderMarker("/dir/sub"))
	a.create(fileWithData("/dir/sub/k"))
	followEachOther(peers...)

	c.remove("/dir/sub/k")
	a.follow(c)
	a.remove("/dir/sub")
	a.remove("/dir")
	b.follow(a)
	if b.stored("/dir/sub") == nil {
		t.Fatal("the folder went before the file that is in it")
	}
	followEachOther(peers...)

	for _, p := range peers {
		for _, path := range []util.FullPath{"/dir", "/dir/sub", "/dir/sub/k"} {
			if p.stored(path) != nil {
				t.Errorf("%s still has %s", p.addr, path)
			}
		}
	}
}

// An event whose replay failed between the folders is replayed again as a whole.
func TestKeptFoldersGoAfterAFailureBetweenThem(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888", "filer-c:8888")
	a, b, c := peers[0], peers[1], peers[2]
	a.create(folderMarker("/dir"))
	a.create(folderMarker("/dir/sub"))
	a.create(fileWithData("/dir/sub/k"))
	followEachOther(peers...)
	c.remove("/dir/sub/k")
	a.follow(c)
	a.remove("/dir/sub")
	a.remove("/dir")
	b.follow(a)

	b.store.deleteErrByPath["/dir"] = errors.New("the store is busy")
	events := c.events()
	deleteOfFile := events[len(events)-1]
	if err := b.replay(c.addr, deleteOfFile, nil); err == nil || b.stored("/dir/sub") != nil {
		t.Fatalf("replay: %v, folder %v, want a failure after the first folder", err, b.stored("/dir/sub"))
	}
	delete(b.store.deleteErrByPath, "/dir")
	if err := b.replay(c.addr, deleteOfFile, nil); err != nil || b.stored("/dir") != nil {
		t.Errorf("replay again: %v, folder %v", err, b.stored("/dir"))
	}
}

// A file deleted after the folder was does not take the folder with it: the
// folder was there for the file again by then.
func TestFolderKeptForAFileStaysWithoutIt(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888")
	a, b := peers[0], peers[1]
	a.create(folderMarker("/dir"))
	followEachOther(peers...)
	b.create(fileWithData("/dir/k"))
	a.remove("/dir")
	followEachOther(peers...)
	a.remove("/dir/k")
	followEachOther(peers...)
	for _, p := range peers {
		if p.stored("/dir") == nil || p.stored("/dir/k") != nil {
			t.Errorf("%s: folder %v, file %v, want only the folder", p.addr, p.stored("/dir"), p.stored("/dir/k"))
		}
	}
}

// Clients of this filer are not told of a late delete that is not applied.
func TestLateDeleteOfEmptyFolderIsNotHandedOn(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888")
	a, b := peers[0], peers[1]
	a.create(folderMarker("/dir"))
	followEachOther(peers...)
	b.create(fileWithData("/dir/k"))
	a.remove("/dir")
	events := a.events()
	err := b.replay(a.addr, events[len(events)-1], func(event *filer_pb.SubscribeMetadataResponse) (int64, error) {
		t.Errorf("handed on %v", event)
		return event.TsNs, nil
	})
	if err != nil || b.stored("/dir/k") == nil {
		t.Errorf("replay: %v, file %v", err, b.stored("/dir/k"))
	}
}

// The data of a bucket goes with its collection, so its entries go too.
func TestReplayedDeleteOfEmptyBucketTakesItsEntries(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888")
	a, b := peers[0], peers[1]
	b.create(fileWithData("/buckets/bkt/k"))
	bucket := b.stored("/buckets/bkt")
	deleted := a.newMetadataEvent(MarkedForEvent(bucket, ExtEmptyFolderDeleteKey), nil, true, false, nil, time.Now().Add(time.Second).UnixNano())
	if err := b.replay(a.addr, deleted, nil); err != nil {
		t.Fatal(err)
	}
	if b.stored("/buckets/bkt") != nil || b.stored("/buckets/bkt/k") != nil {
		t.Error("the bucket or its file stays")
	}
}

// What was deleted with the folder is not in the one that stays.
func TestFolderThatStaysIsWithoutItsObject(t *testing.T) {
	ctx := context.Background()
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888")
	a, b := peers[0], peers[1]
	lock := func(entry *Entry) *Entry {
		entry.Extended = map[string][]byte{
			s3_constants.SeaweedFSPrefixObject:    []byte("true"),
			s3_constants.ExtETagKey:               []byte("etag"),
			s3_constants.ExtAmzAclKey:             []byte("acl"),
			s3_constants.ExtObjectLockModeKey:     []byte("GOVERNANCE"),
			s3_constants.ExtRetentionUntilDateKey: []byte("1"),
			s3_constants.AmzObjectTagging + "-k":  []byte("v"),
			"xattr-user.k":                        []byte("v"),
		}
		entry.Md5, entry.WORMEnforcedAtTsNs = []byte("md5"), 1
		return entry
	}
	remote := lock(folderMarker("/buckets/bkt/remote"))
	remote.Remote, remote.FileSize = &filer_pb.RemoteEntry{StorageName: "s", RemoteSize: 5}, 5
	stored := lock(folderMarker("/buckets/bkt/stored"))
	stored.Chunks = fileWithData("").Chunks
	inline := lock(folderMarker("/buckets/bkt/inline"))
	inline.Content = []byte("data")
	linked := lock(folderMarker("/buckets/bkt/linked"))
	linked.Chunks, linked.HardLinkId, linked.HardLinkCounter = fileWithData("").Chunks, NewHardLinkId(), 1

	folders := []*Entry{remote, stored, inline, linked}
	for _, folder := range folders {
		a.create(folder)
	}
	followEachOther(peers...)
	for _, folder := range folders {
		b.create(fileWithData(folder.FullPath.Child("k")))
		a.remove(folder.FullPath)
	}
	followEachOther(peers...)

	for _, folder := range folders {
		for _, p := range peers {
			entry := p.stored(folder.FullPath)
			if entry == nil {
				t.Errorf("%s does not have %s", p.addr, folder.FullPath)
				continue
			}
			if entry.ToProtoEntry().IsDirectoryKeyObject() || entry.Remote != nil || len(entry.HardLinkId) > 0 || entry.HardLinkCounter != 0 ||
				len(entry.Md5) > 0 || entry.FileSize != 0 || entry.WORMEnforcedAtTsNs != 0 || len(entry.Extended) != 1 || entry.Extended["xattr-user.k"] == nil {
				t.Errorf("%s has %s as %+v, want only the folder", p.addr, folder.FullPath, entry)
			}
		}
	}
	if _, err := b.Store.KvGet(ctx, linked.HardLinkId); !errors.Is(err, ErrKvNotFound) {
		t.Errorf("the record of the hard link stays: %v", err)
	}
}

// Two filers keep the folder, and one drops it before the other's keep arrives.
func TestKeepThatComesAfterTheDropIsLeftOut(t *testing.T) {
	peers := newPeerFilers(t, "filer-a:8888", "filer-b:8888", "filer-c:8888", "filer-d:8888")
	a, b, c, d := peers[0], peers[1], peers[2], peers[3]
	a.create(folderMarker("/dir"))
	a.create(fileWithData("/dir/k"))
	followEachOther(peers...)
	d.remove("/dir/k")
	a.follow(d)
	a.remove("/dir")
	b.follow(a)
	c.follow(a)
	b.follow(d)
	if b.stored("/dir") != nil {
		t.Fatal("the folder stays without the file")
	}
	b.follow(c)
	if b.stored("/dir") != nil {
		t.Error("the other filer's keep made the folder again")
	}
}

// Whatever the order in which the filers read each other's logs, they end with
// the same entries.
func TestFilersAgreeOnFolderInEveryOrder(t *testing.T) {
	type names []util.FullPath
	for _, tt := range []struct {
		name   string
		filers []pb.ServerAddress
		// runs is how many orders to try: all of them if 0
		runs   int
		change func(dir util.FullPath, a, b, c *peerFiler)
		want   names
	}{
		{name: "file deleted before the folder", filers: []pb.ServerAddress{"a:1", "b:1", "c:1"},
			change: func(dir util.FullPath, a, b, c *peerFiler) {
				a.remove(dir)
			}},
		{name: "another file in the folder", filers: []pb.ServerAddress{"a:1", "b:1", "c:1"}, runs: 2000,
			change: func(dir util.FullPath, a, b, c *peerFiler) {
				b.create(fileWithData(dir.Child("new")))
				a.remove(dir)
			}, want: names{"", "/new"}},
		{name: "folder made again", filers: []pb.ServerAddress{"a:1", "b:1", "c:1"}, runs: 2000,
			change: func(dir util.FullPath, a, b, c *peerFiler) {
				a.remove(dir)
				a.create(folderMarker(dir))
			}, want: names{""}},
		{name: "two filers keep the folder", filers: []pb.ServerAddress{"a:1", "b:1", "c:1", "d:1"}, runs: 4000,
			change: func(dir util.FullPath, a, b, c *peerFiler) {
				a.remove(dir)
			}},
		{name: "two filers keep the folder, one for another file", filers: []pb.ServerAddress{"a:1", "b:1", "c:1", "d:1"}, runs: 4000,
			change: func(dir util.FullPath, a, b, c *peerFiler) {
				b.create(fileWithData(dir.Child("new")))
				a.remove(dir)
			}, want: names{"", "/new"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			peers := newPeerFilers(t, tt.filers...)
			links := linksOf(peers)
			rnd := rand.New(rand.NewPCG(1, 2))
			// choices made in this run, and how many there were each time
			var choices, options []int
			for run := 0; ; run++ {
				dir := util.FullPath(fmt.Sprintf("/dir%d", run))
				a, b, last := peers[0], peers[1], peers[len(peers)-1]
				a.create(folderMarker(dir))
				a.create(fileWithData(dir.Child("k")))
				followEachOther(peers...)
				last.remove(dir.Child("k"))
				a.follow(last)
				tt.change(dir, a, b, last)

				step := 0
				for pending := pendingLinks(links); len(pending) > 0; pending = pendingLinks(links) {
					if step > 200 {
						t.Fatalf("order %v: the filers do not come to an end", choices)
					}
					if step == len(choices) {
						choice := 0
						if tt.runs > 0 {
							choice = rnd.IntN(len(pending))
						}
						choices, options = append(choices, choice), append(options, 0)
					}
					options[step] = len(pending)
					next := pending[choices[step]]
					next.to.followOne(next.from)
					step++
				}

				for _, p := range peers {
					var got names
					for _, name := range []string{"", "/k", "/new"} {
						if p.stored(dir+util.FullPath(name)) != nil {
							got = append(got, util.FullPath(name))
						}
					}
					if !slices.Equal(got, tt.want) {
						t.Fatalf("order %v: %s has %q, want %q", choices, p.addr, got, tt.want)
					}
					if folder, first := p.stored(dir), a.stored(dir); folder != nil && (folder.CommitTsNs != first.CommitTsNs || folder.Mime != first.Mime) {
						t.Fatalf("order %v: %s has the folder %+v, %s has %+v", choices, p.addr, folder, a.addr, first)
					}
				}

				if tt.runs > 0 {
					choices, options = nil, nil
					if run+1 == tt.runs {
						return
					}
					continue
				}
				for len(choices) > 0 && choices[len(choices)-1]+1 == options[len(choices)-1] {
					choices, options = choices[:len(choices)-1], options[:len(choices)-1]
				}
				if len(choices) == 0 {
					t.Logf("%d orders", run+1)
					return
				}
				choices[len(choices)-1]++
			}
		})
	}
}
