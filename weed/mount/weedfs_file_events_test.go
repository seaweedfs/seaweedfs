//go:build !freebsd

package mount

import (
	"fmt"
	"sync"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// peerWritesLink has another client store that many chunks in the hard-linked
// file by the given name, and returns the event.
func (k *lookupAnswerTest) peerWritesLink(name string, chunks int) *filer_pb.SubscribeMetadataResponse {
	k.fake.mu.Lock()
	defer k.fake.mu.Unlock()
	entry := k.fake.resolve("f")
	entry.Name, entry.HardLinkId, entry.HardLinkCounter, entry.Chunks = name, []byte("link of f"), 2, nil
	for i := 0; i < chunks; i++ {
		entry.Chunks = append(entry.Chunks, linkHandleChunk(uint64(i+1), int64(i)*100))
	}
	entry.Attributes.FileSize = uint64(chunks) * 100
	old := k.fake.resolve(name)
	stored := k.fake.store(entry)
	return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: stored.CommitTsNs, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: stored, NewParentPath: "/"}}
}

// An event that comes after an open read the entry, and before the open has a
// handle, finds none to go to: the open reads the entry again.
func TestOpenHearsAnEventThatCameBeforeItsHandle(t *testing.T) {
	newTest := func(t *testing.T) *lookupAnswerTest {
		k := newLookupAnswerTest(t)
		k.lookup()
		k.lastChange(0) // the open asks the filer
		return k
	}
	t.Run("to read", func(t *testing.T) {
		k := newTest(t)
		k.fake.answering = func() { k.hear(k.peerWrites(2)) }
		k.openLate(syscall.O_RDONLY, 200, 2)
	})
	t.Run("to write", func(t *testing.T) {
		k := newTest(t)
		k.fake.answering = func() { k.hear(k.peerWrites(2)) }
		k.openLate(syscall.O_RDWR, 200, 2)
	})
	t.Run("another event during the second read", func(t *testing.T) {
		k := newTest(t)
		k.fake.answering = func() {
			k.hear(k.peerWrites(2))
			k.fake.answering = func() { k.hear(k.peerWrites(3)) }
		}
		k.openLate(syscall.O_RDONLY, 300, 3)
	})
	t.Run("another event during every read", func(t *testing.T) {
		k := newTest(t)
		chunks := 1
		var change func()
		change = func() {
			chunks++
			k.hear(k.peerWrites(chunks))
			k.fake.answering = change
		}
		k.fake.answering = change
		k.openLate(syscall.O_RDONLY, 1100, 11)
	})
	t.Run("about another name of the file", func(t *testing.T) {
		k := newTest(t)
		k.peerWritesLink("f", 1)
		k.peerWritesLink("g", 1)
		k.fake.answering = func() { k.hear(k.peerWritesLink("g", 2)) }
		k.openLate(syscall.O_RDONLY, 200, 2)
	})
	t.Run("with the handle of an earlier open closed", func(t *testing.T) {
		k := newTest(t)
		_, earlier, _, _ := k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, k.fake.stored("f"), 1, 7)
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			if earlier != 0 {
				k.wfs.ReleaseHandle(earlier)
				earlier = 0
				k.hear(k.peerWrites(2))
			}
			return nil, nil
		}
		k.openLate(syscall.O_RDONLY, 200, 1)
	})
	t.Run("with the handle of an earlier open closed as the event came", func(t *testing.T) {
		k := newTest(t)
		_, earlier, _, _ := k.wfs.fhMap.AcquireFileHandle(k.wfs, k.inode, k.fake.stored("f"), 1, 7)
		clearSupplementaryGroupCache()
		groups := lookupSupplementaryGroupIDs
		t.Cleanup(func() { lookupSupplementaryGroupIDs = groups })
		released, resume, opened := make(chan struct{}), make(chan struct{}), make(chan struct{})
		lookupSupplementaryGroupIDs = func(uint32) ([]string, error) {
			if earlier != 0 {
				k.wfs.ReleaseHandle(earlier)
				earlier = 0
				close(released)
				<-resume
			}
			return nil, nil
		}
		var once sync.Once
		k.wfs.SetEntryChangeListener(func(meta_cache.EntryInvalidation) {
			once.Do(func() {
				go func() {
					defer close(opened)
					k.openLate(syscall.O_RDONLY, 200, 1)
				}()
				<-released
			})
		})
		k.hear(k.peerWrites(2))
		close(resume)
		<-opened
	})
	t.Run("about another file", func(t *testing.T) {
		k := newTest(t)
		name := "other"
		for i := 0; k.wfs.fileEvents.slot("/"+name) == k.wfs.fileEvents.slot("/f"); i++ {
			name = fmt.Sprint("other", i)
		}
		k.fake.answering = func() {
			k.hear(&filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 5, EventNotification: &filer_pb.EventNotification{
				NewEntry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: 43}}, NewParentPath: "/"}})
		}
		k.openLate(syscall.O_RDONLY, 100, 1)
	})
}
