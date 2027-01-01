package mount

import (
	"context"
	"encoding/base64"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// flushesPeriodically does what a mount does every -metadataFlushSeconds, once what the
// program has written is uploaded.
func (p *appender) flushesPeriodically() {
	p.t.Helper()
	if err := p.handle().dirtyPages.FlushData(); err != nil {
		p.t.Fatal(err)
	}
	if err := p.flushFileMetadata(p.handle()); err != nil {
		p.t.Fatalf("the periodic flush: %v", err)
	}
}

// mustStore checks what is stored.
func (p *appender) mustStore(want string) {
	p.t.Helper()
	if got, err := p.file.content(); err != nil || got != want {
		p.t.Fatalf("the file holds %d bytes (%v), want %d: %s", len(got), err, len(want), firstDifference(got, want))
	}
}

// named returns the chunks that the file has.
func (s *sharedFile) named(t *testing.T) (ids []string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	plain, manifests, err := s.resolve(s.entry.Chunks)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range append(plain, manifests...) {
		ids = append(ids, filer_pb.FileIdOf(c))
	}
	return ids
}

// keeps checks that none of the chunks ids is deleted: others may be reading them.
func (s *sharedFile) keeps(t *testing.T, ids []string) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		if _, found := s.blobs[id]; !found {
			t.Errorf("the chunk %s of another client is deleted", id)
		}
	}
}

// withAndWithoutMerge runs test for mounts with -concurrentWriteMerge and for others.
func withAndWithoutMerge(t *testing.T, name string, test func(t *testing.T, merge bool)) {
	t.Run(name, func(t *testing.T) { test(t, false) })
	t.Run(name+", merging", func(t *testing.T) { test(t, true) })
}

// Programs on several machines fetch one small file into a directory that they share. Each
// makes it, writes it at once, and closes it. The file has the bytes once, the chunks of the
// first stay, and those that are not needed are deleted.
func TestFileFetchedTwice(t *testing.T) {
	file, setting := fetched(9000), `{"do_lower_case": false}`
	other := fetched(9001)[1:]
	lastDiffers := file[:8999] + string([]byte{file[8999] ^ 1})
	for _, tt := range []struct {
		name      string
		peer, own string
		cut       int
		digests   bool
		want      string
	}{
		{"whole", file, file, 0, false, file},
		{"whole, in the same chunks", file, file, 1024, true, file},
		{"whole, in other chunks", file, file, 1000, true, file},
		{"a single setting", setting, setting, 0, true, setting},
		{"the least", file[:minSameFile], file[:minSameFile], 0, false, file[:minSameFile]},
		{"less than that", file[:minSameFile-1], file[:minSameFile-1], 0, true, file[:minSameFile-1] + file[:minSameFile-1]},
		{"a word", "done\n", "done\n", 0, true, "done\ndone\n"},
		{"the other has less", file[:100], file, 0, false, file},
		{"the other has less by a part of a chunk", file[:8100], file, 1024, true, file},
		{"the other has more", file, file[:100], 0, false, file},
		{"the other has more, in the same chunks", file, file[:2048], 1024, true, file},
		{"another file", other, file, 1024, true, other + file},
		{"another file from its second chunk on", file[:1024] + other, file, 1024, true, file[:1024] + other + file},
		{"another file in its last byte", lastDiffers, file, 0, false, lastDiffers + file},
		{"they only begin alike", file[:200] + "other", file[:300], 0, false, file[:200] + "other" + file[:300]},
	} {
		for i := range 4 {
			folded, last := i&1 > 0, i&2 > 0
			withAndWithoutMerge(t, fmt.Sprintf("%s, folded %v, written last %v", tt.name, folded, last), func(t *testing.T, merge bool) {
				s := newSharedFile(t)
				m := s.mount(t)
				m.option.ConcurrentWriteMerge = merge
				p := m.mustOpen()
				if !last {
					p.writes(tt.own)
				}
				if folded {
					s.foldAt = 1
				}
				s.put(t, 0, tt.peer, tt.cut, tt.digests)
				s.foldAt = 0
				theirs := s.named(t)
				if last {
					p.writes(tt.own)
				}
				p.mustFsync()
				p.wants(tt.want)
				s.keeps(t, theirs)
				// The filer does not look into manifests for what hides a chunk.
				if left := s.orphans(); len(left) > 0 && !folded {
					t.Errorf("the chunks %v are left", left)
				}
				if left := p.handle().unusedChunks; len(left) > 0 {
					t.Errorf("the chunks %v are still to be deleted", left)
				}
				if code := p.close(); code != fuse.OK {
					t.Errorf("close = %v", code)
				}
			})
		}
	}
}

// Programs on several machines append the same bytes to one file, after some that it had
// before. As long as those are few, they can be lines that say the same.
func TestSameBytesAppendedTwice(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(30000)
	// openedAgain has the program closed and opened between two flushes.
	openedAgain := func(open func(p *appender)) func(s *sharedFile, p *appender) string {
		return func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:7000], 0, false)
			p.mustFsync()
			open(p)
			p.writes(file[7000:12000])
			p.mustFsync()
			s.put(p.t, start+12000, file[12000:20000], 0, false)
			p.writes(file[12000:18000])
			p.mustFsync()
			return first + file[:20000]
		}
	}
	for _, tt := range []struct {
		name string
		do   func(s *sharedFile, p *appender) (want string)
	}{
		{"a line", func(s *sharedFile, p *appender) string {
			p.writes("epoch 1 is through\n")
			s.put(p.t, start, "epoch 1 is through\n", 0, true)
			p.mustFsync()
			return first + "epoch 1 is through\nepoch 1 is through\n"
		}},
		{"a part", func(s *sharedFile, p *appender) string {
			p.writes(file[:minSamePart])
			s.put(p.t, start, file[:minSamePart], 0, false)
			p.mustFsync()
			return first + file[:minSamePart]
		}},
		{"less than a part", func(s *sharedFile, p *appender) string {
			p.writes(file[:minSamePart-1])
			s.put(p.t, start, file[:minSamePart-1], 0, false)
			p.mustFsync()
			return first + file[:minSamePart-1] + file[:minSamePart-1]
		}},
		{"less than a part is there", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:minSamePart-1], 0, false)
			p.mustFsync()
			return first + file[:minSamePart-1] + file[:5000]
		}},
		{"what comes after a part, however short", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:7000], 0, false)
			p.mustFsync()
			p.writes(file[5000:5010])
			p.mustFsync()
			p.wants(first + file[:7000])
			p.writes(file[5010:7001])
			p.mustFsync()
			return first + file[:7001]
		}},
		{"the one that began is passed", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			p.mustFsync()
			s.put(p.t, start, file[:20000], 0, false)
			p.writes(file[5000:10000])
			p.mustFsync()
			p.writes(file[10000:25000])
			p.mustFsync()
			return first + file[:25000]
		}},
		{"passed, and the mount hears of it before the next write", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			p.mustFsync()
			s.put(p.t, start, file[:20000], 0, false)
			p.hears(0)
			p.writes(file[5000:10000])
			p.writes(file[10000:21000])
			p.mustFsync()
			return first + file[:21000]
		}},
		{"passed, and the mount hears of it before the next flush", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			p.mustFsync()
			p.writes(file[5000:10000])
			s.put(p.t, start, file[:20000], 0, false)
			p.hears(0)
			p.mustFsync()
			return first + file[:20000]
		}},
		{"passed between two writes, and the kernel learns of it", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			p.mustFsync()
			p.writes(file[5000:7000])
			s.put(p.t, start, file[:20000], 0, false)
			p.hears(0)
			p.stat()
			p.writes(file[7000:10000])
			p.mustFsync()
			return first + file[:20000]
		}},
		{"passed, and once more", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:7000], 0, false)
			p.mustFsync()
			p.writes(file[5000:12000])
			p.mustFsync()
			p.writes(file[12000:12500])
			p.mustFsync() // nobody else is there
			p.writes(file[12500:13000])
			s.put(p.t, start+12500, file[12500:13000], 0, false)
			p.mustFsync()
			return first + file[:13000]
		}},
		{"after a line of each", func(s *sharedFile, p *appender) string {
			s.put(p.t, start, "peer\n", 0, false)
			p.writes("own\n")
			p.mustFsync()
			p.writes(file[:5000])
			s.put(p.t, start+9, file[:5000], 0, false)
			p.mustFsync()
			return first + "peer\nown\n" + file[:5000]
		}},
		{"opened again, the file ends elsewhere", openedAgain(func(p *appender) {
			p.close()
			*p = *p.mustOpen()
		})},
		{"opened by another program as well", openedAgain(func(p *appender) { *p = *p.mustOpen() })},
		{"opened to make it, and it is there", openedAgain(func(p *appender) {
			again, code := p.create(syscall.O_APPEND)
			if code != fuse.OK {
				p.t.Fatalf("create = %v", code)
			}
			*p = *again
		})},
		{"others go on with something else", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:5000], 0, false)
			p.mustFsync()
			p.writes("own\n")
			s.put(p.t, start+5000, "peer\n", 0, false)
			p.mustFsync()
			p.writes("own again\n")
			p.mustFsync()
			return first + file[:5000] + "peer\nown\nown again\n"
		}},
		{"once something else, always", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[1:5001], 0, false)
			p.mustFsync()
			p.writes(file[:5000])
			s.put(p.t, start+10000, file[:5000], 0, false)
			p.mustFsync()
			return first + file[1:5001] + file[:5000] + file[:5000] + file[:5000]
		}},
		{"the same, and then something else", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:5000], 0, false)
			p.mustFsync()
			p.writes(file[5000:10000])
			s.put(p.t, start+5000, file[:5000], 0, false)
			p.mustFsync()
			p.writes("a line\n")
			s.put(p.t, start+15000, "a line\n", 0, false)
			p.mustFsync()
			return first + file[:5000] + file[:5000] + file[5000:10000] + "a line\na line\n"
		}},
		{"until it is opened again", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[1:5001], 0, false)
			p.mustFsync()
			*p = *p.mustOpen()
			p.writes(file[:5000])
			s.put(p.t, start+10000, file[:5000], 0, false)
			p.mustFsync()
			return first + file[1:5001] + file[:5000] + file[:5000]
		}},
		{"a hole in what others have", func(s *sharedFile, p *appender) string {
			p.writes(file[:10000])
			s.put(p.t, start, file[:2000], 0, false)
			s.put(p.t, start+4000, file[4000:12000], 0, false)
			p.mustFsync()
			return first + file[:2000] + strings.Repeat("\x00", 2000) + file[4000:12000] + file[:10000]
		}},
		{"others only have a size there", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.change(p.t, func(e *filer_pb.Entry) { e.Attributes.FileSize = uint64(start + 9000) })
			p.mustFsync()
			return first + strings.Repeat("\x00", 9000) + file[:5000]
		}},
		{"the same, and then only a size", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:5000], 0, false)
			p.mustFsync()
			p.writes(file[5000:10000])
			s.change(p.t, func(e *filer_pb.Entry) { e.Attributes.FileSize = uint64(start + 12000) })
			p.mustFsync()
			return first + file[:5000] + strings.Repeat("\x00", 7000) + file[5000:10000]
		}},
		{"the same, and then a hole", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:5000], 0, false)
			p.mustFsync()
			p.writes(file[5000:10000])
			s.put(p.t, start+7000, file[7000:12000], 0, false)
			p.mustFsync()
			return first + file[:5000] + strings.Repeat("\x00", 2000) + file[7000:12000] + file[5000:10000]
		}},
		{"cut since", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:7000], 0, false)
			p.mustFsync()
			s.change(p.t, func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
			p.hears(0)
			p.stat()
			p.writes(file[:6000])
			s.put(p.t, 0, file[:8000], 0, false)
			p.mustFsync()
			return file[:8000]
		}},
		{"made longer since", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:5000], 0, false)
			p.mustFsync()
			p.resize(20000)
			p.stat()
			p.writes("own\n")
			p.mustFsync()
			return first + file[:5000] + strings.Repeat("\x00", 20000-start-5000) + "own\n"
		}},
		{"with a mode set in between", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:20000], 0, false)
			p.chmod(0o600)
			p.mustFsync()
			if mode := s.entry.Attributes.FileMode & 0o777; mode != 0o600 {
				p.t.Errorf("the mode is %o", mode)
			}
			p.writes(file[5000:10000])
			p.mustFsync()
			return first + file[:20000]
		}},
		{"with a mode that another client sets", func(s *sharedFile, p *appender) string {
			p.writes(file[:5000])
			s.put(p.t, start, file[:20000], 0, false)
			p.mustFsync()
			s.change(p.t, func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
			p.writes(file[5000:25000])
			p.mustFsync()
			if mode := s.entry.Attributes.FileMode & 0o777; mode != 0o600 {
				p.t.Errorf("the mode is %o", mode)
			}
			return first + file[:25000]
		}},
	} {
		withAndWithoutMerge(t, tt.name, func(t *testing.T, merge bool) {
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			p := m.mustOpen()
			p.wants(tt.do(s, p))
			if left := s.orphans(); len(left) > 0 {
				t.Errorf("the chunks %v are left", left)
			}
		})
	}
}

func (p *appender) resize(size uint64) {
	p.t.Helper()
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: p.request(), Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: p.fh, Size: size}}
	if code := p.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		p.t.Fatalf("truncate = %v", code)
	}
}

func (p *appender) chmod(mode uint32) {
	p.t.Helper()
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: p.request(), Valid: fuse.FATTR_MODE | fuse.FATTR_FH, Fh: p.fh, Mode: syscall.S_IFREG | mode}}
	if code := p.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		p.t.Fatalf("chmod = %v", code)
	}
}

// Others have appended since the program last did, and the mount has heard of it, but its
// kernel has not: it hands over the next append with the old end of the file. The periodic
// flush leaves the bytes where the handle has them.
func TestPeriodicFlushOfAppends(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(30000)
	for _, tt := range []struct {
		name                    string
		before, peer, own, want string
	}{
		{"a line", "", "peer\n", "own\n", "peer\nown\n"},
		{"the same", file[:5000], file[:20000], file[5000:10000], file[:20000]},
		{"the same, and more", file[:5000], file[:20000], file[5000:25000], file[:25000]},
		{"something else", file[:5000], file[:5000] + file[:5000], file[5000:10000], file[:5000] + file[:5000] + file[5000:10000]},
	} {
		withAndWithoutMerge(t, tt.name, func(t *testing.T, merge bool) {
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			p := m.mustOpen()
			if tt.before != "" {
				p.writes(tt.before)
				p.mustFsync()
			}
			s.put(t, start, tt.peer, 0, false)
			p.hears(0)
			creates, lookups, reads := s.count("create"), s.count("lookup"), s.count("read")
			p.writes(tt.own)
			p.flushesPeriodically()
			if len(tt.own) < minSamePart && s.count("read") != reads {
				t.Error("a line was compared")
			}
			if got, err := s.content(); err != nil || got != first+tt.want {
				t.Fatalf("after the periodic flush (%v) the file holds %d bytes: %s", err, len(got), firstDifference(got, first+tt.want))
			}
			if creates, lookups = s.count("create")-creates, s.count("lookup")-lookups; creates != 1 || lookups != 0 {
				t.Errorf("%d creates and %d lookups, want one create", creates, lookups)
			}
			if left := s.orphans(); len(left) > 0 || len(p.handle().unusedChunks) > 0 {
				t.Errorf("the chunks %v are left, and %v to be deleted", left, p.handle().unusedChunks)
			}
			p.mustFsync()
			p.wants(first + tt.want)
			if left := s.orphans(); len(left) > 0 {
				t.Errorf("the chunks %v are left", left)
			}
		})
	}
}

// Two that fetch one file flush by turns, neither closes it. Each goes on from what the other
// has stored by then, whether its mount has heard of that or not: a chunk that no entry names
// for long is taken for an orphan by volume.fsck.
func TestPeriodicFlushesByTurns(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(40000)
	for _, hears := range []bool{true, false} {
		withAndWithoutMerge(t, fmt.Sprintf("hears %v", hears), func(t *testing.T, merge bool) {
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			p := m.mustOpen()
			p.writes(file[:5000])
			s.put(t, start, file[:6000], 0, false)
			p.hears(0)
			p.flushesPeriodically() // what it has is behind the other's
			for at, stored := 5000, 6000; at < 35000; at, stored = at+10000, at+5000 {
				p.writes(file[at : at+5000])
				s.put(t, start+stored, file[stored:at+4000], 1500, false)
				if hears {
					p.hears(0)
				}
				creates, lookups := s.count("create"), s.count("lookup")
				p.flushesPeriodically()
				if got, err := s.content(); err != nil || got != first+file[:at+5000] {
					t.Fatalf("after the flush at %d (%v) the file holds %d bytes: %s", at, err, len(got), firstDifference(got, first+file[:at+5000]))
				}
				if creates, lookups = s.count("create")-creates, s.count("lookup")-lookups; creates > 2 || lookups > 2 {
					t.Errorf("%d creates and %d lookups", creates, lookups)
				}
				p.writes(file[at+5000 : at+10000])
			}
			p.mustFsync()
			p.wants(first + file[:35000])
			if left := s.orphans(); len(left) > 0 {
				t.Errorf("the chunks %v are left", left)
			}
		})
	}
}

// Two machines log to one file. A periodic flush of one of them that finds the other's lines
// behind what it had published goes over none of them: the filer puts its own behind them. That
// they are not the same is found once.
func TestPeriodicFlushOfALog(t *testing.T) {
	const first = "first\n"
	logged := func(who string, round, size int) string {
		return strings.Repeat(fmt.Sprintf("%s %d\n", who, round), size)[:size-1] + "\n"
	}
	for _, tt := range []struct {
		name string
		size int
		asks int // the lookups of the first flush that is refused
	}{
		{"lines", 50, 1},
		{"blocks", 5000, 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			p := m.mustOpen()
			want := first
			for round := range 3 {
				theirs, ours := logged("peer", round, tt.size), logged("own", round, tt.size)
				s.put(t, len(want), theirs, 0, false)
				p.writes(ours)
				want += theirs + ours
				if err := p.handle().dirtyPages.FlushData(); err != nil {
					t.Fatal(err)
				}
				creates, lookups := s.count("create"), s.count("lookup")
				if err := m.flushFileMetadata(p.handle()); err != nil {
					t.Fatal(err)
				}
				creates, lookups = s.count("create")-creates, s.count("lookup")-lookups
				if got, err := s.content(); err != nil || got != want {
					t.Fatalf("round %d (%v): %s", round, err, firstDifference(got, want))
				}
				if round == 0 && lookups != tt.asks || round > 0 && (creates != 1 || lookups != 1) {
					t.Errorf("round %d: %d creates and %d lookups", round, creates, lookups)
				}
			}
			p.mustFsync()
			p.wants(want)
			if left := s.orphans(); len(left) > 0 {
				t.Errorf("the chunks %v are left", left)
			}
		})
	}
}

// What a refused periodic flush finds is not always something that was appended.
func TestPeriodicFlushFindsTheFileChanged(t *testing.T) {
	const before = "what was there\n"
	file := fetched(5000)
	for _, tt := range []struct {
		name   string
		change func(s *sharedFile, e *filer_pb.Entry)
		want   string
		fails  bool
	}{
		{"folded", func(s *sharedFile, e *filer_pb.Entry) { e.Chunks = []*filer_pb.FileChunk{s.fold(e.Chunks)} }, before + file, false},
		{"another mode", func(s *sharedFile, e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }, before + file, false},
		{"inline", func(s *sharedFile, e *filer_pb.Entry) { e.Content, e.Chunks = []byte(strings.ToUpper(before)), nil }, strings.ToUpper(before), true},
		{"cut", func(s *sharedFile, e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 }, "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newSharedFile(t)
			s.put(t, 0, before, 4, true)
			m := s.mount(t)
			p := m.mustOpen()
			p.writes(file)
			if err := p.handle().dirtyPages.FlushData(); err != nil {
				t.Fatal(err)
			}
			s.change(t, func(e *filer_pb.Entry) { tt.change(s, e) })
			creates := s.count("create")
			if err := m.flushFileMetadata(p.handle()); (err != nil) != tt.fails {
				t.Errorf("the periodic flush: %v", err)
			}
			if got, err := s.content(); err != nil || got != tt.want {
				t.Errorf("after it (%v) the file holds %d bytes: %s", err, len(got), firstDifference(got, tt.want))
			}
			if creates = s.count("create") - creates; creates > 2 {
				t.Errorf("%d creates", creates)
			}
			if !tt.fails {
				p.mustFsync()
				p.wants(tt.want)
			}
		})
	}
}

// The filer has stored what the program appended, and then fails before it has the mode that
// was set meanwhile. Nothing is left to compare: with -concurrentWriteMerge, what others append
// comes to the handle, and the next periodic flush gives the mode to what they have made of
// the file.
func TestPeriodicFlushOfAMode(t *testing.T) {
	const first = "first\n"
	file := fetched(5000)
	for _, hears := range []bool{true, false} {
		t.Run(fmt.Sprintf("hears %v", hears), func(t *testing.T) {
			quickFlushRetries(t)
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = true
			p := m.mustOpen()
			p.writes(file)
			p.chmod(0o600)
			s.hook = func(call string, through bool) error {
				if call == "create" {
					return status.Error(codes.DataLoss, "the store is not there")
				}
				return nil
			}
			if code, fh := p.fsync(), p.handle(); code != fuse.EIO || !fh.dirtyMetadata.Load() || fh.dirtyContent {
				t.Fatalf("fsync = %v, and left to publish are the attributes %v and the content %v", code, fh.dirtyMetadata.Load(), fh.dirtyContent)
			}
			s.hook = nil
			s.put(t, len(first+file), "peer\n", 0, false)
			if hears {
				p.hears(0)
				if got, code := p.reads(); code != fuse.OK || got != first+file+"peer\n" {
					t.Errorf("a program here finds %d bytes (%v): %s", len(got), code, firstDifference(got, first+file+"peer\n"))
				}
			}
			p.flushesPeriodically()
			p.mustStore(first + file + "peer\n")
			if mode := s.entry.Attributes.FileMode & 0o777; mode != 0o600 {
				t.Errorf("the mode is %o", mode)
			}
		})
	}
}

// A mount with -concurrentWriteMerge lays what a program writes over what others have stored
// since, if it does not append to the file: one with a second name. That stays as it is.
func TestPeriodicFlushOfAFileWithASecondName(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(20000)
	s := newSharedFile(t)
	s.put(t, 0, first, 0, true)
	s.change(t, func(e *filer_pb.Entry) { e.HardLinkId, e.HardLinkCounter = []byte("link"), 2 })
	m := s.mount(t)
	m.option.ConcurrentWriteMerge = true
	p := m.mustOpen()
	p.writes(file[:5000])
	s.put(t, start, file, 0, false)
	p.flushesPeriodically()
	p.mustStore(first + file)
}

// A periodic flush that the filer does not answer is not sent again before the next one.
func TestPeriodicFlushIsSentOnce(t *testing.T) {
	s := newSharedFile(t)
	s.put(t, 0, "first\n", 0, true)
	m := s.mount(t)
	p := m.mustOpen()
	p.writes(fetched(5000))
	if err := p.handle().dirtyPages.FlushData(); err != nil {
		t.Fatal(err)
	}
	s.hook = func(call string, through bool) error {
		if call == "create" {
			return status.Error(codes.DataLoss, "the disk is gone")
		}
		return nil
	}
	creates := s.count("create")
	if err := m.flushFileMetadata(p.handle()); err == nil {
		t.Fatal("the periodic flush succeeded")
	}
	if creates = s.count("create") - creates; creates != 1 {
		t.Errorf("%d creates, want one", creates)
	}
	s.hook = nil
	p.mustFsync()
	p.wants("first\n" + fetched(5000))
}

// A flush whose bytes others have stored as well lays its own behind theirs in time, so that
// the filer deletes none of their chunks, which others may be reading. Those that are not
// needed are the next ones to be deleted, unless the file names them, or may have named them:
// then they are the filer's.
func TestAppendsLaidOverOthers(t *testing.T) {
	chunk := func(key uint64, offset, end int64, tsNs int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: needle.NewFileId(3, key, 7).String(), Offset: offset, Size: uint64(end - offset), ModifiedTsNs: tsNs}
	}
	ids := func(chunks []*filer_pb.FileChunk) (ids []string) {
		for _, c := range chunks {
			ids = append(ids, fmt.Sprintf("%s at %d of %d", filer_pb.FileIdOf(c), c.Offset, c.ModifiedTsNs))
		}
		return ids
	}
	for name, tt := range map[string]struct {
		mtime, ctime         int64 // of what the program has
		to                   int64
		chmod                bool
		wantMtime, wantCtime int64
	}{
		"written last":               {mtime: 200, ctime: 300, to: 400, wantMtime: 200, wantCtime: 300},
		"written before":             {mtime: 50, ctime: 60, to: 400, wantMtime: 100, wantCtime: 150},
		"all that it has is there":   {mtime: 200, ctime: 300, to: 300, wantMtime: 100, wantCtime: 150},
		"less than what others have": {mtime: 200, ctime: 300, to: 290, wantMtime: 100, wantCtime: 150},
		"with another mode":          {mtime: 200, ctime: 300, to: 290, chmod: true, wantMtime: 100, wantCtime: 300},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSharedFile(t)
			s.put(t, 0, "first\n", 0, true)
			p := s.mount(t).mustOpen()
			dropped := make(chan uint64, 4)
			notify := kernelInodeNotify
			kernelInodeNotify = func(_ *fuse.Server, inode uint64, off, length int64) fuse.Status {
				if off == 0 && length <= 0 { // all of them
					dropped <- inode
				}
				return fuse.OK
			}
			t.Cleanup(func() { kernelInodeNotify = notify })
			p.fuseServer = &fuse.Server{}

			fh := p.handle()
			base := fh.baseEntry.Load()
			folded, longer := chunk(900, 100, 300, 90), chunk(104, 250, tt.to, 74)
			folded.IsChunkManifest = true
			appends := []*filer_pb.FileChunk{chunk(101, 6, 50, 71), chunk(102, 50, 150, 72), chunk(103, 150, 250, 73), longer}
			fh.noteFailedFlush(nil, appends[2:3], nil)
			fh.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = append(e.Chunks, appends...)
				e.Attributes.Mtime, e.Attributes.Ctime, e.Attributes.FileMode = tt.mtime, tt.ctime, syscall.S_IFREG|0o600
			})
			mode := uint32(0o644)
			if tt.chmod {
				fh.pendingAttrs, mode = fuse.FATTR_MODE, 0o600
			}
			fh.pendingAppend, fh.appendKept, fh.stream.elsewhere = true, &keptAppend{}, true
			stored := proto.Clone(base).(*filer_pb.Entry)
			stored.Chunks = append(stored.Chunks, chunk(101, 6, 50, 10), chunk(201, 50, 100, 50), folded)
			stored.Attributes = &filer_pb.FuseAttributes{Inode: sharedFileInode, FileMode: syscall.S_IFREG | 0o644, FileSize: 300, Mtime: 100, Ctime: 150, Mime: "text/plain", Md5: []byte("of 300")}
			theirs := []*filer_pb.FileChunk{chunk(101, 6, 50, 10), chunk(201, 50, 100, 50), chunk(202, 100, 300, 5)}
			own := proto.Clone(fh.GetEntry().Entry).(*filer_pb.Entry)

			p.overlayAppends(fh, base, stored, entryVersion{tsNs: 1 << 62, signature: 8}, own, chunksFrom(appends, 0), theirs)

			entry, want, unused := fh.GetEntry().Entry, stored.Chunks, []*filer_pb.FileChunk{chunk(102, 50, 150, 4)}
			if longer.ModifiedTsNs = 4; tt.to > 300 {
				want = append(want[:len(want):len(want)], longer)
			} else {
				unused = append(unused, longer)
			}
			if got, want := ids(entry.Chunks), ids(want); !slices.Equal(got, want) {
				t.Errorf("the handle has the chunks %v, want %v", got, want)
			}
			if got, want := ids(fh.unusedChunks), ids(unused); !slices.Equal(got, want) {
				t.Errorf("not needed are the chunks %v, want %v", got, want)
			}
			a := entry.Attributes
			if a.FileSize != uint64(max(tt.to, 300)) || (a.Md5 == nil) != (tt.to > 300) || a.Mtime != tt.wantMtime || a.Ctime != tt.wantCtime || a.FileMode != syscall.S_IFREG|mode {
				t.Errorf("the attributes are %v", a)
			}
			if fh.baseEntry.Load() != stored || fh.contentType != "text/plain" || fh.entryVersionTsNs.Load() != 1<<62 || fh.entryVersionSignature.Load() != 8 {
				t.Errorf("the handle goes on from %v at %d, a %q", fh.baseEntry.Load(), fh.entryVersionTsNs.Load(), fh.contentType)
			}
			if fh.pendingAppend || fh.appendKept != nil || fh.stream.elsewhere {
				t.Errorf("an append is left: %v %v %+v", fh.pendingAppend, fh.appendKept, fh.stream)
			}
			select { // the kernel may have the page at the end of it with zeros where others have more
			case <-dropped:
			case <-time.After(5 * time.Second):
				t.Error("the kernel keeps its pages")
			}
			waitUntil(t, "the last notification", func() bool {
				fh.formerEnd.mu.Lock()
				defer fh.formerEnd.mu.Unlock()
				return len(fh.formerEnd.pages) == 0
			})
		})
	}
}

// A flush that laid the handle's appends over the same bytes of others was refused, since others
// have appended meanwhile. If its next round finds that it has to go behind them, what it
// publishes from there on is laid over nothing.
func TestRoundThatAppendsAfterOneThatLaidOver(t *testing.T) {
	s := newSharedFile(t)
	s.put(t, 0, "first\n", 0, true)
	p := s.mount(t).mustOpen()
	p.writes("mine\n")
	publication := &contentPublication{overlaid: true, refused: true}
	handled, err := p.flushAppendToFiler(context.Background(), p.handle(), "/dir", "file", &commitBudget{left: 3 * time.Second}, publication)
	if !handled || err != nil || publication.overlaid || publication.refused {
		t.Errorf("the append is through: %v (%v), laid over: %v, refused: %v", handled, err, publication.overlaid, publication.refused)
	}
	p.mustStore("first\nmine\n")
}

// A flush that lays the handle's appends over the same bytes of others adds to their file. It
// does not take it over for its user, if it is root's, nor put its chunks into fewer ones, as
// it does with a file of its own that has many.
func TestOthersFileStaysTheirs(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(20000)
	s := newSharedFile(t)
	s.put(t, 0, first, 0, true)
	p := s.mount(t).mustOpen()
	p.writes(file)
	for at := 0; at < 5000; at += 1000 {
		s.put(t, start+at, file[at:at+10000], 0, false)
	}
	theirs := s.named(t)
	in := &fuse.FsyncIn{InHeader: p.request(), Fh: p.fh}
	in.Uid, in.Gid = 1000, 1000
	if code := p.Fsync(nil, in); code != fuse.OK {
		t.Fatalf("fsync = %v", code)
	}
	p.wants(first + file)
	s.keeps(t, theirs)
	if a := s.entry.Attributes; a.Uid != 0 || a.Gid != 0 {
		t.Errorf("the file belongs to %d:%d", a.Uid, a.Gid)
	}
}

// The filer deletes a chunk that is hidden in what a flush stores. Each goes below the longest
// run of chunks which the filer can see to hide it, if it is not longer than that.
func TestUnusedChunksAreHidden(t *testing.T) {
	chunk := func(key uint64, offset, size, tsNs int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: needle.NewFileId(3, key, 7).String(), Offset: offset, Size: uint64(size), ModifiedTsNs: tsNs}
	}
	folded := chunk(1, 0, 10000, 90)
	folded.IsChunkManifest = true
	stored := []*filer_pb.FileChunk{folded, chunk(2, 10000, 1000, 40), chunk(3, 11000, 1000, 50), chunk(4, 13000, 1500, 30), chunk(5, 14500, 100, 20)}
	fh := &FileHandle{}
	if got := fh.hideUnused(stored); got != nil {
		t.Errorf("hidden is %v, of nothing", got)
	}
	fh.unusedChunks = []*filer_pb.FileChunk{chunk(6, 12000, 500, 60), chunk(7, 12500, 2000, 61), chunk(8, 14500, 2001, 62)}
	got := fh.hideUnused(stored)
	if want := []*filer_pb.FileChunk{chunk(6, 10000, 500, 39), chunk(7, 10000, 2000, 39)}; !slices.EqualFunc(got, want, func(a, b *filer_pb.FileChunk) bool { return proto.Equal(a, b) }) {
		t.Errorf("hidden are %v, want %v", got, want)
	}
	if fh.unusedChunks[0].Offset != 12000 {
		t.Error("the handle's own chunk is moved")
	}
}

// Others store more while a flush compares what they had with its own. It goes on from what
// they have by then, however often, and ends in an error only if it cannot tell.
func TestOthersStoreMoreMeanwhile(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(30000)
	for _, tt := range []struct {
		name string
		// meanwhile runs after the nth look of the flush at the file
		meanwhile func(s *sharedFile, t *testing.T, n int)
		want      string // "" for an error
		looks     int    // at the file, by the flush
	}{
		{"some more each time", func(s *sharedFile, t *testing.T, n int) {
			if n <= 7 {
				s.put(t, start+4000+n*1000, file[4000+n*1000:5000+n*1000], 0, false)
			}
		}, first + file[:12000], 8},
		{"until nothing is left to add", func(s *sharedFile, t *testing.T, n int) {
			if n <= 3 {
				s.put(t, start+n*5000, file[n*5000:n*5000+5000], 0, false)
			}
		}, first + file[:20000], 4},
		{"something else", func(s *sharedFile, t *testing.T, n int) {
			if n == 1 {
				s.put(t, start+5000, "peer\n", 0, false)
			}
		}, first + file[:5000] + "peer\n" + file[:12000], 2},
		{"something else after all of it", func(s *sharedFile, t *testing.T, n int) {
			switch n {
			case 1:
				s.put(t, start+5000, file[5000:12000], 0, false)
			case 2:
				s.put(t, start+12000, "peer\n", 0, false)
			}
		}, first + file[:12000] + "peer\n", 3},
		{"a mode", func(s *sharedFile, t *testing.T, n int) {
			if n == 1 {
				s.change(t, func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
			}
		}, first + file[:12000], 2},
		{"cut", func(s *sharedFile, t *testing.T, n int) {
			if n == 1 {
				s.change(t, func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
			}
		}, file[:12000], 1},
		{"deleted", func(s *sharedFile, t *testing.T, n int) {
			if n == 1 {
				s.remove()
			}
		}, "", 2},
		{"deleted after all of it", func(s *sharedFile, t *testing.T, n int) {
			switch n {
			case 1:
				s.put(t, start+5000, file[5000:12000], 0, false)
			case 2:
				s.remove()
			}
		}, "", 3},
		{"replaced", func(s *sharedFile, t *testing.T, n int) {
			if n == 1 {
				s.change(t, func(e *filer_pb.Entry) { e.Attributes.Inode++ })
			}
		}, "", 2},
		{"a second name", func(s *sharedFile, t *testing.T, n int) { // whose content the filer keeps elsewhere
			if n == 1 {
				s.change(t, func(e *filer_pb.Entry) { e.HardLinkId, e.HardLinkCounter = []byte("link"), 2 })
			}
		}, first + file[:5000] + file[:12000], 2},
	} {
		withAndWithoutMerge(t, tt.name, func(t *testing.T, merge bool) {
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			m.option.ChunkSizeLimit = 1 << 16 // what is found to be something else goes behind it in whole chunks
			p := m.mustOpen()
			p.writes(file[:12000])
			s.put(t, start, file[:5000], 0, false)
			looks := 0
			s.hook = func(call string, through bool) error {
				if call == "lookup" && through {
					looks++
					tt.meanwhile(s, t, looks)
				}
				return nil
			}
			code := p.fsync()
			s.hook = nil
			if looks != tt.looks {
				t.Errorf("%d looks at the file, want %d", looks, tt.looks)
			}
			if tt.want != "" {
				if code != fuse.OK {
					t.Fatalf("fsync = %v", code)
				}
				p.wants(tt.want)
				if left := s.orphans(); len(left) > 0 {
					t.Errorf("the chunks %v are left", left)
				}
				return
			}
			if held, _ := p.reads(); code != fuse.EIO || !p.handle().dirtyMetadata.Load() || held != first+file[:12000] {
				t.Errorf("fsync = %v, and a program here finds %d bytes: %s", code, len(held), firstDifference(held, first+file[:12000]))
			}
		})
	}
}

// A program that is alone with its file has no more requests than before: one append for each
// flush. A filer that finds the file elsewhere than the mount does would refuse them, but for
// lines, which are not compared.
func TestAppendsThatNothingIsComparedFor(t *testing.T) {
	file := fetched(50000)
	// counts returns how often what has come in since the last call of it.
	counts := func(s *sharedFile) string {
		s.mu.Lock()
		defer s.mu.Unlock()
		defer clear(s.calls)
		return fmt.Sprintf("%d creates, %d appends, %d refused, %d lookups, %d reads",
			s.calls["create"], s.calls["append"], s.calls["refused append"], s.calls["lookup"], s.calls["read"])
	}
	t.Run("a program alone", func(t *testing.T) {
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		counts(s)
		for at := 0; at < len(file); at += 5000 {
			p.writes(file[at : at+5000])
			p.mustFsync()
			if offset := s.lastAppend; at > 0 && (offset.ExpectedOffset == nil || offset.GetExpectedOffset() != uint64(at)) {
				t.Errorf("the append at %d names %v", at, offset.ExpectedOffset)
			}
			if want := (appendStream{to: uint64(at + 5000), waiting: 5000}); p.stream() != want {
				t.Errorf("the stream is %+v after %d bytes, want %+v", p.stream(), at+5000, want)
			}
		}
		if got, want := counts(s), "1 creates, 9 appends, 0 refused, 0 lookups, 0 reads"; got != want {
			t.Errorf("%s, want %s", got, want)
		}
		p.wants(file)
	})
	t.Run("lines of several", func(t *testing.T) {
		s := newSharedFile(t)
		s.put(t, 0, "first\n", 0, true)
		want := "first\n"
		var programs []*appender
		for range 3 {
			programs = append(programs, s.mount(t).mustOpen())
		}
		counts(s)
		for i := range 20 {
			for n, p := range programs {
				line := fmt.Sprintf("line %d of %d\n", i, n)
				p.writes(line)
				p.mustFsync()
				if s.lastAppend.ExpectedOffset != nil {
					t.Error("an offset is named for a line")
				}
				want += line
			}
		}
		if got, want := counts(s), "0 creates, 60 appends, 0 refused, 0 lookups, 0 reads"; got != want {
			t.Errorf("%s, want %s", got, want)
		}
		for _, p := range programs {
			p.hears(0)
			p.wants(want)
		}
	})
	t.Run("blocks of several", func(t *testing.T) { // compared once for each open
		s := newSharedFile(t)
		s.put(t, 0, "first\n", 0, true)
		want := "first\n"
		programs := []*appender{s.mount(t).mustOpen(), s.mount(t).mustOpen()}
		counts(s)
		for i := range 10 {
			for n, p := range programs {
				block := fmt.Sprintf("block %d of %d", i, n) + file[:5000]
				p.writes(block)
				p.mustFsync()
				want += block
			}
		}
		if got, want := counts(s), "0 creates, 22 appends, 2 refused, 2 lookups, "; !strings.HasPrefix(got, want) {
			t.Errorf("%s, want %s", got, want)
		}
		programs[1].wants(want)
	})
}

// An append is sent whose answer is lost, or which is lost itself, and others go on
// meanwhile. The bytes are stored once, if it is not sent as a new one before that is known.
func TestFetchedBytesInDoubt(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(30000)
	lost := status.Error(codes.Unavailable, "connection reset by peer")
	for _, tt := range []struct {
		name string
		// stored: the filer has stored the append, only its answer is lost
		stored    bool
		meanwhile func(s *sharedFile, t *testing.T)
		want      string
	}{
		{"nobody else there", false, func(*sharedFile, *testing.T) {}, file[:12000]},
		{"stored, nobody else there", true, func(*sharedFile, *testing.T) {}, file[:12000]},
		{"others store the same", false, func(s *sharedFile, t *testing.T) { s.put(t, start, file[:7000], 1024, true) }, file[:12000]},
		{"others store the same, and more", false, func(s *sharedFile, t *testing.T) { s.put(t, start, file[:20000], 1024, true) }, file[:20000]},
		{"stored, and others go on", true, func(s *sharedFile, t *testing.T) { s.put(t, start+6000, file[6000:20000], 1024, true) }, file[:20000]},
		{"others store something else", false, func(s *sharedFile, t *testing.T) { s.put(t, start, "peer\n"+file[:5000], 0, false) }, "peer\n" + file[:5000] + file[:12000]},
		{"stored, and others go on with something else", true, func(s *sharedFile, t *testing.T) { s.put(t, start+6000, "peer\n", 0, false) }, file[:6000] + "peer\n" + file[6000:12000]},
	} {
		for _, flushes := range []int{1, 2} { // the first one fails, if all its sends are lost
			for _, heard := range []bool{false, true} {
				withAndWithoutMerge(t, fmt.Sprintf("%s, %d flushes, heard %v", tt.name, flushes, heard), func(t *testing.T, merge bool) {
					quickFlushRetries(t)
					s := newSharedFile(t)
					s.put(t, 0, first, 0, true)
					m := s.mount(t)
					m.option.ConcurrentWriteMerge = merge
					p := m.mustOpen()
					p.writes(file[:6000])
					losses := 1
					if flushes > 1 {
						losses = appendResendAttempts
					}
					sends := 0
					s.hook = func(call string, through bool) error {
						if call != "append" || through != tt.stored && sends == 0 {
							return nil
						}
						if sends++; sends > losses {
							return nil
						}
						if sends == 1 {
							tt.meanwhile(s, t)
						}
						return lost
					}
					if code := p.fsync(); (code == fuse.OK) != (flushes == 1) {
						t.Fatalf("the first fsync = %v", code)
					}
					if heard {
						p.hears(0)
						p.stat()
					}
					p.writes(file[6000:12000])
					p.mustFsync()
					p.wants(first + tt.want)
					if left := s.orphans(); len(left) > 0 {
						t.Errorf("the chunks %v are left", left)
					}
				})
			}
		}
	}
}

// An append is in doubt until the next close or fsync. A periodic flush compares nothing until
// then. If it stores what the append was about, the next one is another one: others may have
// gone on from there with the same.
func TestPeriodicFlushDuringADoubt(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(12000)
	inDoubt := func(t *testing.T) (*sharedFile, *appender) {
		quickFlushRetries(t)
		s := newSharedFile(t)
		s.put(t, 0, first, 0, true)
		p := s.mount(t).mustOpen()
		p.writes(file[:6000])
		s.hook = func(call string, through bool) error {
			if call == "append" {
				return status.Error(codes.Unavailable, "connection reset by peer")
			}
			return nil
		}
		if code := p.fsync(); code == fuse.OK {
			t.Fatal("the fsync without an answer succeeded")
		}
		s.hook = nil
		return s, p
	}
	t.Run("others have the same", func(t *testing.T) {
		s, p := inDoubt(t)
		s.put(t, start, file[:10000], 1024, true)
		if err := p.flushFileMetadata(p.handle()); err == nil || p.handle().appendKept == nil {
			t.Errorf("the periodic flush: %v, and the handle keeps %v", err, p.handle().appendKept)
		}
		p.mustStore(first + file[:10000])
		p.writes(file[6000:])
		p.mustFsync()
		p.wants(first + file)
	})
	t.Run("nobody else has", func(t *testing.T) {
		s, p := inDoubt(t)
		p.flushesPeriodically()
		p.mustStore(first + file[:6000])
		s.put(t, start+6000, file[6000:11000], 1024, true)
		p.writes(file[6000:])
		p.mustFsync()
		p.wants(first + file)
	})
}

// A mount goes on with the file that another client has made before it, and its append gets no
// answer. Its periodic flush leaves what the other has stored, as do the flushes after it.
func TestPeriodicFlushAfterJoiningAFile(t *testing.T) {
	quickFlushRetries(t)
	const theirs, own, more = "a line of theirs\n", "one of ours\n", "and another\n"
	for call, stored := range map[string]bool{"lost": false, "answer lost": true} {
		t.Run(call, func(t *testing.T) {
			s := newSharedFile(t)
			p := s.mount(t).mustOpen()
			p.writes(own)
			s.put(t, 0, theirs, 0, true)
			s.hook = func(call string, through bool) error {
				if call == "append" && through == stored {
					return status.Error(codes.Unavailable, "connection reset by peer")
				}
				return nil
			}
			if code := p.fsync(); code != fuse.EIO || p.handle().appendKept == nil {
				t.Fatalf("fsync without an answer = %v, and the handle keeps %v", code, p.handle().appendKept)
			}
			s.hook = nil
			p.writes(more)
			p.flushesPeriodically()
			p.mustStore(theirs + own + more)
			p.mustFsync()
			p.wants(theirs + own + more)
		})
	}
}

// A periodic flush stores a record, and its answer is lost. The fsync after it finds the record
// stored, and cannot look at the file. The next periodic flush leaves the record there.
func TestPeriodicFlushOfAnAppendThatIsNotSettled(t *testing.T) {
	quickFlushRetries(t)
	const first, own, more = "first\n", "a line\n", "and another\n"
	s := newSharedFile(t)
	s.put(t, 0, first, 0, true)
	p := s.mount(t).mustOpen()
	p.writes(own)
	if err := p.handle().dirtyPages.FlushData(); err != nil {
		t.Fatal(err)
	}
	s.hook = func(call string, through bool) error {
		if call == "create" && through || call == "lookup" && s.count("append") > 0 {
			return status.Error(codes.DataLoss, "the answer is lost")
		}
		return nil
	}
	if err := p.flushFileMetadata(p.handle()); err == nil {
		t.Fatal("the periodic flush is a success without an answer")
	}
	p.mustStore(first + own)
	if code := p.fsync(); code != fuse.EIO || !p.handle().appendUnsettled {
		t.Fatalf("fsync = %v, unsettled %v", code, p.handle().appendUnsettled)
	}
	s.hook = nil
	p.flushesPeriodically()
	p.mustStore(first + own)
	p.writes(more)
	p.mustFsync()
	p.wants(first + own + more)
}

// A periodic flush leaves in memory what fills no chunk yet, unless it has to compare it.
func TestPeriodicFlushWithBytesInMemory(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(12000)
	begin := func(t *testing.T) (*sharedFile, *appender) {
		s := newSharedFile(t)
		s.put(t, 0, first, 0, true)
		m := s.mount(t)
		m.option.ChunkSizeLimit = 1 << 16
		return s, m.mustOpen()
	}
	t.Run("a program alone", func(t *testing.T) {
		_, p := begin(t)
		p.writes(file[:5000])
		if err := p.flushFileMetadata(p.handle()); err != nil {
			t.Errorf("the periodic flush: %v", err)
		}
		p.mustStore(first)
	})
	t.Run("others have the same", func(t *testing.T) {
		s, p := begin(t)
		p.writes(file[:5000])
		p.flushesPeriodically()
		s.put(t, start+5000, file[5000:10000], 0, false)
		p.writes(file[5000:7000])
		if err := p.handle().dirtyPages.FlushData(); err != nil {
			t.Fatal(err)
		}
		p.writes(file[7000:])
		if err := p.flushFileMetadata(p.handle()); err != nil {
			t.Errorf("the periodic flush: %v", err)
		}
		p.mustStore(first + file)
	})
}

// The file is cut while the handle's bytes are laid over the same ones of others. Of those the
// handle has left chunks out, which are cut with theirs. The others go to the end of the file,
// and leave no hole before them.
func TestFileIsCutUnderTheSameBytes(t *testing.T) {
	const first, start, chunk = "first\n", len("first\n"), 1024
	file := fetched(12000)
	s := newSharedFile(t)
	s.put(t, 0, first, 0, true)
	p := s.mount(t).mustOpen()
	p.writes(file)
	s.put(t, start, file[:5000], 0, false)
	cut := false
	s.hook = func(call string, through bool) error {
		if call == "create" && !cut {
			cut = true
			s.change(t, func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
		}
		return nil
	}
	p.mustFsync()
	p.wants(file[4*chunk-start:])
}

// An append is refused, and the file cannot be looked up. The next flush finds what others have
// stored, whether or not a send of that append was lost before.
func TestRefusedAppendWithoutALook(t *testing.T) {
	file := fetched(30000)
	for _, first := range []error{nil, status.Error(codes.Unavailable, "connection reset by peer")} { // of the first send
		withAndWithoutMerge(t, fmt.Sprintf("after %v", first), func(t *testing.T, merge bool) {
			quickFlushRetries(t)
			s := newSharedFile(t)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			p := m.mustOpen()
			p.writes(file[:5000])
			p.mustFsync()
			p.writes(file[5000:10000])
			sends := 0
			s.hook = func(call string, through bool) error {
				switch {
				case call == "lookup":
					return status.Error(codes.DataLoss, "the store is not there")
				case call == "append" && !through:
					if sends++; sends == 1 {
						s.put(t, 5000, file[5000:20000], 0, false)
						return first
					}
				}
				return nil
			}
			if code := p.fsync(); code != fuse.EIO {
				t.Fatalf("fsync = %v without a look at the file", code)
			}
			s.hook = nil
			p.mustFsync()
			p.wants(file[:20000])
			if left := s.orphans(); len(left) > 0 {
				t.Errorf("the chunks %v are left", left)
			}
		})
	}
}

// A filer that goes on refusing appends at an offset gets one without it in the end.
func TestAppendThatIsAlwaysRefused(t *testing.T) {
	file := fetched(10000)
	s := newSharedFile(t)
	p := s.mount(t).mustOpen()
	p.writes(file[:5000])
	p.mustFsync()
	p.writes(file[5000:])
	s.hook = func(call string, through bool) error {
		if call == "append" && s.lastAppend.ExpectedOffset != nil {
			return status.Error(codes.OutOfRange, "the file ends elsewhere")
		}
		return nil
	}
	p.mustFsync()
	p.wants(file)
	if sends := s.count("append"); sends != maxFlushMoves+1 {
		t.Errorf("%d appends, want %d with an offset and one without", sends, maxFlushMoves)
	}
}

// The chunks that others make superfluous are deleted by the next flush if this one fails, be
// there anything new to publish or not. The handle has gone on to the file it was shown.
func TestUnusedChunksOfAFailedFlush(t *testing.T) {
	const first, start, chunk = "first\n", len("first\n"), 1024
	file := fetched(30000)
	for name, c := range map[string]struct {
		own, theirs int // bytes of the file before the flush that fails
		then        int // and what the handle has written in the end
	}{
		"nothing more":                     {own: 5000, theirs: 20000, then: 5000},
		"more, as theirs":                  {own: 5000, theirs: 20000, then: 8000},
		"more than theirs":                 {own: 5000, theirs: 20000, then: 25000},
		"theirs end within a chunk":        {own: 25000, theirs: 20000, then: 25000},
		"theirs end where a chunk begins":  {own: 25000, theirs: 20*chunk - start, then: 25000},
		"and the handle writes on":         {own: 25000, theirs: 20*chunk - start, then: 30000},
		"theirs end where the handle does": {own: 20000, theirs: 20000, then: 25000},
	} {
		withAndWithoutMerge(t, name, func(t *testing.T, merge bool) {
			quickFlushRetries(t)
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			p := m.mustOpen()
			p.writes(file[:c.own])
			s.put(t, start, file[:c.theirs], 0, false)
			s.hook = func(call string, through bool) error {
				if call == "create" && !through {
					return status.Error(codes.DataLoss, "the store is not there")
				}
				return nil
			}
			if code := p.fsync(); code != fuse.EIO {
				t.Fatalf("fsync = %v", code)
			}
			if at := p.handle().entryVersionTsNs.Load(); at != s.tsNs {
				t.Errorf("the handle is at %d, the file that it goes on from at %d", at, s.tsNs)
			}
			s.hook = nil
			if c.then > c.own {
				p.writes(file[c.own:c.then])
			}
			p.mustFsync()
			p.wants(first + file[:max(int64(c.theirs), int64(c.then))])
			if left := s.orphans(); len(left) > 0 {
				t.Errorf("the chunks %v are left", left)
			}
		})
	}
}

// Others had all that the program has appended when a flush failed, and the file is another
// one when the next comes. The program has nothing to add to it, and what it has appended does
// not come back.
func TestFileChangesAfterAFailedFlush(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(20000)
	for name, now := range map[string]string{"shorter": "short\n", "longer": strings.Repeat("-", 30000)} {
		withAndWithoutMerge(t, name, func(t *testing.T, merge bool) {
			quickFlushRetries(t)
			s := newSharedFile(t)
			s.put(t, 0, first, 0, true)
			m := s.mount(t)
			m.option.ConcurrentWriteMerge = merge
			p := m.mustOpen()
			p.writes(file[:5000])
			s.put(t, start, file, 0, false)
			s.hook = func(call string, through bool) error {
				if call == "create" {
					return status.Error(codes.DataLoss, "the store is not there")
				}
				return nil
			}
			if code := p.fsync(); code != fuse.EIO {
				t.Fatalf("fsync = %v", code)
			}
			s.hook = nil
			s.change(t, func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
			s.put(t, 0, now, 0, false)
			p.mustFsync()
			p.wants(now)
		})
	}
}

// What others do to the file comes to a handle with a line that is not published yet, if
// changes are merged. It stays away from one with bytes that others may have as well: the
// flush compares them.
func TestEventForAnUnpublishedAppend(t *testing.T) {
	for data, chunks := range map[string]int{"line\n": 2, fetched(5000): 1} {
		s := newSharedFile(t)
		s.put(t, 0, "first\n", 0, true)
		m := s.mount(t)
		m.option.ConcurrentWriteMerge = true
		p := m.mustOpen()
		p.writes(data)
		s.put(t, len("first\n"), "peer\n", 0, false)
		p.hears(0)
		if base := p.handle().baseEntry.Load(); len(base.Chunks) != chunks {
			t.Errorf("with %d bytes the handle goes on from %d chunks, want %d", len(data), len(base.Chunks), chunks)
		}
	}
}

// Only a program that opens the file with O_APPEND begins to append anew.
func TestOpenWithoutAppend(t *testing.T) {
	s := newSharedFile(t)
	s.put(t, 0, "first\n", 0, true)
	p := s.mount(t).mustOpen()
	p.writes("line\n")
	for _, flags := range []uint32{syscall.O_RDONLY, syscall.O_RDWR, syscall.O_WRONLY | syscall.O_APPEND} {
		out := &fuse.OpenOut{}
		if code := p.Open(nil, &fuse.OpenIn{InHeader: p.request(), Flags: flags}, out); code != fuse.OK {
			t.Fatalf("open with %#x: %v", flags, code)
		}
		if got, want := p.handle().openedToAppend.Load(), flags&syscall.O_APPEND != 0; got != want {
			t.Errorf("opened with %#x: begins to append %v, want %v", flags, got, want)
		}
		p.Release(nil, &fuse.ReleaseIn{InHeader: p.request(), Fh: out.Fh})
	}
}

// Where the program has what it appended last, and whether it would tell anything that others
// have the same bytes there.
func TestAppendStreamBegins(t *testing.T) {
	for _, tt := range []struct {
		stream appendStream
		n, at  uint64
		tells  bool
	}{
		{appendStream{to: 100}, 100, 0, true},
		{appendStream{to: minSameFile}, minSameFile, 0, true},
		{appendStream{to: minSameFile - 1}, minSameFile - 1, 0, false},
		{appendStream{to: 101}, 100, 1, false},
		{appendStream{to: 5000}, minSamePart, 5000 - minSamePart, true},
		{appendStream{to: 5000}, minSamePart - 1, 5001 - minSamePart, false},
		{appendStream{to: 5000, same: true}, 1, 4999, true},
		{appendStream{to: 5000, apart: true}, 4999, 1, false},
		{appendStream{to: 5000, apart: true}, 5000, 0, false},
		{appendStream{to: 5000, same: true}, 5001, 0, false}, // of another program, before this one
		{appendStream{}, 5000, 0, false},
	} {
		if at, tells := tt.stream.begins(tt.n); at != tt.at || tells != tt.tells {
			t.Errorf("the last %d bytes of %+v begin at %d and tell %v, want %d and %v", tt.n, tt.stream, at, tells, tt.at, tt.tells)
		}
	}
}

// What an append of ten bytes does to what is known of the program's place.
func TestAppendStreamNotes(t *testing.T) {
	for _, tt := range []struct {
		name          string
		stream        appendStream
		opened, clean bool
		from, at      uint64 // where the kernel and the handle's entry have it
		end           uint64 // where that entry ended
		want          appendStream
	}{
		{"behind the last one", appendStream{to: 100, same: true, waiting: 5}, false, false, 100, 100, 100, appendStream{to: 110, same: true, waiting: 15}},
		{"behind what others have stored", appendStream{to: 100, waiting: 5}, false, false, 200, 200, 200, appendStream{to: 110, waiting: 15, elsewhere: true}},
		{"once all is published", appendStream{to: 100, apart: true, waiting: 5, elsewhere: true}, false, true, 100, 100, 100, appendStream{to: 110, apart: true, waiting: 10}},
		{"after an open", appendStream{to: 100, same: true, waiting: 5}, true, false, 200, 200, 200, appendStream{to: 210, waiting: 15}},
		{"after an open, as a log", appendStream{to: 100, apart: true}, true, false, 100, 100, 100, appendStream{to: 110, waiting: 10}},
		{"after an open that knows of no others", appendStream{to: 50}, true, false, 100, 200, 200, appendStream{to: 110, waiting: 10, elsewhere: true}},
		{"from a place not known", appendStream{}, false, false, 100, 100, 100, appendStream{to: 110, waiting: 10}},
		{"to a file that was cut", appendStream{to: 100, same: true}, false, false, 50, 50, 50, appendStream{to: 60, waiting: 10}},
	} {
		fh := &FileHandle{stream: tt.stream, dirtyContent: !tt.clean}
		fh.openedToAppend.Store(tt.opened)
		if fh.noteAppend(tt.from, tt.at, 10, tt.end); fh.stream != tt.want || fh.openedToAppend.Load() {
			t.Errorf("%s: %+v, want %+v", tt.name, fh.stream, tt.want)
		}
	}
}

// Where the program has the end of an append is known from its last chunk, or from the
// filer's answer. Without both, others may have appended behind it.
func TestAppendStreamPublished(t *testing.T) {
	chunk := func(id string, offset int64, size uint64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: id, Offset: offset, Size: size}
	}
	const first, last, other, manifest = "3,01637037d6", "3,02637037d6", "3,03637037d6", "3,04637037d6"
	for _, tt := range []struct {
		name    string
		stored  []*filer_pb.FileChunk
		replied bool
		to      uint64
	}{
		{"at the end", []*filer_pb.FileChunk{chunk(first, 1000, 100), chunk(last, 1100, 50)}, true, 1150},
		{"others behind it", []*filer_pb.FileChunk{chunk(first, 1000, 100), chunk(last, 1100, 50), chunk(other, 1150, 500)}, false, 1150},
		{"folded", []*filer_pb.FileChunk{chunk(manifest, 0, 1150)}, true, 1150},
		{"folded, perhaps with others behind it", []*filer_pb.FileChunk{chunk(manifest, 0, 1650)}, false, 0},
	} {
		s := appendStream{to: 7}
		s.published([]*filer_pb.FileChunk{chunk(first, 0, 100), chunk(last, 100, 50)}, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Chunks: tt.stored}, tt.replied)
		if s.to != tt.to {
			t.Errorf("%s: the program has the end at %d, want %d", tt.name, s.to, tt.to)
		}
	}
}

// loses has the volume server lose the chunks that the file has.
func (s *sharedFile) loses(t *testing.T) {
	t.Helper()
	for _, id := range s.named(t) {
		s.mu.Lock()
		delete(s.blobs, id)
		s.mu.Unlock()
	}
}

// size is what the filer tells for the size of the file.
func (s *sharedFile) size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int(filer.FileSize(s.entry))
}

// The digests of two chunks tell that they are the same, so that nothing is read. If they are
// not, the bytes are read: an encrypted chunk has the digest of what is stored.
func TestDigestsOfSameChunks(t *testing.T) {
	file := fetched(8192)
	t.Run("the same", func(t *testing.T) {
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		p.writes(file)
		s.put(t, 0, file, 1024, true)
		s.loses(t)
		p.mustFsync()
		if s.size() != len(file) || s.count("read") != 0 {
			t.Errorf("the file has %d bytes, after %d reads", s.size(), s.count("read"))
		}
	})
	t.Run("others", func(t *testing.T) {
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		p.writes(file)
		s.put(t, 0, file, 1024, true)
		s.change(t, func(e *filer_pb.Entry) {
			for _, c := range e.Chunks {
				c.ETag = digestOf(c.ETag)
			}
		})
		p.mustFsync()
		p.wants(file)
	})
	// The others have a chunk like one of the program's, but not at the place of it. What is to
	// be seen where the program has its own is the end of the others' chunk.
	t.Run("of a chunk that is partly hidden", func(t *testing.T) {
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		p.writes(file)
		s.put(t, 0, file, 1024, true)
		s.put(t, 512, file[1024:2048], 0, true)
		s.put(t, 0, file[:1024], 0, true)
		p.mustFsync()
		p.wants(file[:1024] + file[1536:2048] + file[1536:] + file)
	})
	t.Run("of a chunk that was cut", func(t *testing.T) {
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		p.writes(file)
		s.put(t, 0, file, 1024, true)
		s.change(t, func(e *filer_pb.Entry) { e.Chunks[len(e.Chunks)-1].Size = 512 })
		other := strings.Repeat("-", 512)
		s.put(t, len(file)-512, other, 0, true)
		p.mustFsync()
		p.wants(file[:len(file)-512] + other + file)
	})
	t.Run("of volume servers", func(t *testing.T) { // tags of 4 bytes, which others can have as well
		const tag = "a1b2c3d4"
		if isMd5(tag) || isMd5("") || !isMd5(base64.StdEncoding.EncodeToString(make([]byte, 16))) {
			t.Error("a tag is taken for a digest")
		}
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		p.writes(file)
		if err := p.handle().dirtyPages.FlushData(); err != nil {
			t.Fatal(err)
		}
		other := strings.Repeat("-", len(file))
		s.put(t, 0, other, 1024, true)
		tagged := func(e *filer_pb.Entry) {
			for _, c := range e.Chunks {
				c.ETag = tag
			}
		}
		s.change(t, tagged)
		p.handle().UpdateEntry(tagged)
		p.mustFsync()
		p.wants(other + file)
	})
}

// What cannot be read cannot be compared. It counts for something else, unless others were found
// to append the same before: then the flush fails, and the handle keeps its bytes.
func TestBytesThatCannotBeCompared(t *testing.T) {
	quickReads(t)
	const first, start = "first\n", len("first\n")
	file := fetched(20000)
	begin := func(t *testing.T) (*sharedFile, *appender) {
		s := newSharedFile(t)
		s.put(t, 0, first, 0, true)
		return s, s.mount(t).mustOpen()
	}
	t.Run("not known", func(t *testing.T) {
		s, p := begin(t)
		p.writes(file[:5000])
		s.put(t, start, file[:5000], 0, false)
		s.loses(t)
		p.mustFsync()
		if p.stream().same || p.stream().apart || s.size() != start+10000 {
			t.Errorf("a stream %+v and a file of %d bytes", p.stream(), s.size())
		}
	})
	// The mount has heard of what the others have stored, but not that a client which goes by
	// offsets has stored it again, so that the filer has deleted the chunks.
	t.Run("in an old entry", func(t *testing.T) {
		for _, periodic := range []bool{false, true} {
			s, p := begin(t)
			s.put(t, start, file[:15000], 0, false)
			p.hears(0)
			s.put(t, start, file[:15000], 1024, true)
			p.writes(file[:5000])
			if periodic {
				p.flushesPeriodically()
				if got, err := s.content(); err != nil || got != first+file[:15000] {
					t.Fatalf("after the periodic flush (%v) the file holds %d bytes: %s", err, len(got), firstDifference(got, first+file[:15000]))
				}
			}
			p.mustFsync()
			p.wants(first + file[:15000])
		}
	})
	t.Run("on a volume that has moved", func(t *testing.T) {
		s, p := begin(t)
		p.wants(first) // the mount knows where the volume is
		p.writes(file[:5000])
		s.put(t, start, file[:15000], 0, false)
		s.moves(t)
		p.mustFsync()
		p.wants(first + file[:15000])
	})
	// The program's own cannot be read, and what the others have there is something else. Only
	// those that a failed flush has sent, and that are not there any more, are left out of it.
	for name, tt := range map[string]struct {
		sent  bool
		fails int
	}{
		"the program's are on a volume that has moved": {true, 0},
		"the program's are on a volume that is down":   {true, http.StatusInternalServerError},
		"the program's are lost":                       {false, http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			s, p := begin(t)
			p.wants(first) // the mount knows where the volume is
			p.writes(file[:5000])
			if err := p.handle().dirtyPages.FlushData(); err != nil {
				t.Fatal(err)
			}
			if tt.sent {
				s.hook = func(call string, through bool) error {
					if call == "create" {
						return status.Error(codes.DataLoss, "the store is not there")
					}
					return nil
				}
				if err := p.flushFileMetadata(p.handle()); err == nil {
					t.Fatal("the periodic flush succeeded")
				}
				s.hook = nil
			}
			for _, id := range s.orphans() {
				s.fails[id] = tt.fails
			}
			s.moves(t)
			s.fills++
			s.put(t, start, file[10000:20000], 0, false)
			p.mustFsync()
			clear(s.fails)
			p.wants(first + file[10000:20000] + file[:5000])
		})
	}
	// A flush has stored the program's bytes, though its answer was lost, and a client which
	// goes by offsets has stored the same again: the filer has deleted the program's chunks.
	t.Run("the program's are written over", func(t *testing.T) {
		quickFlushRetries(t)
		s, p := begin(t)
		p.writes(file[:5000])
		s.hook = func(call string, through bool) error {
			if call == "create" && through {
				return status.Error(codes.Unavailable, "connection reset by peer")
			}
			return nil
		}
		if err := p.handle().dirtyPages.FlushData(); err != nil {
			t.Fatal(err)
		}
		if err := p.flushFileMetadata(p.handle()); err == nil || s.size() != start+5000 {
			t.Fatalf("the periodic flush: %v, %d bytes are stored", err, s.size())
		}
		s.hook = nil
		s.put(t, start, file[:5000], 1024, true)
		s.put(t, start+5000, file[5000:12000], 0, false)
		p.mustFsync()
		p.wants(first + file[:12000])
	})
	t.Run("the same before", func(t *testing.T) {
		s, p := begin(t)
		p.writes(file[:5000])
		s.put(t, start, file[:15000], 0, false)
		p.mustFsync()
		p.writes(file[5000:10000])
		s.mu.Lock()
		blobs := maps.Clone(s.blobs)
		s.mu.Unlock()
		s.loses(t)
		if err := p.handle().dirtyPages.FlushData(); err != nil {
			t.Fatal(err)
		}
		creates := s.count("create")
		if err := p.flushFileMetadata(p.handle()); err == nil || s.count("create") != creates {
			t.Errorf("the periodic flush: %v, with %d creates", err, s.count("create")-creates)
		}
		if code := p.fsync(); code != fuse.EIO {
			t.Errorf("fsync with others' bytes unreadable = %v, want EIO", code)
		}
		s.mu.Lock()
		maps.Copy(s.blobs, blobs)
		s.mu.Unlock()
		p.mustFsync()
		p.wants(first + file[:15000])
	})
	t.Run("something else after the same", func(t *testing.T) {
		s, p := begin(t)
		p.writes(file[:5000])
		s.put(t, start, file[:5000], 0, false)
		p.mustFsync()
		p.writes(file[5000:10000])
		s.put(t, start+5000, file[10000:15000], 0, false)
		s.mu.Lock()
		blobs := maps.Clone(s.blobs)
		s.mu.Unlock()
		s.loses(t)
		if code := p.fsync(); code != fuse.EIO {
			t.Errorf("fsync with others' bytes unreadable = %v, want EIO", code)
		}
		s.mu.Lock()
		maps.Copy(s.blobs, blobs)
		s.mu.Unlock()
		p.mustFsync()
		p.wants(first + file[:5000] + file[10000:15000] + file[5000:10000])
	})
}

// A chunk is compared to its end.
func TestComparesAllOfAChunk(t *testing.T) {
	const size = 300 << 10
	file := fetched(size)
	s := newSharedFile(t)
	m := s.mount(t)
	m.option.ChunkSizeLimit = 1 << 20
	p := m.mustOpen()
	p.writes(file)
	other := file[:size-1] + "-"
	s.put(t, 0, other, 0, false)
	p.mustFsync()
	p.wants(other + file)
}

// However much a flush appends, it is compared to its end.
func TestComparesAllOfAFlush(t *testing.T) {
	const size = 17 << 20
	file := fetched(size)
	s := newSharedFile(t)
	m := s.mount(t)
	m.option.ChunkSizeLimit = 2 << 20
	p := m.mustOpen()
	p.writes(file)
	other := file[:size-1] + "-"
	s.put(t, 0, other, 3<<20, false)
	p.mustFsync()
	if got, err := s.content(); err != nil || got != other+file {
		t.Errorf("the file has %d bytes (%v), want those of both, %d", len(got), err, 2*size)
	}
}

// An earlier filer does not look at the offset, and stores the bytes behind the file, as before.
func TestSameBytesOnAnEarlierFiler(t *testing.T) {
	const first, start = "first\n", len("first\n")
	file := fetched(20000)
	s := newSharedFile(t)
	s.older = true
	s.put(t, 0, first, 0, true)
	p := s.mount(t).mustOpen()
	p.writes(file[:5000])
	s.put(t, start, file[:5000], 0, false)
	p.mustFsync()
	p.wants(first + file[:5000] + file[:5000])
	p.writes(file[5000:10000])
	p.mustFsync()
	p.wants(first + file[:5000] + file[:10000])
}

// What a write that is no append leaves in the file is no part of the stream, nor is what is
// cut off, or what comes after a file has been made longer.
func TestStreamEndsWithAnotherWrite(t *testing.T) {
	begin := func(t *testing.T) *appender {
		s := newSharedFile(t)
		s.put(t, 0, "first\n", 0, true)
		p := s.mount(t).mustOpen()
		p.writes("own\n")
		if want := (appendStream{to: 10, waiting: 4}); p.stream() != want {
			t.Fatalf("the stream is %+v, want %+v", p.stream(), want)
		}
		return p
	}
	t.Run("from the kernel's cache", func(t *testing.T) { // it may have come from any program
		p := begin(t)
		in := &fuse.WriteIn{InHeader: p.request(), Fh: p.fh, Offset: 10, Size: 3, Flags: syscall.O_WRONLY | syscall.O_APPEND, WriteFlags: fuse.WRITE_CACHE}
		if _, code := p.Write(nil, in, []byte("abc")); code != fuse.OK || p.stream() != (appendStream{}) {
			t.Errorf("write = %v, the stream is %+v", code, p.stream())
		}
	})
	for _, size := range []uint64{0, 7, 20} {
		t.Run(fmt.Sprintf("cut or made longer to %d", size), func(t *testing.T) {
			p := begin(t)
			if p.resize(size); p.stream() != (appendStream{}) {
				t.Errorf("the stream is %+v", p.stream())
			}
		})
	}
	t.Run("by its offset", func(t *testing.T) { // the flush does not go through an append any more
		file := fetched(5000)
		p := begin(t)
		p.mustFsync()
		in := &fuse.WriteIn{InHeader: p.request(), Fh: p.fh, Offset: 0, Size: 3, Flags: syscall.O_WRONLY}
		if _, code := p.Write(nil, in, []byte("abc")); code != fuse.OK || p.stream() != (appendStream{}) {
			t.Fatalf("write = %v, the stream is %+v", code, p.stream())
		}
		p.writes(file)
		p.mustFsync()
		p.wants("abcst\nown\n" + file)
	})
	t.Run("then with the bytes that the file begins with", func(t *testing.T) {
		file := fetched(5000)
		p := newSharedFile(t).mount(t).mustOpen()
		p.writes(file)
		p.mustFsync()
		p.resize(uint64(len(file)))
		p.mustFsync()
		p.writes(file)
		p.mustFsync()
		p.wants(file + file)
	})
	t.Run("then with a line, once the file is opened again", func(t *testing.T) {
		file := fetched(10000)
		s := newSharedFile(t)
		p := s.mount(t).mustOpen()
		s.put(t, 0, file, 0, false)
		p.writes(file[:5000])
		p.mustFsync()
		if !p.stream().same {
			t.Fatal("the same bytes were not found to be the same")
		}
		p.hears(0)
		again := p.mustOpen()
		s.put(t, len(file), "done\n", 0, false)
		again.writes("done\n")
		again.mustFsync()
		again.wants(file + "done\ndone\n")
	})
}

// A job starts on many machines, and all of them close the same small file at the same moment.
// None has to give up because others are faster: once the file has all, no flush changes it.
func TestManyMountsFetchOneFile(t *testing.T) {
	file := fetched(9000)
	s := newSharedFile(t)
	var programs []*appender
	for range 40 { // more than maxContentFlushMerges
		m := s.mount(t)
		m.option.ChunkSizeLimit = 1024
		p := m.mustOpen()
		p.writes(file)
		programs = append(programs, p)
	}
	var wait sync.WaitGroup
	for _, p := range programs {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if code := p.close(); code != fuse.OK {
				t.Errorf("close = %v", code)
			}
		}()
	}
	wait.Wait()
	if got, err := s.content(); err != nil || got != file {
		t.Errorf("the file holds %d bytes (%v), want %d: %s", len(got), err, len(file), firstDifference(got, file))
	}
	if left := s.orphans(); len(left) > 0 {
		t.Errorf("the chunks %v are left", left)
	}
}

// Programs on several mounts fetch one file at the same time, over and over, or log to one.
func TestMountsAppendAtOnce(t *testing.T) {
	file := fetched(20 * minSamePart)
	together := func(t *testing.T, s *sharedFile, run func(m *sharingMount, n int)) {
		var wait sync.WaitGroup
		for n := range 4 {
			m := s.mount(t)
			m.option.ChunkSizeLimit = []int64{1024, 2048, 1000, 4096}[n]
			wait.Add(1)
			go func() {
				defer wait.Done()
				run(m, n)
			}()
		}
		wait.Wait()
	}
	for round := range 5 {
		t.Run(fmt.Sprintf("fetch %d", round), func(t *testing.T) {
			s := newSharedFile(t)
			s.foldAt = []int{0, 0, 7, 20, 1}[round]
			together(t, s, func(m *sharingMount, n int) {
				for m.size < uint64(len(file)) {
					p, code := m.open()
					if code != fuse.OK {
						t.Errorf("open = %v", code)
						return
					}
					for at := int64(p.size); at < int64(len(file)); at += int64(minSamePart * (n + 1)) {
						p.writes(file[at:min(int64(len(file)), at+int64(minSamePart*(n+1)))])
						if at%3 == 0 {
							if code := p.fsync(); code != fuse.OK {
								t.Errorf("fsync = %v", code)
							}
						}
					}
					if code := p.close(); code != fuse.OK {
						t.Errorf("close = %v", code)
					}
				}
			})
			if got, err := s.content(); err != nil || got != file {
				t.Errorf("the file holds %d bytes (%v), want %d: %s", len(got), err, len(file), firstDifference(got, file))
			}
		})
	}
	t.Run("log", func(t *testing.T) {
		s := newSharedFile(t)
		together(t, s, func(m *sharingMount, n int) {
			p, code := m.open()
			if code != fuse.OK {
				t.Errorf("open = %v", code)
				return
			}
			for i := range 25 {
				p.writes(fmt.Sprintf("line %d of %d\n", i, n))
				if code := p.fsync(); code != fuse.OK {
					t.Errorf("fsync = %v", code)
				}
			}
			p.close()
		})
		got, err := s.content()
		if err != nil {
			t.Fatal(err)
		}
		next := map[int]int{}
		for _, line := range strings.SplitAfter(strings.TrimSuffix(got, "\n"), "\n") {
			var i, n int
			if _, err := fmt.Sscanf(line, "line %d of %d", &i, &n); err != nil || i != next[n] {
				t.Fatalf("%q is there where line %d is due: %v", line, next[n], err)
			}
			next[n]++
		}
		for n := range 4 {
			if next[n] != 25 {
				t.Errorf("%d lines of program %d", next[n], n)
			}
		}
	})
}
