package sftpd

import (
	"os"
	"path"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A session that ends with an upload open did not finish it. The old file
// stays unless the upload only added to it, and what is kept ends at the
// first gap, so a resume continues from bytes that are all there.
func TestDroppedSessionKeepsOnlyWhatCannotLoseData(t *testing.T) {
	type write struct {
		off  int64
		data string
	}
	for _, c := range []struct {
		name   string
		path   string
		flags  int
		writes []write
		cut    int64       // ftruncate to this size first, when set
		chmod  os.FileMode // fchmod first, when set
		want   []string
		mode   os.FileMode // stored afterwards, when set
		// another client stores (or, with gone, removes) the file before
		// the drop
		appears, gone bool
		// another client stores the file while the drop updates it
		storedAtUpdate bool
	}{
		{name: "new file", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE | os.O_TRUNC,
			writes: []write{{0, "abc"}, {3, "def"}}, want: []string{"abcdef"}},
		{name: "new file, written out of order", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE,
			writes: []write{{3, "def"}, {0, "abc"}}, want: []string{"abcdef"}},
		{name: "new file, nothing before a gap", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE,
			writes: []write{{3, "def"}}},
		{name: "new file, up to the first gap", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE,
			writes: []write{{0, "abc"}, {5, "fg"}}, want: []string{"abc"}},
		{name: "resume", path: "/b/rw.txt", flags: os.O_WRONLY,
			writes: []write{{6, "gh"}}, want: []string{"abcdefgh"}},
		{name: "resume, up to the first gap", path: "/b/rw.txt", flags: os.O_WRONLY,
			writes: []write{{6, "gh"}, {9, "j"}}, want: []string{"abcdefgh"}},
		{name: "resume past a gap", path: "/b/rw.txt", flags: os.O_WRONLY,
			writes: []write{{7, "h"}}},
		{name: "truncating overwrite", path: "/b/rw.txt", flags: os.O_WRONLY | os.O_TRUNC,
			writes: []write{{0, "xy"}}},
		{name: "write into the file", path: "/b/rw.txt", flags: os.O_RDWR,
			writes: []write{{2, "ZZ"}, {6, "gh"}}},
		{name: "ftruncate down", path: "/b/rw.txt", flags: os.O_RDWR, cut: 3},
		{name: "chmod, nothing written", path: "/b/rw.txt", flags: os.O_RDWR, chmod: 0o600, mode: 0o600},
		{name: "truncating overwrite of an empty file", path: "/b/empty.txt", flags: os.O_WRONLY | os.O_TRUNC,
			writes: []write{{0, "xy"}}, want: []string{"xy"}},
		{name: "chmod not applied to another's file", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE,
			writes: []write{{3, "def"}}, chmod: 0o600, appears: true},
		{name: "resume over a replaced file", path: "/b/rw.txt", flags: os.O_WRONLY,
			writes: []write{{6, "gh"}}, chmod: 0o600, appears: true},
		{name: "resume over a removed file", path: "/b/rw.txt", flags: os.O_WRONLY,
			writes: []write{{6, "gh"}}, gone: true},
		{name: "exclusive create", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE | os.O_EXCL,
			writes: []write{{0, "abc"}}, chmod: 0o600},
		{name: "chmod, overwrite discarded", path: "/b/rw.txt", flags: os.O_WRONLY | os.O_TRUNC,
			writes: []write{{0, "xy"}}, chmod: 0o600, mode: 0o600},
		{name: "chmod not applied over a file stored during the drop", path: "/b/rw.txt", flags: os.O_RDWR,
			chmod: 0o600, storedAtUpdate: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, PermAll)
			f, err := rw.client.OpenFile(c.path, c.flags)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if c.chmod != 0 {
				if err := f.Chmod(c.chmod); err != nil {
					t.Fatalf("fchmod: %v", err)
				}
			}
			if c.cut > 0 {
				if err := f.Truncate(c.cut); err != nil {
					t.Fatalf("ftruncate: %v", err)
				}
			}
			for _, w := range c.writes {
				if _, err := f.WriteAt([]byte(w.data), w.off); err != nil {
					t.Fatalf("write %q at %d: %v", w.data, w.off, err)
				}
			}
			theirs := &filer_pb.Entry{Name: path.Base(c.path), Content: []byte("theirs"), Attributes: &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644}}
			rw.fake.mu.Lock()
			if c.appears {
				rw.fake.entries["/buckets"+c.path] = theirs
			}
			if c.gone {
				delete(rw.fake.entries, "/buckets"+c.path)
			}
			if c.storedAtUpdate {
				rw.fake.beforeUpdate = func() { rw.fake.entries["/buckets"+c.path] = theirs }
			}
			placeholder := rw.fake.entries["/buckets"+c.path]
			rw.fake.lastUpdate = nil
			rw.fake.mu.Unlock()
			rw.drop()
			if got := rw.uploads(); !slices.Equal(got, c.want) {
				t.Fatalf("uploaded after the drop = %q, want %q", got, c.want)
			}
			rw.fake.mu.Lock()
			defer rw.fake.mu.Unlock()
			stored := rw.fake.entries["/buckets"+c.path]
			switch {
			case c.want != nil:
				if got := string(stored.GetContent()); got != c.want[len(c.want)-1] {
					t.Fatalf("file after the drop = %q, want %q", got, c.want[len(c.want)-1])
				}
			case c.storedAtUpdate:
				if stored != theirs || rw.fake.lastUpdate != nil {
					t.Fatalf("file after the drop = %v, updated %v; want the one stored during it, no update", stored, rw.fake.lastUpdate)
				}
			case c.appears || c.gone || c.flags&os.O_EXCL != 0:
				if stored != placeholder {
					t.Fatalf("file after the drop = %v, want what was there before it", stored)
				}
			case c.path == "/b/rw.txt":
				if got := string(stored.GetContent()); got != "abcdef" {
					t.Fatalf("file after the drop = %q, want it unchanged", got)
				}
			case c.path == "/b/new.txt":
				if stored != nil {
					t.Fatalf("stored %v, want no file", stored)
				}
			}
			if c.want == nil && c.mode == 0 && rw.fake.lastUpdate != nil {
				t.Fatalf("updated %v, want no update", rw.fake.lastUpdate.Entry)
			}
			if c.mode != 0 {
				if rw.fake.lastUpdate == nil {
					t.Fatal("the mode set on the handle was not stored")
				}
				if got := os.FileMode(rw.fake.lastUpdate.Entry.Attributes.FileMode).Perm(); got != c.mode {
					t.Fatalf("stored mode %v, want %v", got, c.mode)
				}
			}
		})
	}
}

// Writes past a gap are kept up to maxAhead, nearest first; the farthest are
// forgotten, which can only shorten the prefix a dropped session keeps.
func TestNoteWriteBoundsWritesPastAGap(t *testing.T) {
	w := &SeaweedSftpFileWriter{}
	for i := int64(maxAhead + 1); i >= 1; i-- { // farthest first, a gap after each
		w.noteWrite(i*3, 2)
	}
	if len(w.ahead) != maxAhead || w.ahead[0].off != 3 || w.ahead[maxAhead-1].off != 3*maxAhead {
		t.Fatalf("kept %d writes past the gap, from %v to %v; want %d, the nearest", len(w.ahead), w.ahead[0], w.ahead[len(w.ahead)-1], maxAhead)
	}
	w.noteWrite(0, 3)
	if w.prefixEnd != 5 || len(w.ahead) != maxAhead-1 {
		t.Fatalf("prefix ends at %d with %d writes past it, want 5 and %d", w.prefixEnd, len(w.ahead), maxAhead-1)
	}
}

// A cut keeps what lies before it, including the part of a write past a gap
// that the cut goes through.
func TestNoteTruncateKeepsWhatIsBeforeTheCut(t *testing.T) {
	w := &SeaweedSftpFileWriter{}
	w.noteWrite(3, 3) // def at 3: past a gap
	w.noteWrite(8, 2) // past another
	w.noteTruncate(5) // cuts through def, drops the write at 8
	if len(w.ahead) != 1 || w.ahead[0] != (span{3, 5}) {
		t.Fatalf("writes past the gap after the cut = %v, want [{3 5}]", w.ahead)
	}
	w.noteWrite(0, 3) // abc fills the gap
	if w.prefixEnd != 5 || len(w.ahead) != 0 {
		t.Fatalf("prefix ends at %d with %v past it, want 5 and none", w.prefixEnd, w.ahead)
	}
}

// When the writes past a gap are full, a write that only extends the next
// one needs no new entry, so none is forgotten.
func TestNoteWriteJoinsWhenFull(t *testing.T) {
	w := &SeaweedSftpFileWriter{}
	for k := int64(1); k <= maxAhead; k++ {
		w.noteWrite(10*k, 2)
	}
	last := w.ahead[maxAhead-1]
	w.noteWrite(15, 5) // ends where the write at 20 starts
	if len(w.ahead) != maxAhead || w.ahead[maxAhead-1] != last || w.ahead[1] != (span{15, 22}) {
		t.Fatalf("got %d writes, [1]=%v, last %v (was %v); want %d, {15 22}, unchanged", len(w.ahead), w.ahead[1], w.ahead[len(w.ahead)-1], last, maxAhead)
	}
}

// Times set on the handle describe the finished file. After a drop neither
// the old file nor a kept prefix takes them, or a sync tool comparing times
// would take either for the finished upload.
func TestDroppedSessionKeepsNoTimes(t *testing.T) {
	for _, c := range []struct {
		name  string
		path  string
		flags int
		data  string
	}{
		{name: "overwrite discarded", path: "/b/rw.txt", flags: os.O_WRONLY | os.O_TRUNC, data: "xy"},
		{name: "prefix kept", path: "/b/new.txt", flags: os.O_WRONLY | os.O_CREATE, data: "xy"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, PermAll)
			f, err := rw.client.OpenFile(c.path, c.flags)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if _, err := f.Write([]byte(c.data)); err != nil {
				t.Fatalf("write: %v", err)
			}
			when := time.Unix(1_000_000_000, 0)
			if err := rw.client.Chtimes(c.path, when, when); err != nil {
				t.Fatalf("chtimes: %v", err)
			}
			rw.drop()
			kept := c.flags&os.O_TRUNC == 0
			if got := rw.uploads(); kept != slices.Equal(got, []string{c.data}) {
				t.Fatalf("uploaded after the drop = %q, want the prefix: %v", got, kept)
			}
			rw.fake.mu.Lock()
			defer rw.fake.mu.Unlock()
			if kept && rw.fake.lastUpdate == nil {
				t.Fatal("the kept prefix got no attribute update")
			}
			if stored := rw.fake.entries["/buckets"+c.path]; stored.GetAttributes().GetMtime() == when.Unix() {
				t.Fatalf("stored mtime %v, the one set on the handle", when)
			}
			if u := rw.fake.lastUpdate; u != nil && u.Entry.GetAttributes().GetMtime() == when.Unix() {
				t.Fatalf("updated mtime to %v, the one set on the handle", when)
			}
		})
	}
}

// Writes that touch each other past a gap take one entry, so a segmented
// upload keeps all of its segments within maxAhead.
func TestNoteWriteJoinsTouchingWrites(t *testing.T) {
	w := &SeaweedSftpFileWriter{}
	for off := int64(10); off < 10+4*maxAhead; off += 2 {
		w.noteWrite(off, 2)
	}
	w.noteWrite(100_000, 1)
	w.noteWrite(4, 6) // joins the run that starts at 10
	if len(w.ahead) != 2 || w.ahead[0] != (span{4, 10 + 4*maxAhead}) {
		t.Fatalf("writes past the gap = %v, want two runs", w.ahead)
	}
	w.noteWrite(0, 4)
	if w.prefixEnd != 10+4*maxAhead || len(w.ahead) != 1 {
		t.Fatalf("prefix ends at %d with %v past it, want %d", w.prefixEnd, w.ahead, 10+4*maxAhead)
	}
}
