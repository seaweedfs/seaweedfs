package storage

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

type readerAtFunc func(p []byte, off int64) (int, error)

func (f readerAtFunc) ReadAt(p []byte, off int64) (int, error) { return f(p, off) }

// readRewritesThrough makes checkRewrite read through read, and counts the
// reads.
func readRewritesThrough(t *testing.T, read func(f io.ReaderAt, p []byte, off int64) (int, error)) func() int {
	t.Helper()
	original := rewriteRecordReader
	var mu sync.Mutex
	count := 0
	rewriteRecordReader = func(f io.ReaderAt) io.ReaderAt {
		return readerAtFunc(func(p []byte, off int64) (int, error) {
			mu.Lock()
			count++
			mu.Unlock()
			return read(f, p, off)
		})
	}
	t.Cleanup(func() { rewriteRecordReader = original })
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return count
	}
}

func readFile(f io.ReaderAt, p []byte, off int64) (int, error) { return f.ReadAt(p, off) }

func newRewriteVolume(t *testing.T) *Volume {
	t.Helper()
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	t.Cleanup(func() { v.Close() })
	if _, isDisk := v.DataBackend.(*backend.DiskFile); !isDisk {
		t.Fatalf("volume backend %T, want a local disk file", v.DataBackend)
	}
	return v
}

func filledNeedle(id uint64, size int, fill byte) *needle.Needle {
	return fixedNeedle(id, strings.Repeat(string([]byte{fill}), size))
}

func datSize(t *testing.T, v *Volume) int64 {
	t.Helper()
	size, _, err := v.DataBackend.GetStat()
	if err != nil {
		t.Fatal(err)
	}
	return size
}

func readBack(t *testing.T, v *Volume, id uint64) []byte {
	t.Helper()
	n := &needle.Needle{Id: Uint64ToNeedleId(id)}
	if _, err := v.readNeedle(n, nil, nil); err != nil {
		t.Fatalf("read %d: %v", id, err)
	}
	return n.Data
}

// A rewrite compares itself with the record it replaces holding no volume
// lock: while that read waits for the disk, other writes and reads of the
// volume go on, and the rewrite then finds itself unchanged.
func TestRewriteComparesWithoutTheVolumeLocks(t *testing.T) {
	for _, fsync := range []bool{false, true} {
		t.Run(map[bool]string{false: "inline", true: "durable"}[fsync], func(t *testing.T) {
			v := newRewriteVolume(t)
			if _, _, _, err := v.writeNeedle2(filledNeedle(1, 600*1024, 'a'), true, fsync, false); err != nil {
				t.Fatalf("first write: %v", err)
			}
			before := datSize(t, v)

			started, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			reads := readRewritesThrough(t, func(f io.ReaderAt, p []byte, off int64) (int, error) {
				once.Do(func() { close(started) })
				<-release
				return f.ReadAt(p, off)
			})

			type result struct {
				unchanged bool
				err       error
			}
			done := make(chan result, 1)
			go func() {
				_, _, unchanged, err := v.writeNeedle2(filledNeedle(1, 600*1024, 'a'), true, fsync, false)
				done <- result{unchanged, err}
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("the rewrite never read the record it replaces")
			}

			others := make(chan error, 1)
			go func() {
				if _, _, _, err := v.writeNeedle2(fixedNeedle(2, "another file"), true, fsync, false); err != nil {
					others <- err
					return
				}
				n := &needle.Needle{Id: Uint64ToNeedleId(1)}
				_, err := v.readNeedle(n, nil, nil)
				others <- err
			}()
			select {
			case err := <-others:
				if err != nil {
					t.Fatalf("write and read beside the rewrite: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("another write or read of the volume waited for the rewrite's disk read")
			}
			afterOther := datSize(t, v)

			close(release)
			r := <-done
			if r.err != nil || !r.unchanged {
				t.Fatalf("rewrite: unchanged=%v err=%v, want unchanged", r.unchanged, r.err)
			}
			if datSize(t, v) != afterOther || afterOther <= before {
				t.Fatalf(".dat %d -> %d -> %d: the unchanged rewrite must not append", before, afterOther, datSize(t, v))
			}
			if got := reads(); got < 3 {
				t.Fatalf("%d reads of a 600 KB record, want it read in chunks of at most %d bytes", got, rewriteCompareChunk)
			}
		})
	}
}

// Under the locks the write takes the comparison's answer instead of reading
// the record again. The comparison here reads an intact copy of the record
// while the .dat copy is damaged: a second read under the locks would find a
// CRC error and append.
func TestRewriteUsesTheComparisonUnderTheLocks(t *testing.T) {
	v := newRewriteVolume(t)
	first := filledNeedle(1, 4096, 'a')
	if _, _, _, err := v.writeNeedle2(first, true, false, false); err != nil {
		t.Fatalf("first write: %v", err)
	}
	nv, _ := v.nm.Get(first.Id)
	datPath := v.FileName(".dat")
	intact, err := os.ReadFile(datPath)
	if err != nil {
		t.Fatal(err)
	}
	copyPath := filepath.Join(t.TempDir(), "intact.dat")
	if err := os.WriteFile(copyPath, intact, 0o600); err != nil {
		t.Fatal(err)
	}
	copyFile, err := os.Open(copyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer copyFile.Close()
	damaged := []byte{'b'}
	if _, err := v.DataBackend.WriteAt(damaged, nv.Offset.ToActualOffset()+NeedleHeaderSize+DataSizeSize+10); err != nil {
		t.Fatal(err)
	}
	readRewritesThrough(t, func(_ io.ReaderAt, p []byte, off int64) (int, error) { return copyFile.ReadAt(p, off) })

	before := datSize(t, v)
	if _, _, unchanged, err := v.writeNeedle2(filledNeedle(1, 4096, 'a'), true, false, false); err != nil || !unchanged {
		t.Fatalf("rewrite: unchanged=%v err=%v; the locks read the record again", unchanged, err)
	}
	if datSize(t, v) != before {
		t.Fatal("the unchanged rewrite appended")
	}
}

// A comparison made before a compaction commit describes the volume's old
// files: the write checks under the locks as before. The comparison here
// reads a copy in which the record differs, so it answers "changed"; used
// after the commit it would append a record the volume already holds.
func TestRewriteComparedBeforeACompactionChecksAgain(t *testing.T) {
	v := newRewriteVolume(t)
	if _, _, _, err := v.writeNeedle2(fixedNeedle(1, "payload"), true, false, false); err != nil {
		t.Fatalf("first write: %v", err)
	}
	nv, _ := v.nm.Get(Uint64ToNeedleId(1))
	intact, err := os.ReadFile(v.FileName(".dat"))
	if err != nil {
		t.Fatal(err)
	}
	intact[nv.Offset.ToActualOffset()+NeedleHeaderSize+DataSizeSize] ^= 0xff
	copyPath := filepath.Join(t.TempDir(), "other.dat")
	if err := os.WriteFile(copyPath, intact, 0o600); err != nil {
		t.Fatal(err)
	}
	other, err := os.Open(copyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	readRewritesThrough(t, func(_ io.ReaderAt, p []byte, off int64) (int, error) {
		once.Do(func() { close(started) })
		<-release
		return other.ReadAt(p, off)
	})

	type result struct {
		unchanged bool
		err       error
	}
	done := make(chan result, 1)
	go func() {
		_, _, unchanged, err := v.writeNeedle2(fixedNeedle(1, "payload"), true, false, false)
		done <- result{unchanged, err}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the rewrite never read the record it replaces")
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	before := datSize(t, v)
	close(release)
	r := <-done
	if r.err != nil || !r.unchanged {
		t.Fatalf("rewrite after the commit: unchanged=%v err=%v; the stale comparison was used", r.unchanged, r.err)
	}
	if datSize(t, v) != before {
		t.Fatal("the unchanged rewrite appended")
	}
}

// A write of a file id the volume does not hold compares nothing.
func TestFreshWriteComparesNothing(t *testing.T) {
	v := newRewriteVolume(t)
	reads := readRewritesThrough(t, readFile)
	if _, _, _, err := v.writeNeedle2(fixedNeedle(1, "first"), true, false, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, _, _, err := v.writeNeedle2(fixedNeedle(2, "second"), true, true, false); err != nil {
		t.Fatalf("durable write: %v", err)
	}
	if got := reads(); got != 0 {
		t.Fatalf("fresh writes read %d times before the locks", got)
	}
}

// When the comparison cannot be made (a compaction commit closed the file,
// say), the locked checks decide as before: an unchanged rewrite, a changed
// one, a wrong cookie.
func TestRewriteWithoutAComparisonChecksUnderTheLocks(t *testing.T) {
	for _, fsync := range []bool{false, true} {
		t.Run(map[bool]string{false: "inline", true: "durable"}[fsync], func(t *testing.T) {
			v := newRewriteVolume(t)
			original := fixedNeedle(1, "original")
			original.Cookie = 7
			if _, _, _, err := v.writeNeedle2(original, true, fsync, false); err != nil {
				t.Fatalf("first write: %v", err)
			}
			reads := readRewritesThrough(t, func(io.ReaderAt, []byte, int64) (int, error) { return 0, os.ErrClosed })

			same := fixedNeedle(1, "original")
			same.Cookie = 7
			if _, _, unchanged, err := v.writeNeedle2(same, true, fsync, false); err != nil || !unchanged {
				t.Fatalf("same data: unchanged=%v err=%v, want unchanged", unchanged, err)
			}
			changed := fixedNeedle(1, "changed")
			changed.Cookie = 7
			if _, _, unchanged, err := v.writeNeedle2(changed, true, fsync, false); err != nil || unchanged {
				t.Fatalf("changed data: unchanged=%v err=%v, want appended", unchanged, err)
			}
			if got := readBack(t, v, 1); !bytes.Equal(got, []byte("changed")) {
				t.Fatalf("read after the change: %q", got)
			}
			stranger := fixedNeedle(1, "changed")
			stranger.Cookie = 8
			if _, _, _, err := v.writeNeedle2(stranger, true, fsync, false); err == nil || !strings.Contains(err.Error(), "mismatching cookie") {
				t.Fatalf("wrong cookie: %v, want a cookie mismatch", err)
			}
			if got := reads(); got != 3 {
				t.Fatalf("%d comparison reads, want one per rewrite", got)
			}
		})
	}
}

// With a comparison that succeeds, the cookie check still refuses a write of
// an existing id under another cookie, from the stored header it read.
func TestRewriteComparisonKeepsTheCookieCheck(t *testing.T) {
	v := newRewriteVolume(t)
	original := fixedNeedle(1, "original")
	original.Cookie = 7
	if _, _, _, err := v.writeNeedle2(original, true, false, false); err != nil {
		t.Fatalf("first write: %v", err)
	}
	reads := readRewritesThrough(t, readFile)
	stranger := fixedNeedle(1, "original")
	stranger.Cookie = 8
	if _, _, _, err := v.writeNeedle2(stranger, true, false, false); err == nil || !strings.Contains(err.Error(), "mismatching cookie") {
		t.Fatalf("wrong cookie: %v, want a cookie mismatch", err)
	}
	if reads() == 0 {
		t.Fatal("the rewrite made no comparison")
	}
	if got := readBack(t, v, 1); !bytes.Equal(got, []byte("original")) {
		t.Fatalf("read %q after the refused write", got)
	}
}

// A write sent again while its first copy still waits for the volume locks
// (a replica forward whose primary gave up) compares itself with the first
// copy once that has landed, instead of finding no record and comparing under
// the locks afterwards. A second resend waits only for the first resend,
// which itself waits for the first copy.
func TestResentWriteComparesWithTheCopyStillQueued(t *testing.T) {
	v := newRewriteVolume(t)
	reads := readRewritesThrough(t, readFile)

	v.dataFileSyncLock.Lock() // the first copy queues for the locks
	// A failure below must not leave the lock held: the volume's cleanup
	// takes it to close the volume.
	unlock := sync.OnceFunc(v.dataFileSyncLock.Unlock)
	defer unlock()
	type result struct {
		unchanged bool
		err       error
	}
	copies := make([]chan result, 3)
	for i := range copies {
		copies[i] = make(chan result, 1)
		go func() {
			_, _, unchanged, err := v.writeNeedle2(fixedNeedle(1, "payload"), true, false, false)
			copies[i] <- result{unchanged, err}
		}()
		waitForPendingWrites(t, v, Uint64ToNeedleId(1), i+1)
	}
	time.Sleep(100 * time.Millisecond)
	if got := reads(); got != 0 {
		t.Fatalf("the resent writes compared %d times before the first copy landed", got)
	}
	unlock()

	if r := <-copies[0]; r.err != nil || r.unchanged {
		t.Fatalf("first copy: unchanged=%v err=%v", r.unchanged, r.err)
	}
	for i, c := range copies[1:] {
		if r := <-c; r.err != nil || !r.unchanged {
			t.Fatalf("resent copy %d: unchanged=%v err=%v, want unchanged", i+1, r.unchanged, r.err)
		}
	}
	if got := reads(); got < 2 {
		t.Fatalf("%d comparison reads: the resent writes did not compare themselves with the first copy before the locks", got)
	}
}

// A write entering the volume keeps only the latest write of its id that
// entered before it, skipping uploads tracked before their body is read:
// that write waits for its own predecessor before it returns, so the chain
// orders them all while each write holds one channel, however many rewrites
// of the id are queued.
func TestVolumeWriteKeepsOnlyTheLatestEarlierWrite(t *testing.T) {
	v := newRewriteVolume(t)
	var writes []*PendingWrite
	for range 3 {
		writes = append(writes, v.trackVolumeWrite(fixedNeedle(1, "payload")))
	}
	upload := v.TrackPendingWrite(fixedNeedle(1, "payload"))
	last := v.trackVolumeWrite(fixedNeedle(1, "payload"))
	defer func() {
		for _, w := range append(writes, upload, last) {
			w.Untrack()
		}
	}()

	if writes[0].earlier != nil {
		t.Fatal("the first write waits for an earlier one")
	}
	for i := 1; i < len(writes); i++ {
		if writes[i].earlier != writes[i-1].done {
			t.Fatalf("write %d does not wait for write %d", i, i-1)
		}
	}
	if last.earlier != writes[2].done {
		t.Fatal("a write behind an upload still coming in does not wait for the latest write that entered")
	}
}

// A needle with a TTL is always rewritten (isFileUnchanged's rule), so the
// comparison before the locks reads only the stored header, for the cookie
// check, not the whole record: an identical resend with a TTL, incoming or
// from the volume, appends after one header read, and another cookie is
// still refused.
func TestTtlRewriteReadsOnlyTheStoredHeader(t *testing.T) {
	ttl, err := needle.ReadTTL("1m")
	if err != nil {
		t.Fatal(err)
	}
	withTtl := func(n *needle.Needle) *needle.Needle {
		n.Ttl = ttl
		n.SetHasTtl()
		return n
	}
	for _, tc := range []struct {
		name      string
		volumeTtl *needle.TTL
		needle    func() *needle.Needle
	}{
		{"incoming ttl", &needle.TTL{}, func() *needle.Needle { return withTtl(filledNeedle(1, 600*1024, 'a')) }},
		{"volume ttl", ttl, func() *needle.Needle { return filledNeedle(1, 600*1024, 'a') }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, tc.volumeTtl, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			t.Cleanup(func() { v.Close() })
			if _, _, _, err := v.writeNeedle2(tc.needle(), true, false, false); err != nil {
				t.Fatalf("first write: %v", err)
			}
			reads := readRewritesThrough(t, readFile)

			before := datSize(t, v)
			if _, _, unchanged, err := v.writeNeedle2(tc.needle(), true, false, false); err != nil || unchanged {
				t.Fatalf("resend: unchanged=%v err=%v, want appended", unchanged, err)
			}
			if datSize(t, v) <= before {
				t.Fatal("the resend with a TTL did not append")
			}
			if got := reads(); got != 1 {
				t.Fatalf("%d reads of the stored record, want only its header", got)
			}

			stranger := tc.needle()
			stranger.Cookie = 8
			if _, _, _, err := v.writeNeedle2(stranger, true, false, false); err == nil || !strings.Contains(err.Error(), "mismatching cookie") {
				t.Fatalf("wrong cookie: %v, want a cookie mismatch", err)
			}
			if got := reads(); got != 2 {
				t.Fatalf("%d reads after the refused write, want one header read each", got)
			}
			if got := readBack(t, v, 1); len(got) != 600*1024 {
				t.Fatalf("read %d bytes after the resend", len(got))
			}
		})
	}
}

// An upload is tracked before its body is read (#14117), and may wait to enter
// the volume behind a write of the same id. A write entering the volume waits
// only for the writes that entered before it, never for such an upload, and
// finds its own comparison although the upload's entry names the same needle.
func TestWriteDoesNotWaitForAnUploadStillComingIn(t *testing.T) {
	v := newRewriteVolume(t)
	if _, _, _, err := v.writeNeedle2(fixedNeedle(1, "payload"), true, false, false); err != nil {
		t.Fatalf("first write: %v", err)
	}
	reads := readRewritesThrough(t, readFile)

	resent := fixedNeedle(1, "payload")
	upload := v.TrackPendingWrite(resent) // as the handler does, bound to the parsed needle
	defer upload.Untrack()

	type result struct {
		unchanged bool
		err       error
	}
	done := make(chan result, 1)
	go func() {
		_, _, unchanged, err := v.writeNeedle2(resent, true, false, false)
		done <- result{unchanged, err}
	}()
	select {
	case r := <-done:
		if r.err != nil || !r.unchanged {
			t.Fatalf("write: unchanged=%v err=%v, want unchanged", r.unchanged, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the write waited for an upload still tracked before its body was read")
	}
	if got := reads(); got == 0 {
		t.Fatal("the write did not compare itself with the stored record before the locks")
	}
}
