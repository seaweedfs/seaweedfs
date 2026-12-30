//go:build linux

package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// sbLocalBytes counts the bytes of the volume's data area that take room on
// the local disk: all of it but the holes. The log has a fixed place of its own
// in the file and is not counted.
func sbLocalBytes(t *testing.T, s *WALStore) int64 {
	t.Helper()
	fd, at, end := int(s.fd.Fd()), int64(s.extentBase), int64(s.extentBase+s.sb.VolumeSize)
	var n int64
	for at < end {
		from, err := unix.Seek(fd, at, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			break // no data to the end of the file
		}
		if err != nil {
			t.Fatal(err)
		}
		if from >= end {
			break
		}
		to, err := unix.Seek(fd, from, unix.SEEK_HOLE)
		if err != nil {
			t.Fatal(err)
		}
		to = min(to, end)
		n += to - from
		at = to
	}
	return n
}

// A volume started from an image, most of its chunks only
// in the store, is trimmed: after the next flush and checkpoint its local
// bytes are not above those before. Zeros that land as bytes would give every
// trimmed chunk a local copy it never had.
func TestSpaceBack_TrimOfAbsentChunksTakesNoLocalRoom(t *testing.T) {
	const chunks = 64
	s, _ := sbStore(t, filepath.Join(t.TempDir(), "vol.bin"), chunks*ctChunkBlocks)
	f := sbSeeded(t, chunks*ctChunkBlocks)
	l := sbStartFromImage(t, s, f)
	sbCheck(t, s, "setup: fetched", 0, 2, false) // two chunks are local
	before, gets := sbLocalBytes(t, s), f.stats().gets
	if before != 2*ctChunkBytes {
		t.Fatalf("setup: %d local bytes, want the two fetched chunks (%d)", before, 2*ctChunkBytes)
	}
	if err := sbZero(s, 4, 56); err != nil {
		t.Fatal(err)
	}
	mustSyncFlush(t, s)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if n := f.stats().gets; n != gets {
		t.Fatalf("%d chunks were fetched for the trim", n-gets)
	}
	sbCheck(t, s, "trimmed", 4, 56, true)
	if after := sbLocalBytes(t, s); after > before {
		t.Fatalf("a trim of 56 chunks that were not local took %d bytes of the local disk (%d before, %d after): the zeros landed as bytes, not as holes", after-before, before, after)
	}
	sbCheck(t, s, "a chunk nobody trimmed", 62, 1, false)
}

// A trim of local chunks gives their room back, exactly.
func TestSpaceBack_TrimOfLocalChunksFreesTheirRoom(t *testing.T) {
	const chunks = 64
	s, _ := sbStore(t, filepath.Join(t.TempDir(), "vol.bin"), chunks*ctChunkBlocks)
	l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1))
	sbFill(t, s, 0, chunks)
	mustSyncFlush(t, s)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	before := sbLocalBytes(t, s)
	if before != chunks*ctChunkBytes {
		t.Fatalf("setup: %d local bytes, want %d", before, chunks*ctChunkBytes)
	}
	if err := sbZero(s, 4, 56); err != nil {
		t.Fatal(err)
	}
	mustSyncFlush(t, s)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	sbCheck(t, s, "trimmed", 4, 56, true)
	sbCheck(t, s, "before the trimmed range", 0, 4, false) // a hole covers its own blocks only
	sbCheck(t, s, "behind the trimmed range", 60, 4, false)
	if freed := before - sbLocalBytes(t, s); freed != 56*ctChunkBytes {
		t.Fatalf("a trim of 56 local chunks freed %d bytes of the local disk, want %d: the zeros landed as bytes, not as holes", freed, 56*ctChunkBytes)
	}
}

// Power loss around a pass over zeros: the blocks are still zero. It
// needs the dm-log-writes harness (cmd/blockvolume/testdata/powerloss-replay.sh).
//
//	the log is used again     the pass has ended and the log behind it was
//	                          written over before the power goes.
//	before the slot's sync    the checkpoint that says "landed" is on the disk
//	                          and nothing after it: only the sync of the pass
//	                          itself can have made the zeros safe.
//	no sync after the pass    the control: the same moment with that sync left
//	                          out. Old bytes MUST come back, or the arm above
//	                          would not notice a missing sync.
//
// The last two keep the volume's map file, and the sync of its directory, on
// another file system: either sync would commit the journal of this one, and
// with it holes that nobody synced.
// With the volume opened under SWBLOCK_SYNC=fdatasync and
// SWBLOCK_SPACEBACK_RECORD_ONLY=1 a lost zero is written down and does not fail
// the first two.
func TestSpaceBack_PowerLossAfterThePass(t *testing.T) {
	root, cut := os.Getenv("SWBLOCK_REPLAY_ROOT"), os.Getenv("SWBLOCK_REPLAY_CUT")
	if root == "" || cut == "" {
		t.Skip("requires the isolated dm-log-writes replay harness")
	}
	run := func(step string) {
		t.Helper()
		if out, err := exec.Command(cut, step).CombinedOutput(); err != nil {
			t.Fatalf("harness %s: %v: %s", step, err, out)
		}
	}
	const chunks = 64
	for i, arm := range []struct {
		name         string
		inSlot, sync bool
	}{{"the log is used again", false, true}, {"before the slot's sync", true, true}, {"no sync after the pass", true, false}} {
		t.Run(arm.name, func(t *testing.T) {
			path := filepath.Join(root, fmt.Sprintf("space-back-%d.bin", i))
			s, crash := sbStore(t, path, chunks*ctChunkBlocks)
			sbFill(t, s, 0, chunks)
			mustSyncFlush(t, s)
			crash()
			mapDir := ""
			if arm.inSlot {
				mapDir = sbMoveMapAway(t, path)
			}
			run("mark") // and replay once, so the old bytes are on the disk for certain
			run("replay")

			s, crash = reopen(t, path, sbOn)
			sbCheck(t, s, "setup: before the trim", 0, chunks, false)
			if err := sbZero(s, 4, 56); err != nil {
				t.Fatal(err)
			}
			last, err := s.Sync()
			if err != nil {
				t.Fatal(err)
			}
			if !arm.sync {
				s.syncExtentFile = func() error { return nil }
			}
			slotSync, marked := s.v3.pub.io.fsync, false
			if arm.inSlot {
				if at, err := os.Readlink(path + ".chunkmap"); err != nil || filepath.Dir(at) != mapDir {
					t.Fatalf("setup not formed: the map file is on the file system that loses power (%q, %v)", at, err)
				}
				s.v3.ownedMap.syncDirectory = func() error { return syncDir(mapDir) }
				s.v3.pub.io.fsync = func() error {
					if !marked {
						marked = true
						// The slot reaches the disk, and no journal is committed.
						const all = unix.SYNC_FILE_RANGE_WAIT_BEFORE | unix.SYNC_FILE_RANGE_WRITE | unix.SYNC_FILE_RANGE_WAIT_AFTER
						if err := unix.SyncFileRange(int(s.fd.Fd()), 0, int64(s.sb.WALOffset), all); err != nil {
							return err
						}
						run("flush")
						run("mark")
					}
					return slotSync()
				}
			}
			if err := s.flusher.flushOnce(); err != nil {
				t.Fatal(err)
			}
			holes := sbLocalBytes(t, s) == (chunks-56)*ctChunkBytes
			if arm.inSlot {
				if !marked {
					t.Fatal("setup not formed: the pass published no checkpoint")
				}
			} else {
				// Turn the log over: more records than it holds, so no record of
				// the zeros is left to replay.
				for sent := uint64(0); sent < s.sb.WALSize+s.sb.WALSize/8; {
					for i := 0; i < 256; i++ {
						sbFillOne(t, s, uint32(i%8))
						sent += ctBlockSize
					}
					mustSyncFlush(t, s)
				}
				run("mark")
			}
			crash()
			run("replay")

			s, crash = reopen(t, path, sbOn)
			defer crash() // the next arm replays: nothing may be open here
			if cp := s.CheckpointLSN(); cp < last {
				t.Fatalf("setup not formed: the checkpoint on the disk is %d, the zeros end at %d: the log still replays them", cp, last)
			}
			lost := 0
			for lba := uint32(4 * ctChunkBlocks); lba < 60*ctChunkBlocks; lba++ {
				got, err := s.Read(lba)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, make([]byte, ctBlockSize)) {
					lost++
				}
			}
			t.Logf("sync=%s holes=%v: %d of %d trimmed blocks came back after the power loss", s.DataSyncPolicy().Mode, holes, lost, 56*ctChunkBlocks)
			switch {
			case !arm.sync && lost == 0:
				t.Fatal("the sync after the pass was left out and no old byte came back: this test does not notice a missing sync")
			case arm.sync && lost != 0 && os.Getenv("SWBLOCK_SPACEBACK_RECORD_ONLY") != "1":
				t.Fatalf("%d trimmed blocks came back after the power loss", lost)
			}
			sbCheck(t, s, "a chunk nobody trimmed", 60, 4, false)
			if !holes {
				t.Error("setup not formed: the pass wrote zeros as bytes")
			}
		})
	}
}

// sbMoveMapAway puts the closed volume's map file on the file system of the
// test's own directory, leaves a link, and returns that directory.
func sbMoveMapAway(t *testing.T, path string) string {
	t.Helper()
	name, to := path+".chunkmap", filepath.Join(t.TempDir(), "chunkmap")
	var here, there unix.Statfs_t
	if err := errors.Join(unix.Statfs(path, &here), unix.Statfs(filepath.Dir(to), &there)); err != nil {
		t.Fatal(err)
	}
	if here.Fsid == there.Fsid {
		t.Fatal("setup not formed: TMPDIR is on the file system that loses power")
	}
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.WriteFile(to, b, 0o600), os.Remove(name), os.Symlink(to, name), syncDir(filepath.Dir(name))); err != nil { // the next replay keeps the link
		t.Fatal(err)
	}
	return filepath.Dir(to)
}

// A process that is told to allocate its volumes in full makes no hole: not
// for new zeros, and not for zeros that a restart replays.
func TestSpaceBack_PrezeroMakesNoHole(t *testing.T) {
	t.Setenv("SWBLOCK_PREZERO", "1")
	path := filepath.Join(t.TempDir(), "vol.bin")
	const chunks = 8
	s, crash := sbStore(t, path, chunks*ctChunkBlocks)
	sbFill(t, s, 0, chunks)
	mustSyncFlush(t, s)
	none := func(uint64, uint64) error { t.Error("a hole on a volume allocated in full"); return nil }
	s.testBeforeHole = none
	full := sbLocalBytes(t, s)
	if err := sbZero(s, 0, 4); err != nil {
		t.Fatal(err)
	}
	mustSyncFlush(t, s)
	if err := sbZero(s, 4, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	crash()
	s, _ = reopen(t, path, sbOn)
	s.testBeforeHole = none
	mustSyncFlush(t, s)
	if now := sbLocalBytes(t, s); now < full {
		t.Fatalf("the volume holds %d bytes of the local disk after trims, %d before", now, full)
	}
	sbCheck(t, s, "trimmed", 0, 6, true)
	sbCheck(t, s, "not trimmed", 6, 2, false)
}

// A hole is safe only after a full fsync: the switch chooses it for the one sync
// of the data file, also against an explicit SWBLOCK_SYNC. A store without
// holes keeps what it was told.
func TestSpaceBack_HolesChooseTheFullSync(t *testing.T) {
	for _, c := range []struct {
		on, prezero bool
		want        string
	}{{false, false, "fdatasync"}, {true, false, "fsync"}, {true, true, "fdatasync"}} {
		t.Run(fmt.Sprintf("on %v prezero %v", c.on, c.prezero), func(t *testing.T) {
			t.Setenv("SWBLOCK_SYNC", "fdatasync")
			if c.prezero {
				t.Setenv("SWBLOCK_PREZERO", "1")
			}
			path := filepath.Join(t.TempDir(), "vol.bin")
			opts := WALStoreOptions{ChunkBlocks: ctChunkBlocks, SpaceBack: c.on}
			s, err := CreateWALStoreWithOptions(path, 4*ctChunkBlocks, ctBlockSize, opts)
			if err != nil {
				t.Fatal(err)
			}
			created := s.DataSyncPolicy()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = OpenWALStoreWithOptions(path, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if opened := s.DataSyncPolicy(); created.Mode != c.want || opened.Mode != c.want {
				t.Errorf("created with %+v, opened with %+v, want %s", created, opened, c.want)
			}
			if s.zeroHoles != (c.on && !c.prezero) {
				t.Errorf("holes: %v", s.zeroHoles)
			}
		})
	}
}

// The host disk is nearly full. A trim and a flush are answered, and
// the machine goes down before the zeros land. The volume starts, its content
// is zero, and it needs no more local room than before.
// SWBLOCK_SPACEBACK_SMALLFS names an empty directory on a small file system of
// its own (200 MiB or so); the test fills it.
func TestSpaceBack_ReplayOnANearlyFullDisk(t *testing.T) {
	dir := os.Getenv("SWBLOCK_SPACEBACK_SMALLFS")
	if dir == "" {
		t.Skip("requires a small file system to fill (SWBLOCK_SPACEBACK_SMALLFS)")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	if size := int64(fs.Blocks) * fs.Bsize; size > 512<<20 {
		t.Fatalf("%s is on a file system of %d bytes; this test fills it and takes only a small one", dir, size)
	}
	dir, err := os.MkdirTemp(dir, "space-back-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	const chunks, trimmed, left = 1024, 512, 1 << 20 // trims 8 MiB with 1 MiB left on the disk
	path := filepath.Join(dir, "vol.bin")
	s, crash := sbStore(t, path, chunks*ctChunkBlocks)
	// A log in use has all its room; a new one is sparse.
	if err := unix.Fallocate(int(s.fd.Fd()), 0, int64(s.sb.WALOffset), int64(s.sb.WALSize)); err != nil {
		t.Fatal(err)
	}
	f := sbSeeded(t, chunks*ctChunkBlocks)
	sbStartFromImage(t, s, f)
	sbCheck(t, s, "setup: fetched", 0, 2, false)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	before := sbLocalBytes(t, s)
	sbFillDisk(t, dir, left)
	if err := sbZero(s, 4, trimmed); err != nil {
		t.Fatalf("the trim on a nearly full disk: %v", err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatalf("the flush on a nearly full disk: %v", err)
	}
	crash()
	sbRequireNearlyFull(t, dir, "before the replay", trimmed*ctChunkBytes)

	s, err = OpenWALStoreWithOptions(path, sbOn)
	if err != nil {
		t.Fatalf("the volume does not open on a nearly full disk: %v", err)
	}
	t.Cleanup(func() { closeBounded(t, s) })
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatalf("the volume does not recover on a nearly full disk: %v", err)
	}
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	mustAttach(t, s, f, cfg)
	sbCheck(t, s, "after the restart", 4, trimmed, true)
	sbRequireNearlyFull(t, dir, "before the zeros land", trimmed*ctChunkBytes)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatalf("the zeros need room that a nearly full disk does not have: %v", err)
	}
	sbCheck(t, s, "after the pass", 4, trimmed, true)
	if after := sbLocalBytes(t, s); after > before {
		t.Fatalf("local bytes grew from %d to %d", before, after)
	}
}

// sbRequireNearlyFull proves the state the test is about: writing the trimmed
// chunks as bytes takes need bytes, and dir's disk does not have them. An
// allocation of that size must fail there, and the free space, read after it,
// must be below need. Any other state fails the test: it would prove nothing.
func sbRequireNearlyFull(t *testing.T, dir, when string, need int64) {
	t.Helper()
	probe, err := os.Create(filepath.Join(dir, "probe"))
	if err != nil {
		t.Fatalf("setup not formed, %s: %v", when, err)
	}
	forced := unix.Fallocate(int(probe.Fd()), 0, 0, need)
	if err := errors.Join(probe.Close(), os.Remove(probe.Name())); err != nil {
		t.Fatal(err)
	}
	unix.Sync()
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	free := int64(fs.Bfree) * fs.Bsize
	t.Logf("%s: %d bytes free, %d needed to write the zeros as bytes; allocating them: %v", when, free, need, forced)
	if !errors.Is(forced, unix.ENOSPC) || free >= need {
		t.Fatalf("setup not formed, %s: %d bytes free, %d needed, a forced allocation returned %v", when, free, need, forced)
	}
}

// sbFillDisk leaves about left bytes free on dir's file system.
func sbFillDisk(t *testing.T, dir string, left int64) {
	t.Helper()
	unix.Sync()
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	n := int64(fs.Bavail)*fs.Bsize - left
	f, err := os.Create(filepath.Join(dir, "filler"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// A file system may keep some of what it reports free for its own records.
	for err = unix.ENOSPC; errors.Is(err, unix.ENOSPC) && n > 0; n -= left / 4 {
		err = unix.Fallocate(int(f.Fd()), 0, 0, n)
	}
	if err != nil {
		t.Fatalf("setup: fill the disk: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}
