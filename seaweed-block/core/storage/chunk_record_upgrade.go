package storage

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// coverageArg is the kernel's argument for a coverage.
func coverageArg(c LocalCoverage) chunkkernel.Arg {
	switch c {
	case CoverageAll:
		return chunkkernel.Arg{Value: "all"}
	case CoverageSome:
		return chunkkernel.Arg{Value: "some"}
	}
	return chunkkernel.Arg{Value: "none"}
}

// legacyPresence is a v1.0.x presence file: the chunks it calls absent and
// the blocks of absent chunks it calls local.
type legacyPresence struct {
	absent map[uint64]bool
	local  map[uint64]bool
}

func readLegacyPresence(path string) (legacyPresence, error) {
	p := legacyPresence{absent: map[uint64]bool{}, local: map[uint64]bool{}}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return p, fmt.Errorf("storage: chunk presence: %w", err)
	}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		kind, num, ok := strings.Cut(sc.Text(), " ")
		n, perr := strconv.ParseUint(num, 10, 64)
		if !ok || perr != nil || (kind != "absent" && kind != "local") {
			return p, fmt.Errorf("storage: chunk presence: bad line %q", sc.Text())
		}
		if kind == "absent" {
			p.absent[n] = true
		} else {
			p.local[n] = true
		}
	}
	return p, sc.Err()
}

func chunkPresencePath(storePath string) string { return storePath + ".chunkpresence" }

// ErrChunkRecordOtherEpoch refuses an upgrade of a store already marked at
// another local-work epoch: that store belongs to the attach after a move.
var ErrChunkRecordOtherEpoch = errors.New("storage: chunk record: store marked at another local-work epoch")

// errPresenceAfterMarker: the presence file is never a seed once the store is
// marked; reaching the seed then is a defect.
var errPresenceAfterMarker = errors.New("storage: chunk record: the presence file is not evidence after the marker")

// upgradeChunkRecord is the one-way upgrade of a v1.0.x volume's per-chunk
// state, at open: after Recover and Sync, with extent draining held, before
// the chunk layer attaches. It reads no chunk data. In order:
//
//  1. the seed: a chunk the presence file calls present is wholly local; an
//     absent one has the blocks the file calls local plus those of log
//     entries not yet applied to the extent (the legacy layer would mark them
//     local when they are applied);
//  2. the store persists the bitmap and hands back its prepared coverage; the
//     pages are written from it, each chunk classified by the kernel's
//     Rebuilt event (none: absent, some: partial, all: hash unknown);
//  3. the store publishes the bitmap and fences both descriptor slots;
//  4. the record's header (completeChunkRecord: pages current with the
//     store, G its synced position);
//  5. the presence file is removed.
//
// Each step can be repeated.
//
// THE PRESENCE FILE IS EVIDENCE ONLY BEFORE THE MARKER. Once the store is
// marked, its bitmap is the durable fact and a missing presence file would
// read as "nothing absent": absent chunks would serve local bytes never
// fetched. So: a store marked at this epoch is never seeded from the file; a
// complete record only has the file removed, an incomplete one gets its pages
// again from the store's bitmap (the same-epoch retry of the store's boundary,
// which takes no seed). A store marked at another epoch is refused. Only an
// unmarked store is seeded from the presence file.
func upgradeChunkRecord(ctx context.Context, s *WALStore, epoch uint64) error {
	return upgradeChunkRecordWith(ctx, s, epoch, nil)
}

// upgradeChunkRecordWith is upgradeChunkRecord reporting each page's entries
// as it is written to progress (an attach's volume-sized work; nil for none).
func upgradeChunkRecordWith(ctx context.Context, s *WALStore, epoch uint64, progress func(uint64)) error {
	return upgradeChunkRecordSeeded(ctx, s, epoch, nil, progress)
}

// upgradeChunkRecordSeeded is upgradeChunkRecordWith with a clean-stop seed
// (nil: none). An unmarked store whose seed holds (cleanStopHashes) writes
// every whole local chunk as hash-known and published with HEAD's hash, so the
// compare pass has nothing left to do; the seed changes only the pages'
// content, never the upgrade's order. A marked store never seeds.
func upgradeChunkRecordSeeded(ctx context.Context, s *WALStore, epoch uint64, seed *upgradeSeed, progress func(uint64)) error {
	cb := s.ChunkBlocks()
	if cb == 0 {
		return errors.New("storage: chunk record upgrade needs an owned chunk map")
	}
	chunks := (uint64(s.NumBlocks()) + cb - 1) / cb
	dir, presence := chunkRecordDir(s.path), chunkPresencePath(s.path)
	// prepare writes the pages, valid through the store's synced position; with
	// seeding on, the seed is judged at that same position.
	seeding := false
	prepare := func(r ChunkCoverageReader) error {
		pos, _, _ := s.Boundaries()
		var hashOf func(uint64) [32]byte
		if seeding {
			hashOf = cleanStopHashes(seed, pos)
		}
		if err := writeChunkRecordPagesFrom(dir, chunks, pos, r, hashOf, progress); err != nil {
			return err
		}
		// An unseeded upgrade leaves its whole local chunks unknown: the
		// compare pass's first cursor is written here, before the store's
		// marker, so a crash anywhere after the marker still finds the pass
		// to run (the attach resumes a cursor; it never infers one).
		if !seeding {
			return writeInitialUpgradePassCursor(dir, epoch)
		}
		return nil
	}
	if marked, e := s.ChunkStateMarker(); marked {
		if e != epoch {
			return fmt.Errorf("%w: marked %d, upgrade asked at %d", ErrChunkRecordOtherEpoch, e, epoch)
		}
		pos, _, _ := s.Boundaries()
		got, err := loadChunkRecord(dir, chunks, marked, e, pos)
		if err != nil {
			return err
		}
		if !got.Complete {
			noSeed := func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, errPresenceAfterMarker }
			if err := s.InitializeChunkCoverage(ctx, epoch, noSeed, prepare); err != nil {
				return err
			}
			if err := completeChunkRecord(s, dir, epoch, chunks); err != nil {
				return err
			}
		}
		return removeLegacyPresence(presence)
	}
	legacy, err := readLegacyPresence(presence)
	if err != nil {
		return err
	}
	if err := s.ScanLBAs(s.CheckpointLSN()+1, func(e RecoveryEntry) error {
		if legacy.absent[uint64(e.LBA)/cb] {
			legacy.local[uint64(e.LBA)] = true
		}
		return nil
	}); err != nil {
		return fmt.Errorf("storage: chunk record upgrade: log suffix: %w", err)
	}
	coverage := func(chunk, blocks uint64) (ChunkCoverageSeed, error) {
		if !legacy.absent[chunk] {
			return ChunkCoverageSeed{All: true}, nil
		}
		var local []uint64
		for b := uint64(0); b < blocks; b++ {
			if legacy.local[chunk*cb+b] {
				local = append(local, b)
			}
		}
		return ChunkCoverageSeed{Blocks: local}, nil
	}
	seeding = seedsLineage(s, seed)
	if err := s.InitializeChunkCoverage(ctx, epoch, coverage, prepare); err != nil {
		return err
	}
	if err := completeChunkRecord(s, dir, epoch, chunks); err != nil {
		return err
	}
	return removeLegacyPresence(presence)
}

// ChunkCleanStop is the proof of a clean stop that a start reads before its
// claim: HEAD was a committed, idle detach of this root's lineage (ClaimID)
// at Position. The claim makes HEAD live, so the proof is read before it.
type ChunkCleanStop struct {
	Position uint64
	ClaimID  string
}

// upgradeSeed is what the clean-stop seed of the v1.0.x upgrade needs from
// the attach: the proof (nil: none), the HEAD the layer attached to, and the
// hash of a zero chunk (a chunk HEAD does not name).
type upgradeSeed struct {
	proof *ChunkCleanStop
	head  chunkHead
	// ref reads HEAD's chunks (the layer's ref table on the v1.1 format,
	// where head lists none); nil: head.Chunks.
	ref  func(idx uint64) (chunkRef, bool)
	zero [32]byte
}

// seedsLineage is the seed's lineage condition (the model's SameEpoch, by
// lineage): a proof is present and its claim id is this root's own layout
// claim id. Another lineage's detach is not this store's clean stop.
func seedsLineage(s *WALStore, seed *upgradeSeed) bool {
	if seed == nil || seed.proof == nil {
		log.Printf("level=INFO storage: chunk record upgrade: no clean-stop seed: no proof of a clean stop")
		return false
	}
	claim, _, ok := s.LayoutIdentity()
	if !ok || claim != seed.proof.ClaimID {
		log.Printf("level=INFO storage: chunk record upgrade: no clean-stop seed: the proof's lineage %q is not this root's %q", seed.proof.ClaimID, claim)
		return false
	}
	return true
}

// cleanStopHashes is the seed's position condition (the model's hpos = L): the
// proof's position is the store's synced position pos, after recovery and its
// replay, the position the pages are valid through (never the checkpoint
// position or a log scan). A write acknowledged after the detach leaves the
// store above the proof: no seed. It returns HEAD's hash of each chunk (a
// chunk HEAD does not name is zero in HEAD), or nil for no seed.
func cleanStopHashes(seed *upgradeSeed, pos uint64) func(uint64) [32]byte {
	if seed.proof.Position != pos {
		log.Printf("level=INFO storage: chunk record upgrade: no clean-stop seed: the store is at %d, the clean stop at %d", pos, seed.proof.Position)
		return nil
	}
	// The claim changes no position: a HEAD the layer attached to at another
	// position than the proof's is a defect upstream, never seeded on.
	if seed.head.RemoteLSN != seed.proof.Position {
		log.Printf("level=WARN storage: chunk record upgrade: no clean-stop seed: HEAD at %d, its clean-stop proof at %d", seed.head.RemoteLSN, seed.proof.Position)
		return nil
	}
	log.Printf("level=INFO storage: chunk record upgrade: clean-stop seed at %d: whole local chunks take HEAD's hash", pos)
	ref, zero := seed.ref, seed.zero
	if ref == nil {
		ref = headLookup(seed.head)
	}
	return func(chunk uint64) [32]byte {
		if ref, ok := ref(chunk); ok {
			return ref.SHA256
		}
		return zero
	}
}

// seedSteps take a whole local chunk to hash-known and published, through the
// kernel: its coverage (Rebuilt all, unknown), its hash, its commit.
var seedSteps = []struct {
	ev   chunkkernel.Event
	want chunkkernel.Kind
}{{chunkkernel.Hash, chunkkernel.HashUnpublished}, {chunkkernel.Commit, chunkkernel.HashPublished}}

// writeChunkRecordPagesFrom writes every page, valid through pos, with each
// chunk's state from its coverage by the kernel's Rebuilt event. With hashOf
// (the clean-stop seed), a whole local chunk is then hashed and committed with
// hashOf's hash.
func writeChunkRecordPagesFrom(dir string, chunks, pos uint64, r ChunkCoverageReader, hashOf func(uint64) [32]byte, progress func(uint64)) error {
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		p := &chunkRecordPage{Segment: seg, ValidThrough: pos, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(chunks, seg))}
		for i := range p.Entries {
			chunk := seg*chunkRecordSegment + uint64(i)
			cov, _, err := r.Coverage(chunk)
			if err != nil {
				return err
			}
			res, _, err := chunkkernel.Step(chunkkernel.State{Kind: chunkkernel.Absent}, chunkkernel.Rebuilt, coverageArg(cov))
			if err != nil {
				return fmt.Errorf("storage: chunk record: chunk %d: %w", chunk, err)
			}
			if hashOf != nil && cov == CoverageAll {
				for _, st := range seedSteps {
					if res, _, err = chunkkernel.Step(res.State, st.ev, chunkkernel.Arg{Value: "-"}); err != nil || res.State.Kind != st.want {
						return fmt.Errorf("storage: chunk record: seed chunk %d: %s gave %s: %v", chunk, st.ev, res.State.Kind, err)
					}
				}
				p.Entries[i].Hash = hashOf(chunk)
			}
			if p.Entries[i].State, err = chunkRecordStateCode(res.State.Kind); err != nil {
				return err
			}
		}
		if err := writeChunkRecordPage(dir, p); err != nil {
			return err
		}
		if progress != nil {
			progress(uint64(len(p.Entries)))
		}
	}
	return nil
}

func removeLegacyPresence(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("storage: chunk presence: remove: %w", err)
	}
	if err := syncRecordDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("storage: chunk presence: fsync directory: %w: %w", errLocalSync, err)
	}
	return nil
}
