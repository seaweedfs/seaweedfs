package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
)

// The persisted per-chunk record: one page per segment of
// chunkRecordSegment chunks and one header. A page carries each chunk's state
// (a state of the chunk kernel's table) and hash, the store position it is
// valid through, the segment's candidate count and the segment name its
// chunks' published marks refer to. The header carries the local-work epoch
// and G, the position every page is valid through.
const chunkRecordSegment = 10000

// chunkRecordKernelTable is the version of the chunk kernel's table whose
// states the pages carry: chunk-kernel/2.
const chunkRecordKernelTable = 2

var (
	chunkRecordPageMagic   = [8]byte{'S', 'W', 'C', 'R', 'P', 'G', '0', '2'}
	chunkRecordHeaderMagic = [8]byte{'S', 'W', 'C', 'R', 'H', 'D', '0', '2'}

	// errChunkRecordCheck: a page or header failed its check.
	errChunkRecordCheck = errors.New("storage: chunk record: check failed")
	// errChunkRecordNotCurrent: the pages are not valid through exactly the
	// store's durable position, so the header is not written.
	errChunkRecordNotCurrent = errors.New("storage: chunk record: pages not current with the store")
)

const (
	chunkRecordEntryBytes  = 1 + 32
	chunkRecordMaxSegName  = 1024
	chunkRecordPageFixed   = 8 + 8 + 8 + 2 + 4 + 2 // magic, segment, valid, table, candidates, name length
	chunkRecordHeaderBytes = 8 + 2 + 8 + 8 + 8 + 4
)

type chunkRecordEntry struct {
	State uint8
	Hash  [32]byte
}

type chunkRecordPage struct {
	Segment          uint64
	ValidThrough     uint64
	Candidates       uint32
	PublishedSegment string
	Entries          []chunkRecordEntry
}

type chunkRecordHeader struct {
	Epoch  uint64
	Chunks uint64
	G      uint64
}

func chunkRecordDir(storePath string) string { return storePath + ".chunkrecord" }

func chunkRecordPageName(seg uint64) string { return fmt.Sprintf("page-%08d", seg) }

const chunkRecordHeaderName = "header"

func chunkRecordSegments(chunks uint64) uint64 {
	return (chunks + chunkRecordSegment - 1) / chunkRecordSegment
}

func chunkRecordSegmentLen(chunks, seg uint64) int {
	if rest := chunks - seg*chunkRecordSegment; rest < chunkRecordSegment {
		return int(rest)
	}
	return chunkRecordSegment
}

func encodeChunkRecordPage(p *chunkRecordPage) ([]byte, error) {
	if len(p.PublishedSegment) > chunkRecordMaxSegName {
		return nil, fmt.Errorf("storage: chunk record: segment name of %d bytes", len(p.PublishedSegment))
	}
	le := binary.LittleEndian
	b := make([]byte, 0, chunkRecordPageFixed+len(p.PublishedSegment)+4+len(p.Entries)*chunkRecordEntryBytes+4)
	b = append(b, chunkRecordPageMagic[:]...)
	b = le.AppendUint64(b, p.Segment)
	b = le.AppendUint64(b, p.ValidThrough)
	b = le.AppendUint16(b, chunkRecordKernelTable)
	b = le.AppendUint32(b, p.Candidates)
	b = le.AppendUint16(b, uint16(len(p.PublishedSegment)))
	b = append(b, p.PublishedSegment...)
	b = le.AppendUint32(b, uint32(len(p.Entries)))
	for _, e := range p.Entries {
		b = append(b, e.State)
		b = append(b, e.Hash[:]...)
	}
	return le.AppendUint32(b, crc32.Checksum(b, crc32cTable)), nil
}

func decodeChunkRecordPage(b []byte, seg uint64) (*chunkRecordPage, error) {
	le := binary.LittleEndian
	if len(b) < chunkRecordPageFixed+4+4 || [8]byte(b[:8]) != chunkRecordPageMagic {
		return nil, errChunkRecordCheck
	}
	body := b[:len(b)-4]
	if crc32.Checksum(body, crc32cTable) != le.Uint32(b[len(b)-4:]) {
		return nil, errChunkRecordCheck
	}
	if le.Uint64(b[8:]) != seg || le.Uint16(b[24:]) != chunkRecordKernelTable {
		return nil, errChunkRecordCheck
	}
	p := &chunkRecordPage{Segment: seg, ValidThrough: le.Uint64(b[16:]), Candidates: le.Uint32(b[26:])}
	at := chunkRecordPageFixed
	nameLen := int(le.Uint16(b[30:]))
	if nameLen > chunkRecordMaxSegName || len(body) < at+nameLen+4 {
		return nil, errChunkRecordCheck
	}
	p.PublishedSegment = string(b[at : at+nameLen])
	at += nameLen
	n := int(le.Uint32(b[at:]))
	at += 4
	if len(body) != at+n*chunkRecordEntryBytes {
		return nil, errChunkRecordCheck
	}
	p.Entries = make([]chunkRecordEntry, n)
	for i := range p.Entries {
		p.Entries[i].State = b[at]
		copy(p.Entries[i].Hash[:], b[at+1:at+chunkRecordEntryBytes])
		at += chunkRecordEntryBytes
	}
	return p, nil
}

func encodeChunkRecordHeader(h chunkRecordHeader) []byte {
	le := binary.LittleEndian
	b := make([]byte, 0, chunkRecordHeaderBytes)
	b = append(b, chunkRecordHeaderMagic[:]...)
	b = le.AppendUint16(b, chunkRecordKernelTable)
	b = le.AppendUint64(b, h.Epoch)
	b = le.AppendUint64(b, h.Chunks)
	b = le.AppendUint64(b, h.G)
	return le.AppendUint32(b, crc32.Checksum(b, crc32cTable))
}

func decodeChunkRecordHeader(b []byte) (chunkRecordHeader, error) {
	le := binary.LittleEndian
	if len(b) != chunkRecordHeaderBytes || [8]byte(b[:8]) != chunkRecordHeaderMagic ||
		crc32.Checksum(b[:len(b)-4], crc32cTable) != le.Uint32(b[len(b)-4:]) ||
		le.Uint16(b[8:]) != chunkRecordKernelTable {
		return chunkRecordHeader{}, errChunkRecordCheck
	}
	return chunkRecordHeader{Epoch: le.Uint64(b[10:]), Chunks: le.Uint64(b[18:]), G: le.Uint64(b[26:])}, nil
}

// writeChunkRecordFile writes one page or the header as one durable step:
// a temporary file, its fsync, a rename and the directory's fsync.
func writeChunkRecordFile(dir, name string, b []byte) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("storage: chunk record: %w", err)
	}
	if err := writeFileDurable(filepath.Join(dir, name), b); err != nil {
		return fmt.Errorf("storage: chunk record: %w", err)
	}
	if err := syncRecordDir(dir); err != nil {
		return fmt.Errorf("storage: chunk record: fsync directory: %w: %w", errLocalSync, err)
	}
	return nil
}

func writeChunkRecordPage(dir string, p *chunkRecordPage) error {
	b, err := encodeChunkRecordPage(p)
	if err != nil {
		return err
	}
	return writeChunkRecordFile(dir, chunkRecordPageName(p.Segment), b)
}

// readChunkRecordPages reads every page of a record of chunks chunks. A
// missing page or one that fails its check is named in bad.
func readChunkRecordPages(dir string, chunks uint64) (map[uint64]*chunkRecordPage, []uint64, error) {
	pages := make(map[uint64]*chunkRecordPage)
	var bad []uint64
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		b, err := os.ReadFile(filepath.Join(dir, chunkRecordPageName(seg)))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("storage: chunk record: %w", err)
		}
		var p *chunkRecordPage
		if err == nil {
			p, err = decodeChunkRecordPage(b, seg)
		}
		if err == nil && len(p.Entries) != chunkRecordSegmentLen(chunks, seg) {
			err = errChunkRecordCheck
		}
		if err != nil {
			bad = append(bad, seg)
			continue
		}
		pages[seg] = p
	}
	return pages, bad, nil
}

// completeChunkRecord ends the upgrade: it writes the record's header, which
// makes the record complete. In order:
//
//  1. the store's fence: both descriptor slots carry the chunk-state marker at
//     epoch, synced and read back; from here no old version opens the store;
//  2. the store's durable position P (its synced position), read after the
//     fence; a write assigned but not yet synced refuses the completion, which
//     therefore runs at open, after recovery and before guest I/O;
//  3. every page present, passing its check, and valid through exactly P: a
//     page behind P misses writes made before the fence (an old version's
//     among them), a page ahead of P claims writes that are not durable;
//  4. the header, with G = P.
//
// Writes after step 2 are this version's (the fence keeps an old version
// out): a restart takes each chunk whose store position is above its page's
// as changed.
func completeChunkRecord(s *WALStore, dir string, epoch, chunks uint64) error {
	if err := s.FenceChunkStateUpgrade(epoch); err != nil {
		return err
	}
	pos, _, _ := s.Boundaries()
	if assigned := s.NextLSN() - 1; assigned != pos {
		return fmt.Errorf("%w: writes through %d assigned, synced through %d; complete the record at open, before guest I/O", errChunkRecordNotCurrent, assigned, pos)
	}
	pages, bad, err := readChunkRecordPages(dir, chunks)
	if err != nil {
		return err
	}
	if len(bad) != 0 {
		return fmt.Errorf("%w: page %d missing or damaged", errChunkRecordNotCurrent, bad[0])
	}
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		if v := pages[seg].ValidThrough; v != pos {
			return fmt.Errorf("%w: page %d valid through %d, store at %d", errChunkRecordNotCurrent, seg, v, pos)
		}
	}
	h := chunkRecordHeader{Epoch: epoch, Chunks: chunks, G: pos}
	return writeChunkRecordFile(dir, chunkRecordHeaderName, encodeChunkRecordHeader(h))
}

// chunkRecordLoad is what a restart may take from the record.
type chunkRecordLoad struct {
	// Complete: the header is valid, its epoch is the store's marked epoch
	// and its G is not ahead of the store. Pages then hold every segment
	// whose page passed its check and is not ahead of the store; Damaged
	// names the rest, to be rebuilt from the store's bitmap.
	Complete bool
	Header   chunkRecordHeader
	Pages    map[uint64]*chunkRecordPage
	Damaged  []uint64
	// Discarded says why the record was not used at all.
	Discarded string
}

// loadChunkRecord reads the record of a store. marked and epoch are the
// store's descriptor marker; storePos is the store's synced position after
// recovery (its replayed log included).
//
//   - A store without the marker discards any record: an old version
//     published after the pages, and the upgrade starts again from the legacy
//     presence.
//   - An unfinished record (no valid header) is used only when every page is
//     present, passes its check, and is valid through exactly storePos. A page
//     behind missed writes, for example those an old version acknowledged
//     between the pages and the fence; a page ahead claims writes that are not
//     durable. Either way the upgrade builds the record again.
//   - A complete record whose G is ahead of storePos is not used. A page ahead
//     of storePos is damaged. A page behind it is taken: it is valid through
//     the larger of G and its own position, and only this version can have
//     written since (the fence keeps an old version out). The caller takes each
//     chunk whose store position is above that as changed; the pages are not
//     current by themselves.
func loadChunkRecord(dir string, chunks uint64, marked bool, epoch, storePos uint64) (chunkRecordLoad, error) {
	var out chunkRecordLoad
	if !marked {
		out.Discarded = "store not marked"
		return out, nil
	}
	h, hdrErr := readChunkRecordHeader(dir)
	if hdrErr != nil && !errors.Is(hdrErr, errChunkRecordCheck) && !errors.Is(hdrErr, os.ErrNotExist) {
		return out, hdrErr
	}
	complete := hdrErr == nil && h.Epoch == epoch && h.Chunks == chunks
	if complete && h.G > storePos {
		out.Discarded = fmt.Sprintf("header valid through %d, store at %d", h.G, storePos)
		return out, nil
	}
	pages, bad, err := readChunkRecordPages(dir, chunks)
	if err != nil {
		return out, err
	}
	if !complete {
		if len(bad) != 0 {
			out.Discarded = fmt.Sprintf("unfinished record: page %d missing or damaged", bad[0])
			return out, nil
		}
		for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
			if v := pages[seg].ValidThrough; v != storePos {
				out.Discarded = fmt.Sprintf("unfinished record: page %d valid through %d, store at %d", seg, v, storePos)
				return out, nil
			}
		}
		out.Pages = pages
		return out, nil
	}
	for seg, p := range pages {
		if p.ValidThrough > storePos {
			delete(pages, seg)
			bad = append(bad, seg)
		}
	}
	slices.Sort(bad)
	out.Complete, out.Header, out.Pages, out.Damaged = true, h, pages, bad
	return out, nil
}

func readChunkRecordHeader(dir string) (chunkRecordHeader, error) {
	b, err := os.ReadFile(filepath.Join(dir, chunkRecordHeaderName))
	if err != nil {
		return chunkRecordHeader{}, err
	}
	return decodeChunkRecordHeader(b)
}

// ChunkStateMarker reports the store's chunk-state upgrade marker: whether its
// descriptor carries the format and the epoch of local work.
func (s *WALStore) ChunkStateMarker() (marked bool, epoch uint64) {
	if s.v3 == nil || s.v3.pub == nil {
		return false, 0
	}
	d := s.v3.pub.current()
	return d.ChunkStateFormat == 1, d.LocalWorkEpoch
}
