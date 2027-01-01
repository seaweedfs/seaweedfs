package filer

import (
	"archive/zip"
	"bufio"
	"compress/flate"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
)

// ArchiveFormat is how an archive whose members can be read in place is stored.
type ArchiveFormat int

const (
	ArchiveNone ArchiveFormat = iota
	ArchiveZip
)

// archiveMaxDirectoryBytes bounds the central directory read of one zip.
const archiveMaxDirectoryBytes = int64(64) << 20

var (
	// ErrBadArchive marks an archive that cannot be read as what its name says,
	// or is over a limit. Reading it again gives the same answer.
	ErrBadArchive = errors.New("unreadable archive")
	// ErrArchiveMemberUnsupported marks a member that is encrypted or uses a
	// compression method other than deflate.
	ErrArchiveMemberUnsupported = errors.New("unsupported archive member")
)

// ArchiveFormatOf returns the format a file name ends on.
func ArchiveFormatOf(name string) ArchiveFormat {
	const suffix = ".zip"
	if len(name) > len(suffix) && strings.EqualFold(name[len(name)-len(suffix):], suffix) {
		return ArchiveZip
	}
	return ArchiveNone
}

// ArchiveMember is a regular file in an archive.
type ArchiveMember struct {
	Name string // as SanitizeMemberName returns it
	Size int64

	header     int64 // offset of the local header
	compressed uint64
	crc32      uint32
	method     uint16
	flags      uint16
	// data is the offset of the data of the member, 0 until looked up.
	data atomic.Int64
}

// ArchiveIndex is the sorted list of the regular files in an archive and where
// each one is. Directories, links, devices and names that SanitizeMemberName
// refuses are left out. Of members with the same name the last one counts, as
// when the archive is extracted.
type ArchiveIndex struct {
	Members []*ArchiveMember

	size int64
}

// archiveSource reads the directory of an archive: no more than left bytes, and
// readErr tells a failed read from a damaged archive.
type archiveSource struct {
	ra      io.ReaderAt
	left    int64
	readErr error
	opened  bool // the directory is read, what follows is members
}

func (s *archiveSource) ReadAt(p []byte, off int64) (int, error) {
	if s.opened {
		return s.ra.ReadAt(p, off)
	}
	if s.left -= int64(len(p)); s.left < 0 {
		return 0, fmt.Errorf("its directory exceeds %d bytes", archiveMaxDirectoryBytes)
	}
	n, err := s.ra.ReadAt(p, off)
	if err != nil && err != io.EOF {
		s.readErr = err
	}
	return n, err
}

// NewArchiveIndex lists an archive. The error is ErrBadArchive if the archive
// is at fault, not the reading of it.
func NewArchiveIndex(ctx context.Context, format ArchiveFormat, ra io.ReaderAt, size int64) (*ArchiveIndex, error) {
	if format != ArchiveZip {
		return nil, fmt.Errorf("%w: unknown format", ErrBadArchive)
	}
	source := &archiveSource{ra: ra, left: archiveMaxDirectoryBytes}
	members, err := readZipDirectory(source, size)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if source.readErr != nil {
		return nil, source.readErr
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadArchive, err)
	}
	x := &ArchiveIndex{Members: members, size: size}

	slices.SortStableFunc(x.Members, func(a, b *ArchiveMember) int { return strings.Compare(a.Name, b.Name) })
	last := x.Members[:0]
	for i, m := range x.Members {
		if i+1 < len(x.Members) && x.Members[i+1].Name == m.Name {
			continue
		}
		last = append(last, m)
	}
	clear(x.Members[len(last):])
	x.Members = last
	return x, nil
}

// MemoryBytes estimates what the index occupies.
func (x *ArchiveIndex) MemoryBytes() (n int64) {
	n = int64(cap(x.Members)) * 8
	for _, m := range x.Members {
		n += 80 + int64(len(m.Name))
	}
	return n
}

// Find returns the member with the name, or nil.
func (x *ArchiveIndex) Find(name string) *ArchiveMember {
	i := sort.Search(len(x.Members), func(i int) bool { return x.Members[i].Name >= name })
	if i < len(x.Members) && x.Members[i].Name == name {
		return x.Members[i]
	}
	return nil
}

const (
	zipEndSignature       = 0x06054b50
	zipEndLen             = 22
	zip64LocatorSignature = 0x07064b50
	zip64LocatorLen       = 20
	zip64EndSignature     = 0x06064b50
	zip64EndLen           = 56
	zipEntrySignature     = 0x02014b50
	zipEntryLen           = 46
	zipHeaderSignature    = 0x04034b50
	zipHeaderLen          = 30
	zip64ExtraID          = 1
)

// readZipDirectory lists the regular files of a zip as archive/zip does.
func readZipDirectory(ra io.ReaderAt, size int64) (members []*ArchiveMember, err error) {
	err = walkZipDirectory(ra, size, func(entry []byte, name string, extra []byte, base int64) error {
		m, err := zipMember(entry, name, extra, base)
		if m != nil {
			members = append(members, m)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return members, nil
}

// walkZipDirectory goes through the entries of a zip that archive/zip would
// find. That package allocates for every entry an archive has, or only claims to
// have, before they can be counted, and an archive can have or claim millions.
// visit may be nil.
func walkZipDirectory(ra io.ReaderAt, size int64, visit func(entry []byte, name string, extra []byte, base int64) error) error {
	records, start, base, err := findZipDirectory(ra, size)
	if err != nil {
		return err
	}
	r := bufio.NewReaderSize(io.NewSectionReader(ra, start, size-start), 64<<10)
	var entry [zipEntryLen]byte
	var names []byte
	// The number of records can be cut to 16 bits, so read until they end.
	count := 0
	for ; ; count++ {
		if names, err = readZipEntry(r, entry[:], names); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if count == ZipExtractMaxMembers {
			return fmt.Errorf("more than %d members", ZipExtractMaxMembers)
		}
		if visit != nil {
			nameLen := int(binary.LittleEndian.Uint16(entry[28:]))
			if err := visit(entry[:], string(names[:nameLen]), names[nameLen:], base); err != nil {
				return err
			}
		}
	}
	if uint16(count) != uint16(records) {
		return fmt.Errorf("%d members where %d are recorded", count, records)
	}
	return nil
}

// readZipEntry reads a directory entry, and into names its name and extra
// fields. The error is io.EOF where the entries end.
func readZipEntry(r *bufio.Reader, entry, names []byte) ([]byte, error) {
	if _, err := io.ReadFull(r, entry); err == io.ErrUnexpectedEOF {
		return names, io.EOF
	} else if err != nil {
		return names, err
	}
	if binary.LittleEndian.Uint32(entry) != zipEntrySignature {
		return names, io.EOF
	}
	n := int(binary.LittleEndian.Uint16(entry[28:])) + int(binary.LittleEndian.Uint16(entry[30:]))
	names = slices.Grow(names[:0], n)[:n]
	_, err := io.ReadFull(r, names)
	if err == nil {
		_, err = r.Discard(int(binary.LittleEndian.Uint16(entry[32:])))
	}
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return names, err
}

// zipSizes returns the sizes of a directory entry and the offset of its local
// header, from the zip64 fields where they do not fit. As in archive/zip, each
// field has the sizes again, but the offset only until one has told it.
func zipSizes(entry, extra []byte) (size, compressed, header uint64, err error) {
	size = uint64(binary.LittleEndian.Uint32(entry[24:]))
	compressed = uint64(binary.LittleEndian.Uint32(entry[20:]))
	header = uint64(binary.LittleEndian.Uint32(entry[42:]))
	wideSize, wideCompressed := size == math.MaxUint32, compressed == math.MaxUint32
	for len(extra) >= 4 {
		id, n := binary.LittleEndian.Uint16(extra), int(binary.LittleEndian.Uint16(extra[2:]))
		if extra = extra[4:]; n > len(extra) {
			break
		}
		if id == zip64ExtraID {
			field := extra[:n]
			for _, v := range []struct {
				value *uint64
				wide  bool
			}{{&size, wideSize}, {&compressed, wideCompressed}, {&header, header == math.MaxUint32}} {
				if !v.wide {
					continue
				}
				if len(field) < 8 {
					return 0, 0, 0, errors.New("damaged zip64 field")
				}
				*v.value, field = binary.LittleEndian.Uint64(field), field[8:]
			}
		}
		extra = extra[n:]
	}
	return size, compressed, header, nil
}

// zipMember returns the member of a directory entry, or nil if it is none that
// can be read: not a regular file, or over a limit or rule of extraction.
func zipMember(entry []byte, name string, extra []byte, base int64) (*ArchiveMember, error) {
	size, compressed, header, err := zipSizes(entry, extra)
	if err != nil {
		return nil, fmt.Errorf("damaged entry of %q: %w", name, err)
	}

	f := zip.File{FileHeader: zip.FileHeader{
		Name:           name,
		CreatorVersion: binary.LittleEndian.Uint16(entry[4:]),
		ExternalAttrs:  binary.LittleEndian.Uint32(entry[38:]),
	}}
	name, ok := SanitizeZipMemberName(&f)
	if !ok || f.FileInfo().IsDir() || size > uint64(ZipExtractMaxBytes) {
		return nil, nil
	}
	return &ArchiveMember{
		Name:       name,
		Size:       int64(size),
		header:     int64(header) + base,
		compressed: compressed,
		crc32:      binary.LittleEndian.Uint32(entry[16:]),
		method:     binary.LittleEndian.Uint16(entry[10:]),
		flags:      binary.LittleEndian.Uint16(entry[8:]),
	}, nil
}

// findZipDirectory returns how many entries the directory of a zip records,
// where it starts, and what to add to the offsets in it, which do not count
// data put in front of the zip.
func findZipDirectory(ra io.ReaderAt, size int64) (records uint64, start, base int64, err error) {
	end, tail, err := readZipEnd(ra, size)
	if err != nil {
		return 0, 0, 0, err
	}
	records = uint64(binary.LittleEndian.Uint16(tail[10:]))
	length := uint64(binary.LittleEndian.Uint32(tail[12:]))
	offset := uint64(binary.LittleEndian.Uint32(tail[16:]))

	if at := end - zip64LocatorLen; at >= 0 && (records == math.MaxUint16 || length == math.MaxUint32 || offset == math.MaxUint32) {
		var locator [zip64LocatorLen]byte
		if _, err := ra.ReadAt(locator[:], at); err != nil && err != io.EOF {
			return 0, 0, 0, err
		}
		// An archive of several disks is none that archive/zip takes for zip64.
		if binary.LittleEndian.Uint32(locator[:]) == zip64LocatorSignature &&
			binary.LittleEndian.Uint32(locator[4:]) == 0 && binary.LittleEndian.Uint32(locator[16:]) == 1 {
			end = int64(binary.LittleEndian.Uint64(locator[8:]))
			if end < 0 || end > size-zip64EndLen {
				return 0, 0, 0, errors.New("damaged directory")
			}
			var end64 [zip64EndLen]byte
			if _, err := ra.ReadAt(end64[:], end); err != nil && err != io.EOF {
				return 0, 0, 0, err
			}
			if binary.LittleEndian.Uint32(end64[:]) != zip64EndSignature {
				return 0, 0, 0, errors.New("damaged directory")
			}
			records = binary.LittleEndian.Uint64(end64[32:])
			length = binary.LittleEndian.Uint64(end64[40:])
			offset = binary.LittleEndian.Uint64(end64[48:])
		}
	}
	if records > ZipExtractMaxMembers {
		return 0, 0, 0, fmt.Errorf("%d members, limit %d", records, ZipExtractMaxMembers)
	}
	if length > uint64(end) || offset > uint64(size) {
		return 0, 0, 0, errors.New("damaged directory")
	}
	start = end - int64(length)
	base = start - int64(offset)
	if base > 0 {
		// Some archives record a wrong length. The offset is right if it leads
		// to an entry.
		var entry [zipEntryLen]byte
		r := bufio.NewReader(io.NewSectionReader(ra, int64(offset), size-int64(offset)))
		names, err := readZipEntry(r, entry[:], nil)
		if err == nil {
			_, _, _, err = zipSizes(entry[:], names[binary.LittleEndian.Uint16(entry[28:]):])
		}
		if err == nil {
			start, base = int64(offset), 0
		}
	}
	return records, start, base, nil
}

// readZipEnd returns where the end record of a zip starts, and the archive from
// there on.
func readZipEnd(ra io.ReaderAt, size int64) (end int64, tail []byte, err error) {
	for _, n := range []int64{1 << 10, zipEndLen + math.MaxUint16} {
		tail = make([]byte, min(n, size))
		if _, err := ra.ReadAt(tail, size-int64(len(tail))); err != nil && err != io.EOF {
			return 0, nil, err
		}
		if i := findZipEnd(tail); i >= 0 {
			return size - int64(len(tail)-i), tail[i:], nil
		}
	}
	return 0, nil, errors.New("no directory")
}

// findZipEnd returns where the end record of a zip starts in its last bytes, -1
// if it is not there. A comment of any content can follow it.
func findZipEnd(tail []byte) int {
	for i := len(tail) - zipEndLen; i >= 0; i-- {
		if binary.LittleEndian.Uint32(tail[i:]) == zipEndSignature {
			if i+zipEndLen+int(binary.LittleEndian.Uint16(tail[i+20:])) > len(tail) {
				return -1
			}
			return i
		}
	}
	return -1
}

// ArchiveSection returns a reader of size bytes at offset of an archive.
type ArchiveSection func(offset, size int64) io.Reader

// Open reads length bytes at offset of a member. It asks for the section of the
// archive that has them: all of the member if it is deflated, since that
// decompresses from the start.
func (x *ArchiveIndex) Open(ctx context.Context, m *ArchiveMember, section ArchiveSection, offset, length int64) (io.Reader, error) {
	if offset < 0 || length < 0 || offset > m.Size || length > m.Size-offset {
		return nil, fmt.Errorf("invalid range at %d of length %d for member of size %d", offset, length, m.Size)
	}
	return m.openZip(ctx, section, offset, length, x.size)
}

// Supported returns ErrArchiveMemberUnsupported if the member cannot be read.
func (m *ArchiveMember) Supported() error {
	if m.flags&1 != 0 {
		return fmt.Errorf("%w: %s is encrypted", ErrArchiveMemberUnsupported, m.Name)
	}
	if m.method != zip.Store && m.method != zip.Deflate {
		return fmt.Errorf("%w: %s has compression method %d", ErrArchiveMemberUnsupported, m.Name, m.method)
	}
	return nil
}

func (m *ArchiveMember) openZip(ctx context.Context, section ArchiveSection, offset, length, archiveSize int64) (io.Reader, error) {
	if err := m.Supported(); err != nil {
		return nil, err
	}
	if length == 0 {
		return strings.NewReader(""), nil
	}
	start, err := m.zipDataOffset(ctx, section, archiveSize)
	if err != nil {
		return nil, err
	}
	if start > archiveSize || m.compressed > uint64(archiveSize-start) {
		return nil, fmt.Errorf("%w: %s extends beyond the archive", ErrBadArchive, m.Name)
	}

	var r io.Reader
	if m.method == zip.Store {
		if m.compressed != uint64(m.Size) {
			return nil, fmt.Errorf("%w: %s is stored with two sizes", ErrBadArchive, m.Name)
		}
		r = contextReader{ctx, section(start+offset, length)}
	} else {
		data := section(start, int64(m.compressed))
		if r, err = skipThenLimit(flate.NewReader(bufio.NewReaderSize(contextReader{ctx, data}, 64<<10)), offset, length); err != nil {
			return nil, err
		}
	}
	if offset == 0 && length == m.Size {
		r = &checksumReader{r: r, left: length, hash: crc32.NewIEEE(), want: m.crc32}
	}
	return r, nil
}

// zipDataOffset is behind the local header of the member, whose length only the
// header itself tells.
func (m *ArchiveMember) zipDataOffset(ctx context.Context, section ArchiveSection, archiveSize int64) (int64, error) {
	if start := m.data.Load(); start != 0 {
		return start, nil
	}
	if m.header < 0 || m.header > archiveSize-zipHeaderLen {
		return 0, fmt.Errorf("%w: %s starts outside the archive", ErrBadArchive, m.Name)
	}
	var header [zipHeaderLen]byte
	if _, err := io.ReadFull(contextReader{ctx, section(m.header, zipHeaderLen)}, header[:]); err != nil {
		return 0, err
	}
	if binary.LittleEndian.Uint32(header[:]) != zipHeaderSignature {
		return 0, fmt.Errorf("%w: %s has no header", ErrBadArchive, m.Name)
	}
	start := m.header + zipHeaderLen + int64(binary.LittleEndian.Uint16(header[26:])) + int64(binary.LittleEndian.Uint16(header[28:]))
	m.data.Store(start)
	return start, nil
}

func skipThenLimit(r io.Reader, skip, length int64) (io.Reader, error) {
	if _, err := io.CopyN(io.Discard, r, skip); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return io.LimitReader(r, length), nil
}

// checksumReader withholds the last bytes of a member whose checksum is wrong,
// so that its reader sees a short member rather than a damaged one.
type checksumReader struct {
	r    io.Reader
	left int64
	hash hash.Hash32
	want uint32
}

func (c *checksumReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.hash.Write(p[:n])
	if c.left -= int64(n); n > 0 && c.left <= 0 && c.hash.Sum32() != c.want {
		return 0, zip.ErrChecksum
	}
	return n, err
}
