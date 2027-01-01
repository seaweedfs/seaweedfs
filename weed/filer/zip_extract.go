package filer

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/klauspost/compress/s2"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	// ZipExtractMaxMembers bounds how many members one archive write fans out to.
	ZipExtractMaxMembers = 100000
	// ZipExtractMaxBytes bounds the total uncompressed bytes one archive may declare.
	ZipExtractMaxBytes = int64(1) << 40 // 1 TiB

	// ZipExtractMaxArchiveBytes bounds the compressed bytes one archive may
	// spool to local disk when the caller passes no tighter limit. It matches
	// the TUS default max upload size.
	ZipExtractMaxArchiveBytes = int64(5) << 30 // 5 GiB

)

// zipSpoolMemoryLimit caps how much of one archive is buffered in memory
// before the spool falls through to a temp file. It is a var rather than a
// const so tests can shrink it: exercising the temp-file path with the real
// 32 MiB threshold allocates hundreds of MiB, which tips the 32-bit test
// binary over its 4 GiB address space.
var zipSpoolMemoryLimit int64 = 32 << 20 // 32 MiB

// ErrZipTooLarge marks a spool failure caused by the body exceeding the
// caller's size limit, so handlers can answer 4xx instead of 5xx.
var ErrZipTooLarge = errors.New("upload too large")

// ZipSpoolCharge is how much memory the spool of an archive of the declared
// length takes, or may take when the length is unknown (negative).
func ZipSpoolCharge(declared int64) int64 {
	return min(util.CountedUploadSize(declared, zipSpoolMemoryLimit), zipSpoolMemoryLimit)
}

// ZipExtractUploadCharge is util.GatewayUploadCharge for an archive that is
// extracted: its spool, and the chunk buffers of the member being written. A
// member inflates to more than the client sent, so it takes at least one chunk.
func ZipExtractUploadCharge(declared, chunk, limit int64) int64 {
	charge := ZipSpoolCharge(declared) + max(util.GatewayUploadCharge(declared, chunk, 0), chunk)
	if limit > 0 {
		charge = min(charge, max(limit/2, 1))
	}
	return charge
}

// WithZipMemberCharge leaves the members of a spooled archive of size bytes the
// part of the recorded upload charge that the spool does not hold. A temp file
// holds none of it. Only the spooled size tells: the body can be longer than the
// archive.
func WithZipMemberCharge(ctx context.Context, size int64) context.Context {
	charged, ok := util.UploadCharge(ctx)
	if !ok || size > zipSpoolMemoryLimit {
		return ctx
	}
	return util.WithUploadCharge(ctx, charged-size)
}

// SpoolZipReader buffers r into a seekable source for zip.NewReader: memory for
// small archives, a temp file otherwise. At most maxArchiveBytes are buffered;
// a non-positive limit falls back to ZipExtractMaxArchiveBytes. The returned
// cleanup releases the spool.
func SpoolZipReader(r io.Reader, maxArchiveBytes int64) (ra io.ReaderAt, n int64, cleanup func(), err error) {
	if maxArchiveBytes <= 0 {
		maxArchiveBytes = ZipExtractMaxArchiveBytes
	}
	return SpoolReader(r, zipSpoolMemoryLimit, maxArchiveBytes)
}

// SpoolReader buffers at most maxBytes of r, up to memoryLimit in memory and
// more in a temp file, and fails with ErrZipTooLarge for a longer r. The returned
// cleanup releases the spool.
func SpoolReader(r io.Reader, memoryLimit, maxBytes int64) (ra io.ReaderAt, n int64, cleanup func(), err error) {
	nop := func() {}
	head, err := io.ReadAll(io.LimitReader(r, min(memoryLimit, maxBytes)+1))
	if err != nil {
		return nil, 0, nop, err
	}
	if int64(len(head)) > maxBytes {
		return nil, 0, nop, fmt.Errorf("%w: exceeds %d bytes", ErrZipTooLarge, maxBytes)
	}
	if int64(len(head)) <= memoryLimit {
		return bytes.NewReader(head), int64(len(head)), nop, nil
	}
	f, err := os.CreateTemp("", "seaweedfs-upload-*")
	if err != nil {
		return nil, 0, nop, err
	}
	cleanup = func() {
		name := f.Name()
		f.Close()
		os.Remove(name)
	}
	if _, err = f.Write(head); err == nil {
		var rest int64
		// One byte past the limit so an oversized body errors out instead
		// of being silently truncated.
		if rest, err = io.Copy(f, io.LimitReader(r, maxBytes+1-int64(len(head)))); err == nil {
			n = int64(len(head)) + rest
		}
	}
	if err == nil && n > maxBytes {
		err = fmt.Errorf("%w: exceeds %d bytes", ErrZipTooLarge, maxBytes)
	}
	if err != nil {
		cleanup()
		return nil, 0, nop, err
	}
	return f, n, cleanup, nil
}

// OpenZip opens an archive of size bytes that is within the limits. Its entries
// are counted first: archive/zip keeps all that an archive has or claims to have.
func OpenZip(ra io.ReaderAt, size int64) (*zip.Reader, error) {
	if err := walkZipDirectory(&archiveSource{ra: ra, left: archiveMaxDirectoryBytes}, size, nil); err != nil {
		return nil, fmt.Errorf("zip archive: %w", err)
	}
	source := &archiveSource{ra: ra, left: archiveMaxDirectoryBytes}
	zr, err := zip.NewReader(source, size)
	if err != nil {
		return nil, err
	}
	source.opened = true
	if err := CheckZipLimits(zr, size); err != nil {
		return nil, err
	}
	return zr, nil
}

// CheckZipLimits enforces the member-count and total-size caps on an opened
// archive of archiveSize bytes. Members do not share data, so together they are
// not larger than the archive either.
func CheckZipLimits(zr *zip.Reader, archiveSize int64) error {
	if len(zr.File) > ZipExtractMaxMembers {
		return fmt.Errorf("zip archive has %d members, limit %d", len(zr.File), ZipExtractMaxMembers)
	}
	var total, compressed uint64
	for _, f := range zr.File {
		if f.UncompressedSize64 > uint64(ZipExtractMaxBytes)-total {
			return fmt.Errorf("zip archive uncompressed size exceeds %d bytes", ZipExtractMaxBytes)
		}
		total += f.UncompressedSize64
		if f.CompressedSize64 > uint64(archiveSize)-compressed {
			return fmt.Errorf("zip archive of %d bytes has members that are larger", archiveSize)
		}
		compressed += f.CompressedSize64
	}
	return nil
}

// tarMaxOverheadBytes bounds what a tar holds besides the data of its members:
// their headers, extension records and padding.
var tarMaxOverheadBytes = int64(1) << 30 // 1 GiB

var (
	gzipMagic   = []byte{0x1f, 0x8b}
	snappyMagic = []byte{0xff, 0x06, 0x00, 0x00}
)

// IsTarArchive reports whether an archive is a tar, plain, gzipped or in the
// snappy/S2 framing.
func IsTarArchive(ctx context.Context, ra io.ReaderAt, size int64) bool {
	head := make([]byte, 4)
	ra.ReadAt(head, 0)
	if bytes.HasPrefix(head, gzipMagic) || bytes.HasPrefix(head, snappyMagic) {
		return true
	}
	// The oldest tars have no magic, only a header checksum.
	capped := &cappedReader{r: io.NewSectionReader(ra, 0, size), left: tarMaxOverheadBytes}
	_, err := tar.NewReader(contextReader{ctx, capped}).Next()
	if err == io.EOF && size > 0 {
		// Zeros are an empty tar, unless a zip follows them.
		_, _, zipErr := readZipEnd(ra, size)
		return zipErr != nil
	}
	return err == nil
}

// OpenTarArchive returns the uncompressed bytes of a tar archive, until ctx ends.
func OpenTarArchive(ctx context.Context, ra io.ReaderAt, size int64) (io.Reader, error) {
	r := bufio.NewReader(contextReader{ctx, io.NewSectionReader(ra, 0, size)})
	head, _ := r.Peek(4)
	switch {
	case bytes.HasPrefix(head, gzipMagic):
		return gzip.NewReader(r)
	case bytes.HasPrefix(head, snappyMagic):
		return s2.NewReader(r), nil
	}
	return r, nil
}

// cappedReader fails instead of reading more than left bytes.
type cappedReader struct {
	r    io.Reader
	left int64
}

func (c *cappedReader) Read(p []byte) (int, error) {
	// One byte more tells the end of the archive from too much of it.
	n, err := c.r.Read(p[:min(int64(len(p)), c.left+1)])
	if c.left -= int64(n); c.left < 0 {
		c.left = -1
		return 0, fmt.Errorf("tar archive has more than %d bytes besides the data of its members", tarMaxOverheadBytes)
	}
	return n, err
}

// contextReader fails once its context has ended.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (c contextReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// CheckTarLimits reads a tar archive to its end and enforces the caps of
// CheckZipLimits, so a damaged or oversized one is refused before any member is
// written.
func CheckTarLimits(ctx context.Context, r io.Reader) error {
	capped := &cappedReader{r: r, left: tarMaxOverheadBytes}
	tr := tar.NewReader(capped)
	var total int64
	for members := 1; ; members++ {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if members > ZipExtractMaxMembers {
			return fmt.Errorf("tar archive has more than %d members", ZipExtractMaxMembers)
		}
		if header.Size < 0 {
			return fmt.Errorf("tar member %q has a negative size", header.Name)
		}
		if header.Size > ZipExtractMaxBytes-total {
			return fmt.Errorf("tar archive uncompressed size exceeds %d bytes", ZipExtractMaxBytes)
		}
		total += header.Size
		// Only what is read here is data: a directory has none, whatever size
		// it declares, and the holes of a sparse member are not in the archive.
		// Next would skip those unchecked.
		overhead := capped.left
		capped.left = header.Size
		if _, err := io.Copy(io.Discard, contextReader{ctx, tr}); err != nil {
			return err
		}
		capped.left = overhead
	}
	// A compressed stream reports truncation or corruption only at its end.
	padding, err := io.Copy(io.Discard, io.LimitReader(capped, zipSpoolMemoryLimit+1))
	if err == nil && padding > zipSpoolMemoryLimit {
		err = fmt.Errorf("tar archive has more than %d bytes after its end", zipSpoolMemoryLimit)
	}
	return err
}

// SanitizeZipMemberName converts a zip member name into a relative filer path.
// ok=false means the member must be skipped: absolute or escaping paths,
// non-regular files such as symlinks and devices.
func SanitizeZipMemberName(f *zip.File) (name string, ok bool) {
	mode := f.FileInfo().Mode()
	if mode&(os.ModeSymlink|os.ModeDevice|os.ModeNamedPipe|os.ModeSocket) != 0 {
		return "", false
	}
	return SanitizeMemberName(f.Name)
}

// SanitizeMemberName applies the path rules of SanitizeZipMemberName to the
// name of an archive member.
func SanitizeMemberName(member string) (name string, ok bool) {
	name = strings.TrimSuffix(strings.ReplaceAll(member, "\\", "/"), "/")
	if name == "" || strings.HasPrefix(name, "/") {
		return "", false
	}
	for _, seg := range strings.Split(name, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.ContainsRune(seg, '\x00') {
			return "", false
		}
	}
	// filepath.IsLocal is the check static analysis recognizes: no element may
	// be "." or "..", the path may not be absolute or empty, and on Windows it
	// may not be a reserved name.
	if !filepath.IsLocal(name) {
		return "", false
	}
	return name, true
}
