// sftp_helpers.go
package sftpd

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// FileInfo implements os.FileInfo.
type FileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
	isDir   bool
}

func (fi *FileInfo) Name() string       { return fi.name }
func (fi *FileInfo) Size() int64        { return fi.size }
func (fi *FileInfo) Mode() os.FileMode  { return fi.mode }
func (fi *FileInfo) ModTime() time.Time { return fi.modTime }
func (fi *FileInfo) IsDir() bool        { return fi.isDir }
func (fi *FileInfo) Sys() interface{}   { return nil }

// bufferReader wraps a byte slice to io.ReaderAt.
type bufferReader struct {
	b []byte
	i int64
}

// listerat implements sftp.ListerAt.
type listerat []os.FileInfo

func (l listerat) ListAt(ls []os.FileInfo, offset int64) (int, error) {
	if offset >= int64(len(l)) {
		return 0, io.EOF
	}
	n := copy(ls, l[offset:])
	if n < len(ls) {
		return n, io.EOF
	}
	return n, nil
}

// SeaweedSftpFileWriter buffers writes and flushes on Close.
type SeaweedSftpFileWriter struct {
	fs          *SftpServer
	req         *sftp.Request
	absPath     string // Absolute path after HomeDir translation
	mu          sync.Mutex
	tmpFile     *os.File
	permissions os.FileMode
	uid         uint32
	gid         uint32
	offset      int64
	closed      bool
	setStats    []fileStat // attributes set while the upload buffered
	// changed is set by every write and setstat; with
	// skipUploadIfUnchanged, Close uploads only when it is set.
	changed               bool
	skipUploadIfUnchanged bool
	// readErr, when set, is returned by every read: the user may write the
	// file but not read it.
	readErr error
	// With APPEND, writes below appendFrom are refused. Offsets are kept:
	// pkg/sftp may run pipelined writes in any order.
	append     bool
	appendFrom int64
	// dataEnd is where the copied and written bytes end. Past it, up to the
	// temp file's size, the file is a hole that Close does not upload.
	dataEnd int64
	// A session can end with the handle still open (a dropped connection, a
	// client crash); pkg/sftp then reports it through TransferError before
	// Close. Close keeps the upload only when it changed no byte the file had
	// at open (dropUnsafe), only while the path still holds what it held at
	// open (opened), and only up to prefixEnd: the bytes written from
	// keepFrom, the file's size at open, without a gap. ahead holds the writes
	// past a gap, which pkg/sftp's parallel workers can leave, sorted by
	// offset.
	dropped error
	// opened is what the path held at open: nil for a new file, including
	// an exclusive create, which never saw its placeholder as stored.
	opened     *filer_pb.Entry
	exclusive  bool
	dropUnsafe bool
	keepFrom   int64
	prefixEnd  int64
	ahead      []span
}

type span struct{ off, end int64 }

// maxAhead bounds the writes kept past a gap; when full, the farthest is
// forgotten. A dropped session then keeps a shorter prefix, never one with a
// gap.
const maxAhead = 1024

type fileStat struct {
	flags sftp.FileAttrFlags
	attrs *sftp.FileStat
}

func (fs *SftpServer) trackUpload(w *SeaweedSftpFileWriter) {
	fs.uploadsMu.Lock()
	defer fs.uploadsMu.Unlock()
	if fs.uploads == nil {
		fs.uploads = make(map[string][]*SeaweedSftpFileWriter)
	}
	fs.uploads[w.absPath] = append(fs.uploads[w.absPath], w)
}

func (fs *SftpServer) untrackUpload(w *SeaweedSftpFileWriter) {
	fs.uploadsMu.Lock()
	defer fs.uploadsMu.Unlock()
	open := slices.DeleteFunc(fs.uploads[w.absPath], func(o *SeaweedSftpFileWriter) bool { return o == w })
	if len(open) == 0 {
		delete(fs.uploads, w.absPath)
	} else {
		fs.uploads[w.absPath] = open
	}
}

// openUpload returns the upload open on absPath. A setstat names only the
// path, so with several uploads open there it cannot tell which one it is for.
func (fs *SftpServer) openUpload(absPath string) *SeaweedSftpFileWriter {
	fs.uploadsMu.Lock()
	defer fs.uploadsMu.Unlock()
	if open := fs.uploads[absPath]; len(open) == 1 {
		return open[0]
	}
	return nil
}

// setStat takes an fsetstat on the handle of a buffering upload, whose entry
// may not exist yet: a size cuts the buffered bytes, the rest is applied once
// the upload is stored. It does not handle it once the upload has closed.
func (w *SeaweedSftpFileWriter) setStat(flags sftp.FileAttrFlags, attrs *sftp.FileStat) (handled bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false, nil
	}
	if err := w.fs.checkOwnerStat(w.ownerOver(w.opened), flags, attrs); err != nil {
		return true, err
	}
	// anyone else named the owner that the upload keeps by itself
	flags.UidGid = flags.UidGid && w.fs.currentPrincipal().Superuser()
	attrs = w.withoutForeignSetID(attrs, w.opened)
	if flags.Size {
		if err := w.tmpFile.Truncate(int64(attrs.Size)); err != nil {
			return true, err
		}
		w.appendFrom = min(w.appendFrom, int64(attrs.Size))
		w.dataEnd = min(w.dataEnd, int64(attrs.Size))
		w.noteTruncate(int64(attrs.Size))
		flags.Size = false
	}
	w.changed = true // the upload on close applies it
	w.setStats = append(w.setStats, fileStat{flags: flags, attrs: attrs})
	return true, nil
}

// ownerOver returns the attributes with the owner the upload has once stored
// over existing: the owner of that file, or the user for a new one.
func (w *SeaweedSftpFileWriter) ownerOver(existing *filer_pb.Entry) *filer_pb.FuseAttributes {
	if existing != nil {
		return existing.GetAttributes()
	}
	return &filer_pb.FuseAttributes{Uid: w.uid, Gid: w.gid}
}

// withoutForeignSetID returns attrs without the setuid and setgid bits that the
// user's content may not get, as after a write(2) on Linux: on a file of
// another user neither, on one of another group not setgid.
func (w *SeaweedSftpFileWriter) withoutForeignSetID(attrs *sftp.FileStat, existing *filer_pb.Entry) *sftp.FileStat {
	p, owner := w.fs.currentPrincipal(), w.ownerOver(existing)
	var foreign uint32
	switch {
	case p == nil:
		foreign = 06000
	case p.Superuser():
	case p.Uid() != owner.GetUid():
		foreign = 06000
	case p.Gid() != owner.GetGid():
		foreign = 02000
	}
	if attrs.Mode&foreign == 0 {
		return attrs
	}
	cleared := *attrs
	cleared.Mode &^= foreign
	return &cleared
}

// stat applies the buffering upload to entry: the size written so far and
// the attributes set on the handle, as Close would store them, and reports
// whether it did. An upload Close would skip leaves entry as stored, and so
// does one that has closed.
func (w *SeaweedSftpFileWriter) stat(entry *filer_pb.Entry) (filled bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.skipUploadIfUnchanged && !w.changed {
		return false, nil
	}
	info, err := w.tmpFile.Stat()
	if err != nil {
		return false, err
	}
	if mode := os.FileMode(entry.Attributes.FileMode); mode.Perm() == 0 {
		entry.Attributes.FileMode = uint32(mode | w.permissions)
	}
	for _, st := range w.setStats {
		applyFileStat(entry, st.flags, st.attrs)
	}
	entry.Attributes.FileSize = uint64(info.Size())
	return true, nil
}

func (w *SeaweedSftpFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.changed = true
	n, err := w.tmpFile.WriteAt(p, w.offset)
	if n > 0 {
		w.noteWrite(w.offset, int64(n))
	}
	w.offset += int64(n)
	return n, err
}

func (w *SeaweedSftpFileWriter) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.append && off < w.appendFrom {
		return 0, fmt.Errorf("append to %s: write at offset %d is below the end of the file", w.req.Filepath, off)
	}
	w.changed = true
	n, err := w.tmpFile.WriteAt(p, off)
	if n > 0 {
		w.noteWrite(off, int64(n))
	}
	return n, err
}

// noteWrite records n bytes written at off. Called with mu held.
func (w *SeaweedSftpFileWriter) noteWrite(off, n int64) {
	end := off + n
	w.dataEnd = max(w.dataEnd, end)
	if off < w.keepFrom {
		w.dropUnsafe = true
		return
	}
	if off > w.prefixEnd {
		// Join the write with the spans it touches, so a run of writes
		// past the gap takes one entry.
		i, _ := slices.BinarySearchFunc(w.ahead, off, func(s span, off int64) int { return cmp.Compare(s.off, off) })
		if i > 0 && w.ahead[i-1].end >= off {
			i--
			w.ahead[i].end = max(w.ahead[i].end, end)
		} else if i < len(w.ahead) && w.ahead[i].off <= end {
			w.ahead[i].off, w.ahead[i].end = off, max(w.ahead[i].end, end)
		} else {
			if len(w.ahead) == maxAhead {
				if i == maxAhead {
					return
				}
				w.ahead = w.ahead[:maxAhead-1]
			}
			w.ahead = slices.Insert(w.ahead, i, span{off, end})
		}
		j := i + 1
		for ; j < len(w.ahead) && w.ahead[j].off <= w.ahead[i].end; j++ {
			w.ahead[i].end = max(w.ahead[i].end, w.ahead[j].end)
		}
		w.ahead = slices.Delete(w.ahead, i+1, j)
		return
	}
	w.prefixEnd = max(w.prefixEnd, end)
	i := 0
	for ; i < len(w.ahead) && w.ahead[i].off <= w.prefixEnd; i++ {
		w.prefixEnd = max(w.prefixEnd, w.ahead[i].end)
	}
	w.ahead = slices.Delete(w.ahead, 0, i)
}

// noteTruncate records a cut of the buffered bytes to size: what lay past it
// is gone, what lies before it stays. Called with mu held.
func (w *SeaweedSftpFileWriter) noteTruncate(size int64) {
	w.dropUnsafe = w.dropUnsafe || size < w.keepFrom
	w.prefixEnd = min(w.prefixEnd, size)
	w.ahead = slices.DeleteFunc(w.ahead, func(s span) bool { return s.off >= size })
	if n := len(w.ahead); n > 0 {
		w.ahead[n-1].end = min(w.ahead[n-1].end, size)
	}
}

// TransferError implements pkg/sftp's TransferError: the session ended with
// this handle open, and the Close that follows is not the client's.
func (w *SeaweedSftpFileWriter) TransferError(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.dropped = err
}

// ReadAt reads the file as written so far. Unless the open truncated it, that
// starts as the file's existing content.
func (w *SeaweedSftpFileWriter) ReadAt(p []byte, off int64) (int, error) {
	if w.readErr != nil {
		return 0, w.readErr
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.tmpFile.ReadAt(p, off)
}

func (w *SeaweedSftpFileWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	defer w.fs.untrackUpload(w)
	w.closed = true
	defer os.Remove(w.tmpFile.Name()) // Clean up temp file
	defer w.tmpFile.Close()

	if w.skipUploadIfUnchanged && !w.changed {
		return nil
	}

	info, err := w.tmpFile.Stat()
	if err != nil {
		return err
	}
	if w.dropped != nil {
		kept, err := w.keepDropped(info.Size())
		if err != nil {
			glog.Errorf("sftp: session ended during the upload of %s (%v): %s: %v", w.absPath, w.dropped, kept, err)
		} else {
			glog.Warningf("sftp: session ended during the upload of %s (%v): %s", w.absPath, w.dropped, kept)
		}
		return err
	}
	return w.upload(info.Size(), w.setStats)
}

// keepDropped stores what a handle the session left open may keep, and says
// what that was. The client never finished: keep the old file rather than
// half of an overwrite, and new bytes only up to their first gap, so a
// resume continues from bytes that are all there. A new file with nothing
// to keep is not created, unless an exclusive create already stored it.
// Called with mu held.
func (w *SeaweedSftpFileWriter) keepDropped(size int64) (string, error) {
	if w.exclusive {
		return "discarding the writes; the exclusive create's empty file stays as it is", nil
	}
	stored, err := w.fs.checkWritable(w.absPath)
	if err != nil {
		return "keeping nothing", err
	}
	if !proto.Equal(stored, w.opened) {
		return "the file changed since the open, keeping nothing", nil
	}
	// Times the client set describe the finished file; on what is kept they
	// would make a sync tool take it for that.
	stats := withoutTimes(w.setStats)
	if w.dropUnsafe || w.prefixEnd == w.keepFrom {
		if stored == nil || len(stats) == 0 {
			return "keeping the path as it was", nil
		}
		for _, st := range stats {
			applyFileStat(stored, st.flags, st.attrs)
		}
		// stored equals w.opened, so only the attributes change; they apply
		// only while the path still holds what was checked above.
		dir, _ := util.FullPath(w.absPath).DirAndName()
		if err := w.fs.updateEntry(dir, stored, w.opened); errors.Is(err, errEntryChanged) {
			return fmt.Sprintf("the file changed since the open (%v), keeping nothing", err), nil
		} else if err != nil {
			return "keeping the file's content as it was, but not the attributes set on the handle", err
		}
		return "keeping the file's content as it was", nil
	}
	if err := w.upload(w.prefixEnd, stats); err != nil {
		return fmt.Sprintf("failed to keep its first %d of %d bytes", w.prefixEnd, size), err
	}
	return fmt.Sprintf("keeping its first %d of %d bytes", w.prefixEnd, size), nil
}

// upload stores the first size bytes of the temp file with stats. Called
// with mu held.
func (w *SeaweedSftpFileWriter) upload(size int64, stats []fileStat) error {
	dataEnd := min(w.dataEnd, size)
	if _, err := w.tmpFile.Seek(0, io.SeekStart); err != nil {
		return err
	}

	// The parent may have been removed while the upload buffered.
	if err := w.fs.requireParentDir(w.absPath); err != nil {
		return err
	}
	existing, err := w.fs.checkWritable(w.absPath)
	if err != nil {
		return err
	}
	// Like open(2) on an existing file, an overwrite keeps the file's mode;
	// a zero mode is an entry written without one.
	mode := w.permissions
	if perm := os.FileMode(existing.GetAttributes().GetFileMode()).Perm(); perm != 0 {
		mode = perm
	}
	stats = slices.Clone(stats)
	for i, st := range stats {
		// the file may have gone to another user or group since the setstat
		stats[i].attrs = w.withoutForeignSetID(st.attrs, existing)
		if st.flags.Permissions {
			mode = st.attrs.FileMode().Perm()
		}
	}
	// and its owner, unless the client set one on the handle
	if existing != nil {
		owner := fileStat{flags: sftp.FileAttrFlags{UidGid: true}, attrs: &sftp.FileStat{UID: existing.GetAttributes().GetUid(), GID: existing.GetAttributes().GetGid()}}
		stats = append([]fileStat{owner}, stats...)
	}

	if size > dataEnd {
		stats = append(slices.Clip(stats), fileStat{flags: sftp.FileAttrFlags{Size: true}, attrs: &sftp.FileStat{Size: uint64(size)}})
	}
	// Stream the file to the absolute path (after HomeDir translation)
	return w.fs.putFile(w.absPath, io.LimitReader(w.tmpFile, dataEnd), w.fs.currentPrincipal(), mode, stats)
}

// withoutTimes returns stats without the access and modification times, and
// without the stats left with nothing to set.
func withoutTimes(stats []fileStat) []fileStat {
	var kept []fileStat
	for _, st := range stats {
		st.flags.Acmodtime = false
		if st.flags != (sftp.FileAttrFlags{}) {
			kept = append(kept, st)
		}
	}
	return kept
}
