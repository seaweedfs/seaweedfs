// sftp_helpers.go
package sftpd

import (
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/pkg/sftp"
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
}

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
	if flags.Size {
		if err := w.tmpFile.Truncate(int64(attrs.Size)); err != nil {
			return true, err
		}
		w.appendFrom = min(w.appendFrom, int64(attrs.Size))
		w.dataEnd = min(w.dataEnd, int64(attrs.Size))
		flags.Size = false
	}
	w.changed = true // the upload on close applies it
	w.setStats = append(w.setStats, fileStat{flags: flags, attrs: attrs})
	return true, nil
}

func (w *SeaweedSftpFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.changed = true
	n, err := w.tmpFile.WriteAt(p, w.offset)
	w.offset += int64(n)
	if n > 0 {
		w.dataEnd = max(w.dataEnd, w.offset)
	}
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
		w.dataEnd = max(w.dataEnd, off+int64(n))
	}
	return n, err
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
	for _, st := range w.setStats {
		if st.flags.Permissions {
			mode = st.attrs.FileMode().Perm()
		}
	}

	stats := w.setStats
	if info.Size() > w.dataEnd {
		stats = append(stats, fileStat{flags: sftp.FileAttrFlags{Size: true}, attrs: &sftp.FileStat{Size: uint64(info.Size())}})
	}
	// Stream the file to the absolute path (after HomeDir translation)
	return w.fs.putFile(w.absPath, io.LimitReader(w.tmpFile, w.dataEnd), w.fs.user, mode, stats)
}
