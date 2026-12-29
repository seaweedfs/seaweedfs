package backend

import (
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

var (
	_ BackendStorageFile = &DiskFile{}
)

const isMac = runtime.GOOS == "darwin"

type DiskFile struct {
	File         *os.File
	fullFilePath string
	fileSize     int64
	modTime      time.Time
	reader       *datReader
	reads        *DiskReads
}

func NewDiskFile(f *os.File) *DiskFile {
	stat, err := f.Stat()
	if err != nil {
		glog.Fatalf("stat file %s: %v", f.Name(), err)
	}
	offset := stat.Size()
	if offset%NeedlePaddingSize != 0 {
		offset = offset + (NeedlePaddingSize - offset%NeedlePaddingSize)
	}

	return &DiskFile{
		fullFilePath: f.Name(),
		File:         f,
		fileSize:     offset,
		modTime:      stat.ModTime(),
		reads:        DiskReadsOf(filepath.Dir(f.Name())),
	}
}

// OsFile returns the local file behind b, or nil when b is not a local disk file.
func OsFile(b BackendStorageFile) *os.File {
	if df, ok := b.(*DiskFile); ok {
		return df.File
	}
	return nil
}

func (df *DiskFile) ReadAt(p []byte, off int64) (n int, err error) {
	if df.File == nil {
		return 0, os.ErrClosed
	}
	return df.readAt(df.File, df.reader, p, off)
}

func (df *DiskFile) readAt(f *os.File, r *datReader, p []byte, off int64) (n int, err error) {
	if err = df.reads.Begin(); err != nil {
		return 0, err
	}
	defer df.reads.End()
	if r != nil && off >= 0 && int64(len(p)) <= math.MaxInt64-directAlign-off {
		n, err = df.readAtMode(f, r, p, off)
	} else {
		n, err = f.ReadAt(p, off)
	}
	if err == io.EOF && n == len(p) {
		err = nil
	}
	return
}

// Snapshot returns a reader of df's file as it is now, reading as df does
// (-dat.readMode included). Unlike df, it is safe to read with no lock held
// while df is closed: its reads then fail. The caller holds what keeps df
// open while Snapshot runs. Nil when df is closed.
func (df *DiskFile) Snapshot() io.ReaderAt {
	if df.File == nil {
		return nil
	}
	return &diskSnapshot{df: df, f: df.File, r: df.reader}
}

type diskSnapshot struct {
	df *DiskFile
	f  *os.File
	r  *datReader
}

func (s *diskSnapshot) ReadAt(p []byte, off int64) (int, error) {
	return s.df.readAt(s.f, s.r, p, off)
}

func (df *DiskFile) WriteAt(p []byte, off int64) (n int, err error) {
	if df.File == nil {
		return 0, os.ErrClosed
	}
	n, err = df.File.WriteAt(p, off)
	if err == nil {
		waterMark := off + int64(n)
		if waterMark > df.fileSize {
			df.fileSize = waterMark
			df.modTime = time.Now()
		}
	}
	return
}

func (df *DiskFile) Write(p []byte) (n int, err error) {
	return df.WriteAt(p, df.fileSize)
}

func (df *DiskFile) Truncate(off int64) error {
	if df.File == nil {
		return os.ErrClosed
	}
	err := df.File.Truncate(off)
	if err == nil {
		df.fileSize = off
		df.modTime = time.Now()
	}
	return err
}

func (df *DiskFile) Close() error {
	if df.File == nil {
		return nil
	}
	err := df.Sync()
	var err1 error
	if df.File != nil {
		// always try to close
		err1 = df.File.Close()
	}
	if df.reader != nil && df.reader.direct != nil {
		df.reader.direct.Close()
	}
	// assume closed
	df.File = nil
	if err != nil {
		return err
	}
	if err1 != nil {
		return err1
	}
	return nil
}

func (df *DiskFile) GetStat() (datSize int64, modTime time.Time, err error) {
	if df.File == nil {
		err = os.ErrClosed
	}
	return df.fileSize, df.modTime, err
}

func (df *DiskFile) Name() string {
	return df.fullFilePath
}

func (df *DiskFile) Fd() uintptr {
	if df.File == nil {
		return ^uintptr(0)
	}
	return df.File.Fd()
}

func (df *DiskFile) Sync() error {
	if df.File == nil {
		return os.ErrClosed
	}
	if isMac {
		return nil
	}
	return df.File.Sync()
}
