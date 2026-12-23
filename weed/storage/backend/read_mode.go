package backend

import (
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
)

// ReadMode is how a volume's .dat is read, set once at startup by -dat.readMode.
type ReadMode int32

const (
	ReadModeBuffered ReadMode = iota
	ReadModeRandom
	ReadModeDontCache
	ReadModeDirect
)

var readModeNames = [...]string{"buffered", "random", "dontcache", "direct"}

func (m ReadMode) String() string {
	if m < 0 || int(m) >= len(readModeNames) {
		return fmt.Sprintf("ReadMode(%d)", int32(m))
	}
	return readModeNames[m]
}

func ParseReadMode(s string) (ReadMode, error) {
	for i, name := range readModeNames {
		if s == name {
			return ReadMode(i), nil
		}
	}
	return ReadModeBuffered, fmt.Errorf("unknown dat read mode %q, want one of %v", s, readModeNames)
}

var datReadMode atomic.Int32

// SetDatReadMode sets the mode volumes opened from now on read their .dat with.
func SetDatReadMode(s string) error {
	m, err := ParseReadMode(s)
	if err != nil {
		return err
	}
	if m != ReadModeBuffered && !readModeSupported {
		glog.Warningf("-dat.readMode=%s is Linux-only; reading buffered", m)
		m = ReadModeBuffered
	}
	datReadMode.Store(int32(m))
	for i, name := range readModeNames {
		v := 0.0
		if ReadMode(i) == m {
			v = 1
		}
		stats.VolumeServerDatReadModeGauge.WithLabelValues(name).Set(v)
	}
	return nil
}

func DatReadMode() ReadMode {
	return ReadMode(datReadMode.Load())
}

const (
	directAlign    = 4096
	directMaxChunk = 8 * 1024 * 1024
)

type datReader struct {
	mode     atomic.Int32
	direct   *os.File
	readOnly func() bool
}

// UseDatReadMode makes df a volume's .dat: its reads follow -dat.readMode and
// are counted, readOnly telling the volume state for the latency histogram.
func (df *DiskFile) UseDatReadMode(readOnly func() bool) {
	if df.File == nil || df.reader != nil {
		return
	}
	r := &datReader{readOnly: readOnly}
	m := DatReadMode()
	r.mode.Store(int32(m))
	switch m {
	case ReadModeRandom:
		if err := adviseRandom(df.File); err != nil {
			df.fallback(r, m, "advise", err)
		}
	case ReadModeDirect:
		if d, err := openDirect(df.fullFilePath); err != nil {
			df.fallback(r, m, "open", err)
		} else {
			r.direct = d
		}
	}
	df.reader = r
}

var fallbackWarned sync.Map

func (df *DiskFile) fallback(r *datReader, m ReadMode, reason string, err error) {
	if !r.mode.CompareAndSwap(int32(m), int32(ReadModeBuffered)) {
		return
	}
	stats.VolumeServerDatReadFallbackCounter.WithLabelValues(m.String(), reason).Inc()
	if _, warned := fallbackWarned.LoadOrStore(m.String()+"/"+reason, true); !warned {
		glog.Warningf("dat read mode %s unavailable (%s) for %s: %v; reading buffered", m, reason, df.fullFilePath, err)
	} else {
		glog.V(1).Infof("dat read mode %s unavailable (%s) for %s: %v; reading buffered", m, reason, df.fullFilePath, err)
	}
}

// readAtMode reads f, df's file or a snapshot of it, following r's mode.
func (df *DiskFile) readAtMode(f *os.File, r *datReader, p []byte, off int64) (n int, err error) {
	start := time.Now()
	m := ReadMode(r.mode.Load())
	switch m {
	case ReadModeDontCache:
		var unsupported bool
		n, unsupported, err = readDontCache(f, p, off)
		if unsupported {
			df.fallback(r, m, "unsupported", err)
			m = ReadModeBuffered
			n, err = f.ReadAt(p, off)
		}
	case ReadModeDirect:
		var unsupported bool
		n, unsupported, err = readDirect(r.direct, p, off)
		if unsupported {
			df.fallback(r, m, "unsupported", err)
			m = ReadModeBuffered
			n, err = f.ReadAt(p, off)
		}
	default:
		n, err = f.ReadAt(p, off)
	}
	state := "writable"
	if r.readOnly != nil && r.readOnly() {
		state = "readonly"
	}
	stats.VolumeServerDatReadBytesCounter.WithLabelValues(m.String()).Add(float64(n))
	stats.VolumeServerDatReadHistogram.WithLabelValues(m.String(), state).Observe(time.Since(start).Seconds())
	return
}

// directSpan maps [off, off+n) onto the directAlign-aligned range covering it.
func directSpan(off int64, n int) (alignedOff int64, alignedLen int) {
	alignedOff = off &^ (directAlign - 1)
	end := (off + int64(n) + directAlign - 1) &^ (directAlign - 1)
	return alignedOff, int(end - alignedOff)
}

func misalign(b []byte) uintptr {
	return uintptr(unsafe.Pointer(unsafe.SliceData(b))) & (directAlign - 1)
}

func alignedBuffer(size int) (buf []byte, free func()) {
	b := mem.Allocate(size)
	if misalign(b) == 0 {
		return b, func() { mem.Free(b) }
	}
	mem.Free(b)
	b = make([]byte, size+directAlign)
	shift := int((directAlign - misalign(b)) & (directAlign - 1))
	return b[shift : shift+size], func() {}
}

// readAligned fills p from [off, off+len(p)) through read, which is handed only
// directAlign-aligned offsets, lengths and buffers. A short read means EOF.
func readAligned(read func(buf []byte, off int64) (int, error), p []byte, off int64) (n int, err error) {
	for n < len(p) {
		pos := off + int64(n)
		want := min(len(p)-n, directMaxChunk)
		alignedOff, alignedLen := directSpan(pos, want)
		buf, free := alignedBuffer(alignedLen)
		got, rerr := read(buf, alignedOff)
		skip := int(pos - alignedOff)
		if got > skip {
			n += copy(p[n:], buf[skip:min(got, skip+want)])
		}
		free()
		if rerr != nil {
			return n, rerr
		}
		if got < skip+want && n < len(p) {
			return n, io.EOF
		}
	}
	return n, nil
}
