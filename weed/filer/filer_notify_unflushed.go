package filer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The metadata log a shutdown could not flush is kept in the filer store and
// put back into the log buffer on the next start, before the filer serves, so
// peers and subscribers that had not read those events yet still get them.
const (
	KvKeyUnflushedMetaLog    = "filer.metaLog.unflushed.v1"
	unflushedMetaLogPartSize = 64 * 1024
)

// unflushedMetaLogKey scopes the kept log by address only once a peer has been
// seen on this filer's store: a store of its own stays this filer's under
// whatever address it restarts with.
func (f *Filer) unflushedMetaLogKey() string {
	if f.MetaAggregator != nil && f.MetaAggregator.storeShared.Load() {
		if key := f.scopedUnflushedMetaLogKey(); key != "" {
			return key
		}
	}
	return KvKeyUnflushedMetaLog
}

func (f *Filer) scopedUnflushedMetaLogKey() string {
	if f.Dlm == nil || f.Dlm.Host == "" {
		return ""
	}
	return KvKeyUnflushedMetaLog + "." + f.Dlm.Host.ToHttpAddress()
}

// restoredMetaLog holds the kept copies a start restored until the log buffer
// has flushed everything restored from them.
type restoredMetaLog struct {
	sync.Mutex
	parts       map[string]int
	tsNs        int64
	flushedTsNs int64
}

func unflushedMetaLogPartKey(key string, part int) []byte {
	return []byte(fmt.Sprintf("%s.part.%05d", key, part))
}

func (f *Filer) unflushedMetaLogParts(ctx context.Context, key string) (int, error) {
	value, err := f.Store.KvGet(ctx, []byte(key))
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(string(value))
}

// keepUnflushedMetaLog appends log records the flush gave up on to what this
// filer already keeps. The part count is written last, so a failure part way
// leaves the earlier kept log intact.
func (f *Filer) keepUnflushedMetaLog(buf []byte) error {
	if f.Store == nil {
		return fmt.Errorf("no filer store")
	}
	ctx := context.Background()
	// This shutdown's flushes and what it keeps now cover a copy restored at
	// the last start.
	f.restoredMetaLog.Lock()
	for key, parts := range f.restoredMetaLog.parts {
		f.deleteUnflushedMetaLog(ctx, key, parts)
	}
	f.restoredMetaLog.parts = nil
	f.restoredMetaLog.Unlock()
	key := f.unflushedMetaLogKey()
	parts, err := f.unflushedMetaLogParts(ctx, key)
	if errors.Is(err, ErrKvNotFound) {
		parts, err = 0, nil
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", key, err)
	}
	for len(buf) > 0 {
		n := len(buf)
		if n > unflushedMetaLogPartSize {
			n = unflushedMetaLogPartSize
		}
		if err := f.Store.KvPut(ctx, unflushedMetaLogPartKey(key, parts), buf[:n]); err != nil {
			return fmt.Errorf("write %s part %d: %w", key, parts, err)
		}
		parts++
		buf = buf[n:]
	}
	if err := f.Store.KvPut(ctx, []byte(key), []byte(strconv.Itoa(parts))); err != nil {
		return fmt.Errorf("write %s: %w", key, err)
	}
	return nil
}

func (f *Filer) readUnflushedMetaLog(ctx context.Context, key string) (data []byte, parts int, err error) {
	if parts, err = f.unflushedMetaLogParts(ctx, key); err != nil {
		return nil, 0, err
	}
	for i := 0; i < parts; i++ {
		part, err := f.Store.KvGet(ctx, unflushedMetaLogPartKey(key, i))
		if err != nil {
			return data, parts, fmt.Errorf("part %d: %w", i, err)
		}
		data = append(data, part...)
	}
	return data, parts, nil
}

func (f *Filer) deleteUnflushedMetaLog(ctx context.Context, key string, parts int) {
	if err := f.Store.KvDelete(ctx, []byte(key)); err != nil {
		glog.Warningf("delete %s: %v", key, err)
		return
	}
	for i := 0; i < parts; i++ {
		_ = f.Store.KvDelete(ctx, unflushedMetaLogPartKey(key, i))
	}
}

// noteMetaLogFlushed drops a restored copy once a flush covers its last entry.
func (f *Filer) noteMetaLogFlushed(stopTsNs int64) {
	f.restoredMetaLog.Lock()
	defer f.restoredMetaLog.Unlock()
	f.restoredMetaLog.flushedTsNs = max(f.restoredMetaLog.flushedTsNs, stopTsNs)
	f.dropRestoredMetaLogLocked()
}

func (f *Filer) dropRestoredMetaLogLocked() {
	r := &f.restoredMetaLog
	if len(r.parts) == 0 || r.flushedTsNs < r.tsNs {
		return
	}
	for key, parts := range r.parts {
		f.deleteUnflushedMetaLog(context.Background(), key, parts)
	}
	r.parts = nil
}

// replayUnflushedMetaLog puts the log kept by the last shutdown back into the
// log buffer with its original timestamps; the buffer flushes it as usual, and
// the kept copy stays until that flush lands.
func (f *Filer) replayUnflushedMetaLog() {
	ctx := context.Background()
	keys := []string{KvKeyUnflushedMetaLog}
	if scoped := f.scopedUnflushedMetaLogKey(); scoped != "" {
		keys = append(keys, scoped)
	}
	var entries []*filer_pb.LogEntry
	read := make(map[string]int)
	for _, key := range keys {
		data, parts, err := f.readUnflushedMetaLog(ctx, key)
		if errors.Is(err, ErrKvNotFound) && parts == 0 {
			continue
		}
		if err != nil {
			glog.Warningf("read unflushed metadata log %s: %v", key, err)
			if !errors.Is(err, ErrKvNotFound) {
				continue
			}
		}
		decoded, _, decodeErr := decodeLogRecords(data)
		if decodeErr != nil {
			glog.Warningf("unflushed metadata log %s: %d entries readable: %v", key, len(decoded), decodeErr)
		}
		entries = append(entries, decoded...)
		read[key] = parts
	}
	if len(read) == 0 {
		return
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].TsNs < entries[j].TsNs })
	f.restoredMetaLog.Lock()
	f.restoredMetaLog.parts, f.restoredMetaLog.tsNs = read, math.MaxInt64
	f.restoredMetaLog.Unlock()
	var lastTsNs int64
	for _, logEntry := range entries {
		logEntry.Offset = -1
		if err := f.LocalMetaLogBuffer.AddLogEntryToBuffer(logEntry); err != nil {
			glog.Warningf("restore metadata log entry %d: %v", logEntry.TsNs, err)
			continue
		}
		f.metaLogInflight.delivered(logEntry.TsNs)
		lastTsNs = logEntry.TsNs
	}
	f.restoredMetaLog.Lock()
	f.restoredMetaLog.tsNs = lastTsNs
	f.dropRestoredMetaLogLocked()
	f.restoredMetaLog.Unlock()
	glog.V(0).Infof("restored %d metadata log entries the last shutdown could not flush", len(entries))
}

// lastLogRecordEnd returns where the last record wholly inside buf[:n] ends,
// so a record cut by size is kept whole rather than from its middle.
func lastLogRecordEnd(buf []byte, n int) int {
	pos := 0
	for pos+4 <= n {
		end := pos + 4 + int(util.BytesToUint32(buf[pos:pos+4]))
		if end > n {
			break
		}
		pos = end
	}
	return pos
}
