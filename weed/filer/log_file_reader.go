package filer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// LogChunkLocator finds a log chunk's volume, and forgets the cached location
// after a failed read. A MasterClient is one.
type LogChunkLocator interface {
	GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType
	CacheInvalidator
}

// sharedLogCache holds decoded log chunks for readers outside a filer, which
// keeps its own.
var sharedLogCache = sync.OnceValue(func() *persistedLogCache {
	return newPersistedLogCache(persistedLogCacheMaxBytes)
})

// LogFileIterator reads the records of one persisted log file: a filer's
// metadata log or an MQ partition's flushed window.
type LogFileIterator struct {
	// cached mode: each immutable chunk is decoded once and shared read-only
	// across subscribers via the persisted-log cache.
	locator  LogChunkLocator
	cache    *persistedLogCache
	chunks   []*filer_pb.FileChunk
	chunkIdx int
	cur      []*filer_pb.LogEntry
	curPos   int
	lastTsNs int64
	// streaming mode: the whole file as one byte stream, the fallback when a
	// chunk does not decode standalone (records spanning chunk boundaries).
	r         io.Reader
	sizeBuf   []byte
	startTsNs int64
	stopTsNs  int64
	filePath  string
	skipped   bool
}

// swapped in tests
var loadLogFileEntriesFn = loadLogFileEntries
var newLogFileStreamReader = func(locator LogChunkLocator, chunks []*filer_pb.FileChunk) io.Reader {
	return NewChunkStreamReaderFromLookup(context.Background(), locator.GetLookupFileIdFunction(), chunks)
}

// NewLogFileIterator reads the records of the log file at filePath after
// startTsNs and up to stopTsNs, when not zero. startTsNs also skips chunks
// uploaded well before it, so it only suits records stamped by their writer.
// Records are shared with other readers and must not be changed.
func NewLogFileIterator(locator LogChunkLocator, filePath string, chunks []*filer_pb.FileChunk, startTsNs, stopTsNs int64) *LogFileIterator {
	return newLogFileIterator(locator, sharedLogCache(), filePath, chunks, startTsNs, stopTsNs)
}

func newLogFileIterator(locator LogChunkLocator, cache *persistedLogCache, filePath string, chunks []*filer_pb.FileChunk, startTsNs, stopTsNs int64) *LogFileIterator {
	iter := &LogFileIterator{
		locator: locator,
		cache:   cache,
		// sort a copy, leaving the listed entry's chunk order alone
		chunks:    append([]*filer_pb.FileChunk(nil), chunks...),
		startTsNs: startTsNs,
		stopTsNs:  stopTsNs,
		filePath:  filePath,
	}
	sort.SliceStable(iter.chunks, func(i, j int) bool {
		return iter.chunks[i].Offset < iter.chunks[j].Offset
	})
	if cache == nil {
		iter.startStreaming()
	}
	return iter
}

// startStreaming switches to the byte-stream fallback, resuming after the last
// yielded entry.
func (iter *LogFileIterator) startStreaming() {
	if iter.lastTsNs > iter.startTsNs {
		iter.startTsNs = iter.lastTsNs
	}
	iter.r = newLogFileStreamReader(iter.locator, iter.chunks)
	iter.sizeBuf = make([]byte, 4)
	iter.cur, iter.curPos = nil, 0
}

// missKey names what a not-found read failed on: the volume of the chunk being
// loaded, the chunk itself when its volume was found without it, or the file
// while it is streamed.
func (iter *LogFileIterator) missKey(err error) string {
	if iter.r != nil || iter.chunkIdx == 0 {
		return iter.filePath
	}
	fileId := iter.chunks[iter.chunkIdx-1].GetFileIdString()
	if volumeNotFoundPattern.MatchString(err.Error()) {
		return VolumeId(fileId)
	}
	return fileId
}

func (iter *LogFileIterator) Close() error {
	if r, ok := iter.r.(io.Closer); ok {
		return r.Close()
	}
	return nil
}

// Next returns the next record, or io.EOF at the end of the file. A chunk whose
// volume has been missing for logVolumeMissGrace ends the file; before that the
// miss is an error, so the read is retried rather than skipped.
func (iter *LogFileIterator) Next() (*filer_pb.LogEntry, error) {
	logEntry, err := iter.getNext()
	if err == nil || err == io.EOF || !isChunkNotFoundError(err) {
		return logEntry, err
	}
	if !missingLogVolumes.settled(iter.missKey(err), time.Now()) {
		return nil, fmt.Errorf("%s is skipped only once missing for %v: %w", iter.filePath, logVolumeMissGrace, err)
	}
	glog.Warningf("skipping rest of %s: %v", iter.filePath, err)
	iter.skipped = true
	return nil, io.EOF
}

// Skipped reports whether Next ended the file early, at a chunk that stayed
// missing or a record the file cuts short.
func (iter *LogFileIterator) Skipped() bool {
	return iter.skipped
}

func (iter *LogFileIterator) cutShort() error {
	glog.Warningf("%s ends inside a record", iter.filePath)
	iter.skipped = true
	return io.EOF
}

// getNext will return io.EOF when done
func (iter *LogFileIterator) getNext() (logEntry *filer_pb.LogEntry, err error) {
	if iter.r == nil {
		return iter.getNextCached()
	}
	var n int
	for {
		n, err = iter.r.Read(iter.sizeBuf)
		if err == io.EOF {
			missingLogVolumes.found(iter.filePath)
			if n > 0 {
				err = iter.cutShort()
			}
		}
		if err != nil {
			return
		}
		if n != 4 {
			return nil, fmt.Errorf("size %d bytes, expected 4 bytes", n)
		}
		size := util.BytesToUint32(iter.sizeBuf)
		if size > maxLogEntrySize {
			return nil, fmt.Errorf("%s entry size %d exceeds %d", iter.filePath, size, maxLogEntrySize)
		}
		entryData := make([]byte, size)
		n, err = iter.r.Read(entryData)
		if err == io.EOF && n < int(size) {
			err = iter.cutShort()
		}
		if err != nil {
			return
		}
		if n != int(size) {
			return nil, fmt.Errorf("entry data %d bytes, expected %d bytes", n, size)
		}
		logEntry = &filer_pb.LogEntry{}
		if err = logEntry.UnmarshalVT(entryData); err != nil {
			return
		}
		if logEntry.TsNs <= iter.startTsNs {
			continue
		}
		if iter.stopTsNs != 0 && logEntry.TsNs > iter.stopTsNs {
			return nil, io.EOF
		}
		return
	}
}

// getNextCached yields from shared per-chunk decoded slices, loading chunks
// lazily and in order.
func (iter *LogFileIterator) getNextCached() (logEntry *filer_pb.LogEntry, err error) {
	for {
		for iter.curPos < len(iter.cur) {
			logEntry = iter.cur[iter.curPos]
			iter.curPos++
			if logEntry.TsNs <= iter.startTsNs {
				continue
			}
			if iter.stopTsNs != 0 && logEntry.TsNs > iter.stopTsNs {
				return nil, io.EOF
			}
			iter.lastTsNs = logEntry.TsNs
			return logEntry, nil
		}
		if iter.chunkIdx >= len(iter.chunks) {
			return nil, io.EOF
		}
		chunk := iter.chunks[iter.chunkIdx]
		iter.chunkIdx++
		// the flush upload time upper-bounds every record ts in the chunk; the
		// margin tolerates a wall-clock retreat between stamping and upload
		if chunk.ModifiedTsNs > 0 && chunk.ModifiedTsNs+int64(LogFlushInterval) <= iter.startTsNs {
			continue
		}
		entries, loadErr := iter.cache.getOrLoad(chunk.GetFileIdString(), int64(chunk.Size), func() ([]*filer_pb.LogEntry, bool, error) {
			entries, cacheable, err := loadLogFileEntriesFn(iter.locator, chunk)
			if err == nil || errors.Is(err, errLogChunkIncomplete) {
				missingLogVolumes.found(VolumeId(chunk.GetFileIdString()), chunk.GetFileIdString())
			}
			return entries, cacheable, err
		})
		if loadErr != nil {
			if errors.Is(loadErr, errLogChunkIncomplete) {
				glog.V(1).Infof("log file %s chunk %s does not decode standalone, streaming the file", iter.filePath, chunk.GetFileIdString())
				iter.startStreaming()
				return iter.getNext()
			}
			return nil, loadErr
		}
		iter.cur = entries
		iter.curPos = sort.Search(len(entries), func(i int) bool { return entries[i].TsNs > iter.startTsNs })
	}
}
