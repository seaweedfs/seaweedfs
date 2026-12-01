package logstore

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"google.golang.org/protobuf/proto"
)

// logFileIndexStride is how many log files one logFileIndex mark stands for.
const logFileIndexStride = 64

// logFileIndex marks every logFileIndexStride-th log file name of a partition, so a
// read can list from near its position instead of from the first file.
type logFileIndex struct {
	sync.Mutex
	marks    []logFileMark
	lastName string
	unmarked int
	// maxOffset is the highest offset recorded so far; a later name starting below it
	// makes the partition unordered, as files written under clock skew can be
	maxOffset int64
	unordered bool
	// lastTsNs bounds the messages of every file added; while open, the last file added
	// records no last message time and is bounded only once the next file is seen
	lastTsNs int64
	open     bool
}

type logFileMark struct {
	name       string
	minOffset  int64
	hasOffsets bool
	// earlierTsNs bounds the messages of every file sorting before this one
	earlierTsNs int64
}

// add records log files in listing order, as listed from a mark or from the start.
func (x *logFileIndex) add(entries []*filer_pb.Entry) {
	x.Lock()
	defer x.Unlock()
	for _, entry := range entries {
		if entry.Name <= x.lastName {
			continue
		}
		minOffset, maxOffset, hasOffsets := logFileOffsets(entry)
		if hasOffsets {
			x.unordered = x.unordered || minOffset < x.maxOffset
			x.maxOffset = max(x.maxOffset, maxOffset)
		}
		if x.open {
			// a file without its last message time was named by its first and ended before the
			// next file began, which only a next name not moved later than its messages tells
			nameEndTsNs := int64(math.MaxInt64)
			if nameTime, err := topic.ParseLogFileTime(entry.Name); err == nil {
				if firstTsNs, ok := logFileTsNs(entry, mq.ExtendedAttrTimestampMin); !ok || firstTsNs >= nameTime.UnixNano() {
					nameEndTsNs = nameTime.Add(time.Second).UnixNano() - 1
				}
			}
			x.lastTsNs, x.open = max(x.lastTsNs, nameEndTsNs), false
		}
		if len(x.marks) == 0 || x.unmarked >= logFileIndexStride-1 {
			x.marks = append(x.marks, logFileMark{name: entry.Name, minOffset: minOffset, hasOffsets: hasOffsets, earlierTsNs: x.lastTsNs})
			x.unmarked = 0
		} else {
			x.unmarked++
		}
		if lastTsNs, ok := logFileTsNs(entry, mq.ExtendedAttrTimestampMax); ok {
			x.lastTsNs = max(x.lastTsNs, lastTsNs)
		} else {
			x.open = true
		}
		x.lastName = entry.Name
	}
}

// markBefore is the last mark before which every file ends before tsNs, or "" for the
// start, so a listing from it skips nothing at or after tsNs whatever the names say.
func (x *logFileIndex) markBefore(tsNs int64) string {
	x.Lock()
	defer x.Unlock()
	if i := sort.Search(len(x.marks), func(i int) bool { return x.marks[i].earlierTsNs >= tsNs }); i > 0 {
		return x.marks[i-1].name
	}
	return ""
}

// markAtOffset is the last marked file starting at or before offset, or "" for the start.
// Where offsets grow with names, no earlier file can hold offset, including one with no
// offset range; an unordered partition is always read from the start.
func (x *logFileIndex) markAtOffset(offset int64) string {
	x.Lock()
	defer x.Unlock()
	if x.unordered {
		return ""
	}
	for i := len(x.marks) - 1; i >= 0; i-- {
		if m := x.marks[i]; m.hasOffsets && m.minOffset <= offset {
			return m.name
		}
	}
	return ""
}

// logFileOffsets is the offset range a log file records, if it records one.
func logFileOffsets(entry *filer_pb.Entry) (minOffset, maxOffset int64, ok bool) {
	minBytes, maxBytes := entry.Extended[mq.ExtendedAttrOffsetMin], entry.Extended[mq.ExtendedAttrOffsetMax]
	if len(minBytes) != 8 || len(maxBytes) != 8 {
		return 0, 0, false
	}
	return int64(binary.BigEndian.Uint64(minBytes)), int64(binary.BigEndian.Uint64(maxBytes)), true
}

// logFileStartsAfter reports whether a log file's first message is after stopTime. A name
// can be later than that message; files recording no first message time were named by it.
func logFileStartsAfter(entry *filer_pb.Entry, stopTime time.Time) bool {
	if firstTsNs, ok := logFileTsNs(entry, mq.ExtendedAttrTimestampMin); ok {
		return firstTsNs > stopTime.UnixNano()
	}
	return topic.LogFileTimePrefix(entry.Name) > stopTime.UTC().Format(topic.TIME_FORMAT)
}

// sortByOffset orders the files recording an offset range by their first offset within
// the places they hold, so files without a range stay where they are. Names follow
// offsets except where files were written under clock skew.
func sortByOffset(files []*filer_pb.Entry) {
	var places []int
	var ranged []*filer_pb.Entry
	for i, file := range files {
		if _, _, ok := logFileOffsets(file); ok {
			places = append(places, i)
			ranged = append(ranged, file)
		}
	}
	slices.SortStableFunc(ranged, func(a, b *filer_pb.Entry) int {
		aMin, _, _ := logFileOffsets(a)
		bMin, _, _ := logFileOffsets(b)
		return cmp.Compare(aMin, bMin)
	})
	for i, place := range places {
		files[place] = ranged[i]
	}
}

// stoppedReadTsNs is where a timestamp read that stopped after delivering a message at
// lastTsNs resumes without skipping anything: a file's messages only grow in time, but
// a later file can hold earlier ones, so it stays below every unread file's first message.
func stoppedReadTsNs(startTsNs, lastTsNs int64, unread []*filer_pb.Entry) int64 {
	resumeTsNs := lastTsNs
	for _, file := range unread {
		firstTsNs, ok := logFileTsNs(file, mq.ExtendedAttrTimestampMin)
		if !ok {
			return startTsNs
		}
		resumeTsNs = min(resumeTsNs, firstTsNs-1)
	}
	return max(resumeTsNs, startTsNs)
}

// stoppedReadOffset is where an offset read that stopped after delivering lastOffset
// resumes without skipping anything, given that each file delivers in offset order.
func stoppedReadOffset(startOffset, lastOffset int64, unread []*filer_pb.Entry) int64 {
	next := lastOffset + 1
	for _, file := range unread {
		if minOffset, _, ok := logFileOffsets(file); ok {
			next = min(next, minOffset)
		}
	}
	return max(next, startOffset)
}

// logFileTsNs is the message time a log file records under key, if it records one.
func logFileTsNs(entry *filer_pb.Entry, key string) (int64, bool) {
	if b := entry.Extended[key]; len(b) == 8 {
		return int64(binary.BigEndian.Uint64(b)), true
	}
	return 0, false
}

// logReader lists the log files a read needs before reading them, so a merged read
// knows which offsets the log files hold before anything is delivered.
type logReader struct {
	list func(startPosition log_buffer.MessagePosition, stopTsNs int64) ([]*filer_pb.Entry, error)
	read func(candidateFiles []*filer_pb.Entry, startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error)
}

func GenLogOnDiskReadFunc(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) log_buffer.LogReadFromDiskFuncType {
	logs := newLogReader(filerClient, t, p)
	return func(startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (log_buffer.MessagePosition, bool, error) {
		candidateFiles, err := logs.list(startPosition, stopTsNs)
		if err != nil {
			return log_buffer.MessagePosition{}, false, err
		}
		return logs.read(candidateFiles, startPosition, stopTsNs, eachLogEntryFn)
	}
}

func newLogReader(filerClient filer_pb.FilerClient, t topic.Topic, p topic.Partition) logReader {
	partitionDir := topic.PartitionDir(t, p)
	index := &logFileIndex{}

	// Create a small cache for recently-read file chunks (3 files, 60s TTL)
	// This significantly reduces Filer load when multiple consumers are catching up
	fileCache := log_buffer.NewDiskBufferCache(3, 60*time.Second)

	lookupFileIdFn := filer.LookupFn(filerClient)

	eachChunkFn := func(buf []byte, eachLogEntryFn log_buffer.EachLogEntryFuncType, starTsNs, stopTsNs int64, startOffset int64, isOffsetBased bool) (processedTsNs int64, isDone bool, err error) {
		entriesSkipped := 0
		entriesProcessed := 0
		for pos := 0; pos+4 < len(buf); {

			size := util.BytesToUint32(buf[pos : pos+4])
			if pos+4+int(size) > len(buf) {
				err = fmt.Errorf("GenLogOnDiskReadFunc: read [%d,%d) from [0,%d)", pos, pos+int(size)+4, len(buf))
				return
			}
			entryData := buf[pos+4 : pos+4+int(size)]

			logEntry := &filer_pb.LogEntry{}
			if err = proto.Unmarshal(entryData, logEntry); err != nil {
				pos += 4 + int(size)
				err = fmt.Errorf("unexpected unmarshal mq_pb.Message: %w", err)
				return
			}

			// Filter by offset if this is an offset-based subscription
			if isOffsetBased {
				if logEntry.Offset < startOffset {
					entriesSkipped++
					pos += 4 + int(size)
					continue
				}
			} else {
				// Filter by timestamp for timestamp-based subscriptions
				if logEntry.TsNs <= starTsNs {
					pos += 4 + int(size)
					continue
				}
				if stopTsNs != 0 && logEntry.TsNs > stopTsNs {
					return
				}
			}

			// fmt.Printf(" read logEntry: %v, ts %v\n", string(logEntry.Key), time.Unix(0, logEntry.TsNs).UTC())
			if isDone, err = eachLogEntryFn(logEntry); err != nil {
				err = fmt.Errorf("process log entry %v: %w", logEntry, err)
				return
			}

			processedTsNs = logEntry.TsNs
			entriesProcessed++
			if isDone {
				return
			}

			pos += 4 + int(size)

		}

		return
	}

	eachFileFn := func(entry *filer_pb.Entry, eachLogEntryFn log_buffer.EachLogEntryFuncType, starTsNs, stopTsNs int64, startOffset int64, isOffsetBased bool) (processedTsNs int64, isDone bool, err error) {
		if len(entry.Content) > 0 {
			// skip .offset files
			return
		}
		var urlStrings []string
		for _, chunk := range entry.Chunks {
			if chunk.Size == 0 {
				continue
			}
			if chunk.IsChunkManifest {
				glog.Warningf("this should not happen. unexpected chunk manifest in %s/%s", partitionDir, entry.Name)
				return
			}
			urlStrings, err = lookupFileIdFn(context.Background(), chunk.FileId)
			if err != nil {
				glog.V(1).Infof("lookup %s failed: %v", chunk.FileId, err)
				err = fmt.Errorf("lookup %s: %v", chunk.FileId, err)
				return
			}
			if len(urlStrings) == 0 {
				glog.V(1).Infof("no url found for %s", chunk.FileId)
				err = fmt.Errorf("no url found for %s", chunk.FileId)
				return
			}
			glog.V(2).Infof("lookup %s returned %d URLs", chunk.FileId, len(urlStrings))

			// Try to get data from cache first
			cacheKey := fmt.Sprintf("%s/%s/%d/%s", t.Name, p.String(), p.RangeStart, chunk.FileId)
			if cachedData, _, found := fileCache.Get(cacheKey); found {
				if cachedData == nil {
					// Negative cache hit - data doesn't exist
					continue
				}
				// Positive cache hit - data exists
				var chunkTsNs int64
				chunkTsNs, isDone, err = eachChunkFn(cachedData, eachLogEntryFn, starTsNs, stopTsNs, startOffset, isOffsetBased)
				processedTsNs = max(processedTsNs, chunkTsNs)
				if err != nil {
					glog.V(1).Infof("eachChunkFn failed on cached data: %v", err)
					return
				}
				if isDone {
					return
				}
				continue
			}

			// Cache miss - try one of the urlString until util.Get(urlString) succeeds
			var processed bool
			for _, urlString := range urlStrings {
				// TODO optimization opportunity: reuse the buffer
				var data []byte
				glog.V(2).Infof("trying to fetch data from %s", urlString)
				if data, _, err = util_http.Get(urlString); err == nil {
					glog.V(2).Infof("successfully fetched %d bytes from %s", len(data), urlString)
					processed = true

					// Store in cache for future reads
					fileCache.Put(cacheKey, data, startOffset)

					var chunkTsNs int64
					chunkTsNs, isDone, err = eachChunkFn(data, eachLogEntryFn, starTsNs, stopTsNs, startOffset, isOffsetBased)
					processedTsNs = max(processedTsNs, chunkTsNs)
					if err != nil {
						glog.V(1).Infof("eachChunkFn failed: %v", err)
						return
					}
					if isDone {
						return
					}
					break
				} else {
					glog.V(2).Infof("failed to fetch from %s: %v", urlString, err)
				}
			}
			if !processed {
				// Store negative cache entry - data doesn't exist or all URLs failed
				fileCache.Put(cacheKey, nil, startOffset)
				glog.V(1).Infof("no data processed for %s %s - all URLs failed", entry.Name, chunk.FileId)
				err = fmt.Errorf("no data processed for %s %s", entry.Name, chunk.FileId)
				return
			}

		}
		return
	}

	list := func(startPosition log_buffer.MessagePosition, stopTsNs int64) (candidateFiles []*filer_pb.Entry, err error) {
		resumeFileName := startPosition.Time.UTC().Format(topic.TIME_FORMAT)
		startTsNs := startPosition.Time.UnixNano()
		startFileName := index.markBefore(startTsNs)
		stopTime := time.Unix(0, stopTsNs)

		// Check if this is an offset-based subscription
		isOffsetBased := startPosition.IsOffsetBased
		var startOffset int64
		if isOffsetBased {
			startOffset = startPosition.Offset
			startFileName = index.markAtOffset(startOffset)
			glog.V(1).Infof("disk read start: topic=%s partition=%s startOffset=%d",
				t.Name, p, startOffset)
		}

		// For offset-based reads, skip files whose offset range ends before the offset
		var foundStartFile bool
		var listed []*filer_pb.Entry
		var beforeResume *filer_pb.Entry

		err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			// First pass: collect all relevant files with their metadata
			glog.V(2).Infof("listing directory %s for offset %d startFileName=%q", partitionDir, startOffset, startFileName)
			return filer_pb.SeaweedList(context.Background(), client, partitionDir, "", func(entry *filer_pb.Entry, isLast bool) error {

				if entry.IsDirectory || entry.Name == topic.PartitionFenceName {
					return nil
				}
				if strings.HasSuffix(entry.Name, ".parquet") {
					return nil
				}
				if strings.HasSuffix(entry.Name, ".offset") {
					return nil
				}
				listed = append(listed, entry)
				if stopTsNs != 0 && logFileStartsAfter(entry, stopTime) {
					return nil
				}

				// OPTIMIZATION: For offset-based reads, check if this file contains the requested offset
				if isOffsetBased {
					glog.V(3).Infof("found file %s", entry.Name)
					// Check if file has offset range metadata
					if fileMinOffset, fileMaxOffset, ok := logFileOffsets(entry); ok {
						// Skip files that don't contain our offset range
						if startOffset > fileMaxOffset {
							return nil
						}

						// If we haven't found the start file yet, check if this file contains it
						if !foundStartFile && startOffset >= fileMinOffset && startOffset <= fileMaxOffset {
							foundStartFile = true
						}
					}
					// If file doesn't have offset metadata, include it (might be old format)
				} else if entry.Name < resumeFileName {
					lastTsNs, recorded := logFileTsNs(entry, mq.ExtendedAttrTimestampMax)
					if !recorded {
						// such a file is named by its first message, so of these only the last can still hold the resume point
						beforeResume = entry
						return nil
					}
					// a name moved later bounds nothing, so its file's own last message decides
					if lastTsNs < startTsNs {
						return nil
					}
				}
				if beforeResume != nil {
					candidateFiles = append(candidateFiles, beforeResume)
					beforeResume = nil
				}

				// Add file to candidates for processing
				candidateFiles = append(candidateFiles, entry)
				glog.V(3).Infof("added candidate file %s (total=%d)", entry.Name, len(candidateFiles))
				return nil

			}, startFileName, true, math.MaxInt32)
		})

		if err != nil {
			glog.Errorf("failed to list directory %s: %v", partitionDir, err)
			return
		}
		if beforeResume != nil {
			candidateFiles = append(candidateFiles, beforeResume)
		}
		index.add(listed)
		if isOffsetBased {
			sortByOffset(candidateFiles)
		}

		glog.V(2).Infof("found %d candidate files for topic=%s partition=%s offset=%d",
			len(candidateFiles), t.Name, p, startOffset)
		return candidateFiles, nil
	}

	read := func(candidateFiles []*filer_pb.Entry, startPosition log_buffer.MessagePosition, stopTsNs int64, eachLogEntryFn log_buffer.EachLogEntryFuncType) (lastReadPosition log_buffer.MessagePosition, isDone bool, err error) {
		startTsNs := startPosition.Time.UnixNano()
		isOffsetBased := startPosition.IsOffsetBased
		var startOffset int64
		if isOffsetBased {
			startOffset = startPosition.Offset
		}
		var processedTsNs int64
		if len(candidateFiles) == 0 {
			glog.V(2).Infof("no files found in %s", partitionDir)
			return startPosition, isDone, nil
		}

		// Second pass: process the filtered files
		// CRITICAL: For offset-based reads, process ALL candidate files in one call
		// This prevents multiple ReadFromDiskFn calls with 1.127s overhead each
		var filesProcessed int
		var lastProcessedOffset int64
		var lastDeliveredOffset, lastDeliveredTsNs int64
		deliver := func(logEntry *filer_pb.LogEntry) (bool, error) {
			lastDeliveredOffset, lastDeliveredTsNs = logEntry.Offset, logEntry.TsNs
			return eachLogEntryFn(logEntry)
		}
		for i, entry := range candidateFiles {
			var fileTsNs int64
			if fileTsNs, isDone, err = eachFileFn(entry, deliver, startTsNs, stopTsNs, startOffset, isOffsetBased); err != nil {
				return lastReadPosition, isDone, err
			}
			if fileTsNs > 0 {
				// files sort by name, which a slow leader's window can hold out of time order
				processedTsNs = max(processedTsNs, fileTsNs)
				filesProcessed++
			}
			if isDone {
				if isOffsetBased {
					return log_buffer.NewMessagePositionFromOffset(stoppedReadOffset(startOffset, lastDeliveredOffset, candidateFiles[i+1:])), true, nil
				}
				return log_buffer.NewMessagePosition(stoppedReadTsNs(startTsNs, lastDeliveredTsNs, candidateFiles[i+1:]), -2), true, nil
			}

			// For offset-based reads, track the last processed offset
			// We need to continue reading ALL files to avoid multiple disk read calls
			if isOffsetBased {
				// Extract the last offset from the file's extended attributes
				if _, fileMaxOffset, ok := logFileOffsets(entry); ok && fileMaxOffset > lastProcessedOffset {
					lastProcessedOffset = fileMaxOffset
				}
			}
		}

		if isOffsetBased && filesProcessed > 0 {
			// Return a position that indicates we've read all disk data up to lastProcessedOffset
			// This prevents the subscription from calling ReadFromDiskFn again for these offsets
			lastReadPosition = log_buffer.NewMessagePositionFromOffset(lastProcessedOffset + 1)
		} else {
			// CRITICAL FIX: If no files were processed (e.g., all data already consumed),
			// return the requested offset to prevent busy loop
			if isOffsetBased {
				// For offset-based reads with no data, return the requested offset
				// This signals "I've checked, there's no data at this offset, move forward"
				lastReadPosition = log_buffer.NewMessagePositionFromOffset(startOffset)
			} else {
				// For timestamp-based reads, return error (-2)
				lastReadPosition = log_buffer.NewMessagePosition(processedTsNs, -2)
			}
		}
		return
	}
	return logReader{list: list, read: read}
}
