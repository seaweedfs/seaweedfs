package filer

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type LogFileEntry struct {
	TsNs      int64
	FileEntry *Entry
}

// logFileMayContainAfter reports whether the log file named for fileTsNs can
// hold any entry past startTsNs. The following file's name is not the bound: a
// file is named for the start of the window it holds, minute-truncated, and the
// window runs up to a flush interval longer, so "12-30" can hold 12:31:20 while
// "12-31" exists alongside it. Comparing against the next name dropped exactly
// the spanning file a mid-window cursor needs.
func logFileMayContainAfter(fileTsNs, startTsNs int64) bool {
	return fileTsNs+int64(time.Minute)+int64(LogFlushInterval) > startTsNs
}

// persistedLogScanStart backs a read position off by one flush interval before
// choosing which log files to open. A log file is named for the start of the
// window it holds and a window spans up to flushInterval, so a file whose name
// sorts before the cursor's own minute can still hold entries after it -- a
// window sealed at 12:30:59 and ending 12:31:58 lives in "12-30". Entries are
// filtered against the exact cursor afterwards, so widening the file scan only
// costs a little extra reading and never re-delivers.
func persistedLogScanStart(t time.Time) time.Time {
	return t.Add(-LogFlushInterval)
}

// LastShippedLogEntryTsNsForFiler mirrors the client's reader across one
// filer's shipped files, in ship order: a file that fails mid-read still
// delivers its readable prefix and later files still deliver after it, so the
// newest file with readable content answers. answeredFileTsNs names that file
// so the caller can roll back the sent state of everything newer - refs the
// cursor did not reach must re-ship, or a transient probe failure leaves the
// cursor behind them for the life of the connection.
// complete reports whether the answering file was read through to its end: a
// prefix-limited answer means the ref's unread suffix must re-ship too, or a
// transient mid-file failure abandons it for the life of the connection.
func (f *Filer) LastShippedLogEntryTsNsForFiler(refs []*filer_pb.LogFileChunkRef) (tsNs int64, answeredFileTsNs int64, ok bool, complete bool) {
	for i := len(refs) - 1; i >= 0; i-- {
		if tsNs, ok, complete = f.lastShippedLogEntryTsNs(refs[i].Chunks); ok {
			return tsNs, refs[i].FileTsNs, ok, complete
		}
	}
	return 0, 0, false, false
}

// lookupLogChunkFn reports whether a chunk still resolves to a live volume.
// Swapped in tests.
var lookupLogChunkFn = func(f *Filer, fileId string) error {
	_, err := f.MasterClient.GetLookupFileIdFunction()(context.Background(), fileId)
	return err
}

// lastShippedLogEntryTsNs mirrors the client's read of one shipped file: a
// sequential scan of exactly these chunks that ends at the first unreadable
// one, so a marker built from it never claims content the client will not
// apply. Unreadable includes transient failures - understating the marker
// only re-ships, overstating loses events - and no error escapes: a probe
// failure must never block the transition the client is waiting on.
//
// Readability is judged where the client reads - the volumes - not by the
// decoded-chunk cache: a chunk this server decoded an hour ago may sit on a
// volume that has since died, and the direct-reading client stops there no
// matter how well the cache still remembers the bytes.
func (f *Filer) lastShippedLogEntryTsNs(chunks []*filer_pb.FileChunk) (tsNs int64, ok bool, complete bool) {
	for _, chunk := range chunks {
		if lookupErr := lookupLogChunkFn(f, chunk.GetFileIdString()); lookupErr != nil {
			return tsNs, ok, false
		}
		entries, loadErr := f.persistedLogCache.getOrLoad(chunk.GetFileIdString(), int64(chunk.Size), func() ([]*filer_pb.LogEntry, bool, error) {
			return loadLogFileEntriesFn(f.MasterClient, chunk)
		})
		if errors.Is(loadErr, errLogChunkIncomplete) {
			// Records span chunks; the client streams such a file whole.
			if streamTsNs, streamOk, streamComplete := f.lastStreamedLogEntryTsNs(chunks); streamOk {
				return streamTsNs, true, streamComplete
			}
			return tsNs, ok, false
		}
		if loadErr != nil {
			return tsNs, ok, false // prefix ends here, like the client's reader
		}
		if len(entries) > 0 {
			tsNs, ok = entries[len(entries)-1].TsNs, true
		}
	}
	return tsNs, ok, true
}

// lastStreamedLogEntryTsNs scans the chunk list as one byte stream, ending
// where the client's reader ends: a clean or torn tail, a missing chunk, or
// undecodable bytes all terminate the scan with the progress made.
func (f *Filer) lastStreamedLogEntryTsNs(chunks []*filer_pb.FileChunk) (tsNs int64, ok bool, complete bool) {
	r := newLogFileStreamReader(f.MasterClient, chunks)
	if closer, isCloser := r.(io.Closer); isCloser {
		defer closer.Close()
	}
	sizeBuf := make([]byte, 4)
	for {
		if _, readErr := io.ReadFull(r, sizeBuf); readErr != nil {
			// A clean or torn tail is where the client's read ends too; only a
			// mid-stream failure leaves an unread remainder worth re-shipping.
			ended := readErr == io.EOF || readErr == io.ErrUnexpectedEOF
			return tsNs, ok, ended
		}
		size := util.BytesToUint32(sizeBuf)
		if size > maxLogEntrySize {
			return tsNs, ok, false
		}
		data := make([]byte, size)
		if _, readErr := io.ReadFull(r, data); readErr != nil {
			return tsNs, ok, false
		}
		logEntry := &filer_pb.LogEntry{}
		if unmarshalErr := logEntry.UnmarshalVT(data); unmarshalErr != nil {
			return tsNs, ok, false
		}
		tsNs, ok = logEntry.TsNs, true
	}
}

// PersistedLogScanStartTsNs is the oldest file-name timestamp a scan from t
// can still list. File names are minute-truncated, and the collector compares
// names at minute granularity, so the bound must truncate too: an exact-ns
// bound sits inside the boundary file's minute and disowns a file the next
// collection will still return.
func PersistedLogScanStartTsNs(t time.Time) int64 {
	return persistedLogScanStart(t).Truncate(time.Minute).UnixNano()
}

func (f *Filer) collectPersistedLogBuffer(ctx context.Context, startPosition log_buffer.MessagePosition, stopTsNs int64) (v *OrderedLogVisitor, err error) {

	if stopTsNs != 0 && startPosition.Time.UnixNano() > stopTsNs {
		return nil, io.EOF
	}

	scanFrom := persistedLogScanStart(startPosition.Time)
	startDate := fmt.Sprintf("%04d-%02d-%02d", scanFrom.Year(), scanFrom.Month(), scanFrom.Day())

	dayEntries, listDayErr := f.listLogDir(ctx, SystemLogDir, startDate, true)
	if listDayErr != nil {
		return nil, fmt.Errorf("fail to list log by day: %w", listDayErr)
	}

	return NewOrderedLogVisitor(ctx, f, startPosition, stopTsNs, dayEntries)

}

// CollectLogFileRefs lists persisted log files and returns their chunk references
// without reading any data from volume servers. The client can use the returned
// fids to read log file data directly from volume servers in parallel.
func (f *Filer) CollectLogFileRefs(ctx context.Context, startPosition log_buffer.MessagePosition, stopTsNs int64) (refs []*filer_pb.LogFileChunkRef, lastTsNs int64, err error) {
	if stopTsNs != 0 && startPosition.Time.UnixNano() > stopTsNs {
		return nil, 0, nil
	}

	scanFrom := persistedLogScanStart(startPosition.Time)
	startDate := fmt.Sprintf("%04d-%02d-%02d", scanFrom.Year(), scanFrom.Month(), scanFrom.Day())
	startHourMinute := fmt.Sprintf("%02d-%02d", scanFrom.Hour(), scanFrom.Minute())
	var stopDate, stopHourMinute string
	if stopTsNs != 0 {
		stopTime := time.Unix(0, stopTsNs).UTC()
		stopDate = fmt.Sprintf("%04d-%02d-%02d", stopTime.Year(), stopTime.Month(), stopTime.Day())
		stopHourMinute = fmt.Sprintf("%02d-%02d", stopTime.Hour(), stopTime.Minute())
	}

	dayEntries, listDayErr := f.listLogDir(ctx, SystemLogDir, startDate, true)
	if listDayErr != nil {
		return nil, 0, fmt.Errorf("fail to list log by day: %w", listDayErr)
	}

	for _, dayEntry := range dayEntries {
		if stopDate != "" && strings.Compare(dayEntry.Name(), stopDate) > 0 {
			break
		}

		listFrom, inclusive := f.logDayListStart(dayEntry.Name(), startDate, startHourMinute)
		hourMinuteEntries, listErr := f.listLogDir(ctx, util.NewFullPath(SystemLogDir, dayEntry.Name()), listFrom, inclusive)
		if listErr != nil {
			return nil, 0, fmt.Errorf("fail to list log %s: %w", dayEntry.Name(), listErr)
		}

		for _, hmEntry := range hourMinuteEntries {
			hourMinute := util.FileNameBase(hmEntry.Name())
			if dayEntry.Name() == startDate && strings.Compare(hourMinute, startHourMinute) < 0 {
				continue
			}
			if dayEntry.Name() == stopDate && stopHourMinute != "" && strings.Compare(hourMinute, stopHourMinute) > 0 {
				break
			}

			tsMinute := fmt.Sprintf("%s-%s", dayEntry.Name(), hourMinute)
			t, parseErr := time.Parse("2006-01-02-15-04", tsMinute)
			if parseErr != nil {
				glog.Errorf("failed to parse %s: %v", tsMinute, parseErr)
				continue
			}
			filerId := getFilerId(hmEntry.Name())
			if filerId == "" || f.skipsLogFile(ctx, filerId, t.UnixNano()) {
				continue
			}

			chunks := hmEntry.GetChunks()
			if len(chunks) == 0 {
				continue
			}

			refs = append(refs, &filer_pb.LogFileChunkRef{
				Chunks:   chunks,
				FileTsNs: t.UnixNano(),
				FilerId:  filerId,
			})
			lastTsNs = t.UnixNano()
		}
	}
	lastTsNs = clampLogRefsCursor(lastTsNs, startPosition.Time.UnixNano())
	return
}

// clampLogRefsCursor keeps a chunk-ref read from moving the subscriber's cursor
// backwards. Refs are named for the minute their window starts in, so the last
// one routinely sorts before the position that was asked for -- always, now
// that the scan reaches back a flush interval to pick up a spanning file. The
// caller makes this value the new read position, and rewinding it would replay
// memory from before the client's own SinceNs and re-send what the chunk reader
// has already been handed.
func clampLogRefsCursor(lastTsNs, startTsNs int64) int64 {
	if lastTsNs < startTsNs {
		return startTsNs
	}
	return lastTsNs
}

// listLogDir lists a metadata log directory from startFileName. Under
// WithPeerLogFiles the files of peers with their own store are merged in by
// name, as one shared store lists the same file on every filer using it.
func (f *Filer) listLogDir(ctx context.Context, dir util.FullPath, startFileName string, inclusive bool) ([]*Entry, error) {
	entries, _, err := f.ListDirectoryEntries(ctx, dir, startFileName, inclusive, math.MaxInt32, "", "", "")
	if err != nil || !readsPeerLogFiles(ctx) || f.MetaAggregator == nil {
		return entries, err
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	peerEntries, err := f.MetaAggregator.listPeerLogDir(ctx, dir, startFileName, inclusive)
	if err != nil {
		return nil, err
	}
	merged := false
	for _, entry := range peerEntries {
		name := entry.Name()
		if names[name] || name < startFileName || (name == startFileName && !inclusive) {
			continue
		}
		names[name] = true
		entries = append(entries, entry)
		merged = true
	}
	if merged {
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	}
	return entries, nil
}

func (f *Filer) HasPersistedLogFiles(startPosition log_buffer.MessagePosition) (bool, error) {
	startDate := fmt.Sprintf("%04d-%02d-%02d", startPosition.Time.Year(), startPosition.Time.Month(), startPosition.Time.Day())
	dayEntries, _, listDayErr := f.ListDirectoryEntries(context.Background(), SystemLogDir, startDate, true, 1, "", "", "")

	if listDayErr != nil {
		return false, fmt.Errorf("fail to list log by day: %w", listDayErr)
	}
	if len(dayEntries) == 0 {
		return false, nil
	}
	return true, nil
}

// ----------
type LogEntryItem struct {
	Entry *filer_pb.LogEntry
	filer string
}

// LogEntryItemPriorityQueue a priority queue for LogEntry
type LogEntryItemPriorityQueue []*LogEntryItem

func (pq LogEntryItemPriorityQueue) Len() int { return len(pq) }
func (pq LogEntryItemPriorityQueue) Less(i, j int) bool {
	return pq[i].Entry.TsNs < pq[j].Entry.TsNs
}
func (pq LogEntryItemPriorityQueue) Swap(i, j int) { pq[i], pq[j] = pq[j], pq[i] }
func (pq *LogEntryItemPriorityQueue) Push(x any) {
	item := x.(*LogEntryItem)
	*pq = append(*pq, item)
}
func (pq *LogEntryItemPriorityQueue) Pop() any {
	n := len(*pq)
	item := (*pq)[n-1]
	*pq = (*pq)[:n-1]
	return item
}

// ----------

type OrderedLogVisitor struct {
	perFilerIteratorMap   map[string]*LogFileQueueIterator
	pq                    *LogEntryItemPriorityQueue
	logFileEntryCollector *LogFileEntryCollector
}

func NewOrderedLogVisitor(ctx context.Context, f *Filer, startPosition log_buffer.MessagePosition, stopTsNs int64, dayEntries []*Entry) (*OrderedLogVisitor, error) {

	perFilerQueueMap := make(map[string]*LogFileQueueIterator)
	// initialize the priority queue
	pq := &LogEntryItemPriorityQueue{}
	heap.Init(pq)

	t := &OrderedLogVisitor{
		perFilerIteratorMap:   perFilerQueueMap,
		pq:                    pq,
		logFileEntryCollector: NewLogFileEntryCollector(ctx, f, startPosition, stopTsNs, dayEntries),
	}
	if err := t.logFileEntryCollector.collectMore(t); err != nil && err != io.EOF {
		return nil, err
	}
	return t, nil
}

func (o *OrderedLogVisitor) GetNext() (logEntry *filer_pb.LogEntry, err error) {
	if o.pq.Len() == 0 {
		return nil, io.EOF
	}
	item := heap.Pop(o.pq).(*LogEntryItem)
	filerId := item.filer

	// fill the pq with the next log entry from the same filer
	it := o.perFilerIteratorMap[filerId]
	next, nextErr := it.getNext(o)
	if nextErr != nil {
		if nextErr == io.EOF {
			// do nothing since the filer has no more log entries
		} else {
			return nil, fmt.Errorf("failed to get next log entry: %w", nextErr)
		}
	} else {
		heap.Push(o.pq, &LogEntryItem{
			Entry: next,
			filer: filerId,
		})
	}
	return item.Entry, nil
}

// Close releases any log file readers still open across the per-filer
// iterators, e.g. when a subscription stops before reaching the end. Safe to
// call more than once.
func (o *OrderedLogVisitor) Close() {
	for _, it := range o.perFilerIteratorMap {
		it.Close()
	}
}

func getFilerId(name string) string {
	idx := strings.LastIndex(name, ".")
	if idx < 0 {
		return ""
	}
	return name[idx+1:]
}

// skipsLogFile reports whether a read under WithOwnLogFiles leaves a log file
// out: one another filer wrote to a store this filer shares with a peer. Files
// named before this process started stay: an earlier run may have written them.
func (f *Filer) skipsLogFile(ctx context.Context, filerId string, fileTsNs int64) bool {
	if !readsOwnLogFiles(ctx) || f.MetaAggregator == nil || !f.MetaAggregator.storeShared.Load() {
		return false
	}
	return fileTsNs >= f.startedTsNs && filerId != fmt.Sprintf("%08x", f.UniqueFilerId)
}

// logDayListStart returns where a pass lists the log directory of day from.
// On the scan's start day the files before its start minute are skipped
// anyway, so listing from that minute keeps a pass from reading the whole
// day, up to 1440 files per filer, to find the few after it. A store whose
// listings are not in name order cannot start there and lists the whole day.
func (f *Filer) logDayListStart(day, startDate, startHourMinute string) (startFileName string, inclusive bool) {
	if day != startDate {
		return "", false
	}
	if fsw, ok := f.Store.(*FilerStoreWrapper); ok && !fsw.listsInNameOrder(util.NewFullPath(SystemLogDir, day)) {
		return "", false
	}
	return startHourMinute, true
}

// ----------

type LogFileEntryCollector struct {
	ctx             context.Context
	f               *Filer
	startTsNs       int64
	stopTsNs        int64
	dayEntryQueue   *util.Queue[*Entry]
	startDate       string
	startHourMinute string
	stopDate        string
	stopHourMinute  string
}

func NewLogFileEntryCollector(ctx context.Context, f *Filer, startPosition log_buffer.MessagePosition, stopTsNs int64, dayEntries []*Entry) *LogFileEntryCollector {
	dayEntryQueue := util.NewQueue[*Entry]()
	for _, dayEntry := range dayEntries {
		dayEntryQueue.Enqueue(dayEntry)
		// println("enqueue day entry", dayEntry.Name())
	}

	scanFrom := persistedLogScanStart(startPosition.Time)
	startDate := fmt.Sprintf("%04d-%02d-%02d", scanFrom.Year(), scanFrom.Month(), scanFrom.Day())
	startHourMinute := fmt.Sprintf("%02d-%02d", scanFrom.Hour(), scanFrom.Minute())
	var stopDate, stopHourMinute string
	if stopTsNs != 0 {
		stopTime := time.Unix(0, stopTsNs+24*60*60*int64(time.Second)).UTC()
		stopDate = fmt.Sprintf("%04d-%02d-%02d", stopTime.Year(), stopTime.Month(), stopTime.Day())
		stopHourMinute = fmt.Sprintf("%02d-%02d", stopTime.Hour(), stopTime.Minute())
	}

	return &LogFileEntryCollector{
		ctx:             ctx,
		f:               f,
		startTsNs:       startPosition.Time.UnixNano(),
		stopTsNs:        stopTsNs,
		dayEntryQueue:   dayEntryQueue,
		startDate:       startDate,
		startHourMinute: startHourMinute,
		stopDate:        stopDate,
		stopHourMinute:  stopHourMinute,
	}
}

func (c *LogFileEntryCollector) collectMore(v *OrderedLogVisitor) (err error) {
	dayEntry := c.dayEntryQueue.Dequeue()
	if dayEntry == nil {
		return io.EOF
	}
	// println("dequeue day entry", dayEntry.Name())
	if c.stopDate != "" {
		if strings.Compare(dayEntry.Name(), c.stopDate) > 0 {
			return io.EOF
		}
	}

	listFrom, inclusive := c.f.logDayListStart(dayEntry.Name(), c.startDate, c.startHourMinute)
	hourMinuteEntries, listHourMinuteErr := c.f.listLogDir(c.ctx, util.NewFullPath(SystemLogDir, dayEntry.Name()), listFrom, inclusive)
	if listHourMinuteErr != nil {
		return fmt.Errorf("fail to list log %s by day: %v", dayEntry.Name(), listHourMinuteErr)
	}
	freshFilerIds := make(map[string]string)
	queued := false
	for _, hourMinuteEntry := range hourMinuteEntries {
		// println("checking hh-mm", hourMinuteEntry.FullPath)
		hourMinute := util.FileNameBase(hourMinuteEntry.Name())
		if dayEntry.Name() == c.startDate {
			if strings.Compare(hourMinute, c.startHourMinute) < 0 {
				continue
			}
		}
		if dayEntry.Name() == c.stopDate {
			if strings.Compare(hourMinute, c.stopHourMinute) > 0 {
				break
			}
		}

		tsMinute := fmt.Sprintf("%s-%s", dayEntry.Name(), hourMinute)
		// println("  enqueue", tsMinute)
		t, parseErr := time.Parse("2006-01-02-15-04", tsMinute)
		if parseErr != nil {
			glog.Errorf("failed to parse %s: %v", tsMinute, parseErr)
			continue
		}
		filerId := getFilerId(hourMinuteEntry.Name())
		if filerId == "" {
			glog.Warningf("Invalid log file name format: %s", hourMinuteEntry.Name())
			continue // Skip files with invalid format
		}
		if c.f.skipsLogFile(c.ctx, filerId, t.UnixNano()) {
			continue
		}
		iter, found := v.perFilerIteratorMap[filerId]
		if !found {
			iter = newLogFileQueueIterator(c.f.MasterClient, c.f.persistedLogCache, util.NewQueue[*LogFileEntry](), c.startTsNs, c.stopTsNs)
			v.perFilerIteratorMap[filerId] = iter
			freshFilerIds[filerId] = hourMinuteEntry.Name()
		} else if iter.drained {
			iter.drained = false
			freshFilerIds[filerId] = hourMinuteEntry.Name()
		}
		iter.q.Enqueue(&LogFileEntry{
			TsNs:      t.UnixNano(),
			FileEntry: hourMinuteEntry,
		})
		queued = true
	}

	// fill the pq with the next log entry if it is a new filer
	for filerId, entryName := range freshFilerIds {
		iter, found := v.perFilerIteratorMap[filerId]
		if !found {
			glog.Errorf("Unexpected! failed to find iterator for filer %s", filerId)
			continue
		}
		next, nextErr := iter.getNext(v)
		if nextErr != nil {
			if nextErr == io.EOF {
				// do nothing since the filer has no more log entries
			} else {
				return fmt.Errorf("failed to get next log entry for %v: %w", entryName, nextErr)
			}
		} else {
			heap.Push(v.pq, &LogEntryItem{
				Entry: next,
				filer: filerId,
			})
		}
	}

	if !queued {
		// A day that queues nothing, such as one holding only files a local
		// read skips, must not end the read before the days after it.
		return c.collectMore(v)
	}
	return nil
}

// ----------

type LogFileQueueIterator struct {
	q                   *util.Queue[*LogFileEntry]
	masterClient        *wdclient.MasterClient
	cache               *persistedLogCache
	startTsNs           int64
	stopTsNs            int64
	currentFileIterator *LogFileIterator
	// drained is set once getNext ran out of queued files: the iterator has
	// left the visitor's queue, and files queued after that must put it back.
	drained bool
}

func newLogFileQueueIterator(masterClient *wdclient.MasterClient, cache *persistedLogCache, q *util.Queue[*LogFileEntry], startTsNs, stopTsNs int64) *LogFileQueueIterator {
	return &LogFileQueueIterator{
		q:            q,
		masterClient: masterClient,
		cache:        cache,
		startTsNs:    startTsNs,
		stopTsNs:     stopTsNs,
	}
}

// Close releases the current log file reader, if any. Safe to call more than once.
func (iter *LogFileQueueIterator) Close() {
	if iter.currentFileIterator != nil {
		if err := iter.currentFileIterator.Close(); err != nil {
			glog.Warningf("close log file %s: %v", iter.currentFileIterator.filePath, err)
		}
		iter.currentFileIterator = nil
	}
}

// getNext yields one log entry at a time from the current file, advancing to
// the next file as each is exhausted. It returns io.EOF when done. Entries are
// decoded one chunk at a time and shared across subscribers, so per-subscriber
// memory stays bounded regardless of log file size.
func (iter *LogFileQueueIterator) getNext(v *OrderedLogVisitor) (logEntry *filer_pb.LogEntry, err error) {
	for {
		if iter.currentFileIterator != nil {
			logEntry, err = iter.currentFileIterator.getNext()
			if err == nil {
				return logEntry, nil
			}
			// The current file is done (io.EOF), its volume was deleted, or it is
			// unreadable. Close it on every path so the reader is not left alive
			// until GC; only a genuine read error is propagated.
			readErr := err
			switch {
			case readErr == io.EOF:
				readErr = nil
			case isChunkNotFoundError(readErr):
				if !missingLogVolumes.settled(iter.currentFileIterator.missKey(readErr), time.Now()) {
					readErr = fmt.Errorf("%s is skipped only once missing for %v: %w", iter.currentFileIterator.filePath, logVolumeMissGrace, readErr)
					break
				}
				glog.Warningf("skipping rest of %s: %v", iter.currentFileIterator.filePath, readErr)
				readErr = nil
			}
			if closeErr := iter.currentFileIterator.Close(); closeErr != nil {
				glog.Warningf("close log file %s: %v", iter.currentFileIterator.filePath, closeErr)
			}
			iter.currentFileIterator = nil
			if readErr != nil {
				return nil, readErr
			}
		}

		// advance to the next file
		if iter.q.Len() == 0 {
			iter.drained = true
			return nil, io.EOF
		}
		t := iter.q.Dequeue()
		if t == nil {
			continue
		}
		// skip the file if it is after the stopTsNs
		if iter.stopTsNs != 0 && t.TsNs > iter.stopTsNs {
			return nil, io.EOF
		}
		if iter.q.Peek() == nil {
			if collectErr := v.logFileEntryCollector.collectMore(v); collectErr != nil && collectErr != io.EOF {
				return nil, collectErr
			}
		}
		if !logFileMayContainAfter(t.TsNs, iter.startTsNs) {
			continue
		}
		iter.currentFileIterator = newLogFileIterator(iter.masterClient, iter.cache, t.FileEntry, iter.startTsNs, iter.stopTsNs)
	}
}

// ----------

type LogFileIterator struct {
	// cached mode: each immutable chunk is decoded once and shared read-only
	// across subscribers via the persisted-log cache.
	masterClient *wdclient.MasterClient
	cache        *persistedLogCache
	chunks       []*filer_pb.FileChunk
	chunkIdx     int
	cur          []*filer_pb.LogEntry
	curPos       int
	lastTsNs     int64
	// streaming mode: the whole file as one byte stream, the fallback when a
	// chunk does not decode standalone (records spanning chunk boundaries).
	r         io.Reader
	sizeBuf   []byte
	startTsNs int64
	stopTsNs  int64
	filePath  string
}

// swapped in tests
var loadLogFileEntriesFn = loadLogFileEntries
var newLogFileStreamReader = func(masterClient *wdclient.MasterClient, chunks []*filer_pb.FileChunk) io.Reader {
	return NewChunkStreamReaderFromFiler(context.Background(), masterClient, chunks)
}

func newLogFileIterator(masterClient *wdclient.MasterClient, cache *persistedLogCache, fileEntry *Entry, startTsNs, stopTsNs int64) *LogFileIterator {
	iter := &LogFileIterator{
		masterClient: masterClient,
		cache:        cache,
		// sort a copy, leaving the listed entry's chunk order alone
		chunks:    append([]*filer_pb.FileChunk(nil), fileEntry.GetChunks()...),
		startTsNs: startTsNs,
		stopTsNs:  stopTsNs,
		filePath:  string(fileEntry.FullPath),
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
	iter.r = newLogFileStreamReader(iter.masterClient, iter.chunks)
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
			entries, cacheable, err := loadLogFileEntriesFn(iter.masterClient, chunk)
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
