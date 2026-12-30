package leveldb_handle

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

var (
	// ErrLogTrimmed is for a reader that needs records which are gone.
	ErrLogTrimmed = errors.New("change log does not go back that far")
	// ErrLogGap is for a record that does not follow the last one.
	ErrLogGap = errors.New("change does not follow the last one")

	// shorter than any key of a store, which starts with a 16-byte hash or id
	logPrefix = []byte("\x00log")
	// position of the first record since a change that was not logged
	logBeganKey = []byte("\x00began")
	// chunks to delete once the copies have the change that let go of them
	deletionsPrefix = []byte("\x00del")
	// only in records, which put these to tell what their changes are of
	changedDirPrefix = []byte("\x00dir")
	handedOverKey    = []byte("\x00over")
)

const (
	trimBatchSize = 1000
	copyBatchSize = 1 << 20
)

// LogRecord is one batch written to a DB whose log is on. The record is part of
// the batch, so a crash leaves both or none.
type LogRecord struct {
	// Position rises with every record. It is the time in ns or later, so that
	// an owner which lost its last records does not use their positions again.
	Position uint64
	After    uint64 // position of the record before
	Term     uint64 // of the owner that made the change, 0 for changes that are not in the log
	Changes  []byte // leveldb.Batch.Dump
}

type changeLog struct {
	term    uint64 // 0 while the log is off, guarded by DB.commitMu
	follows bool   // the log of another DB, guarded by DB.commitMu

	mu     sync.Mutex
	last   LogRecord
	lastOf *leveldb.DB // that last was read from, nil if unknown

	former    uint64 // position of the last record from before StartLog
	hasFormer bool   // false until the first record after it

	onRecord func(position uint64)
	hasLease func() bool // nil for always
	now      func() time.Time
}

func logKey(position uint64) []byte {
	return binary.BigEndian.AppendUint64(logPrefix[:len(logPrefix):len(logPrefix)], position)
}

func (r LogRecord) value() []byte {
	value := binary.BigEndian.AppendUint64(make([]byte, 0, 16+len(r.Changes)), r.Term)
	value = binary.BigEndian.AppendUint64(value, r.After)
	if r.Term == 0 {
		return value
	}
	return append(value, r.Changes...)
}

func toLogRecord(key, value []byte) (LogRecord, error) {
	if len(key) != len(logPrefix)+8 || len(value) < 16 {
		return LogRecord{}, fmt.Errorf("bad change log record %x", key)
	}
	return LogRecord{
		Position: binary.BigEndian.Uint64(key[len(logPrefix):]),
		Term:     binary.BigEndian.Uint64(value),
		After:    binary.BigEndian.Uint64(value[8:]),
		Changes:  append([]byte(nil), value[16:]...),
	}, nil
}

// OnRecord sets what is called after a record is stored, before the db is used.
func (d *DB) OnRecord(fn func(position uint64)) {
	d.log.onRecord = fn
}

// CheckLease sets what a change of the owner asks right before and after it is
// stored, before the db is used.
func (d *DB) CheckLease(hasLease func() bool) {
	d.log.hasLease = hasLease
}

// LogClock sets the clock that positions are on, before the db is used.
func (d *DB) LogClock(now func() time.Time) {
	d.log.now = now
}

// StartLog logs every change from here on with the term of the owner.
func (d *DB) StartLog(term uint64) {
	d.setLog(term, false)
}

// FollowLog refuses every change but those of ApplyLog once the db is a copy.
func (d *DB) FollowLog() {
	d.setLog(0, true)
}

// StopLog returns once no logged change is on its way.
func (d *DB) StopLog() {
	d.setLog(0, false)
}

func (d *DB) setLog(term uint64, follows bool) {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	d.setLogLocked(term, follows)
}

func (d *DB) setLogLocked(term uint64, follows bool) {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	if term != d.log.term {
		d.log.hasFormer = false
	}
	d.log.term, d.log.follows = term, follows
}

// HandOverLog is FollowLog for an owner that has sent the events of all its
// changes. Its last record says so.
func (d *DB) HandOverLog() error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	batch := new(leveldb.Batch)
	batch.Delete(handedOverKey)
	if d.log.term != 0 {
		if err := d.writeLogged(batch, nil); err != nil {
			return err
		}
	}
	d.setLogLocked(0, true)
	return nil
}

// ChangedDirKey is written, with the directory as its value, beside the changes
// in a directory. Their own keys only have its hash. It is shorter than any key
// of a store, so that it is never taken for one.
func ChangedDirKey(dir string) []byte {
	h := fnv.New64a()
	h.Write([]byte(dir))
	return h.Sum(changedDirPrefix[:len(changedDirPrefix):len(changedDirPrefix)])
}

func ToChangedDir(key, value []byte) (dir string, found bool) {
	if !isChangedDir(key) {
		return "", false
	}
	return string(value), true
}

func isChangedDir(key []byte) bool {
	return len(key) == len(changedDirPrefix)+8 && bytes.HasPrefix(key, changedDirPrefix)
}

func IsHandedOver(key []byte) bool {
	return bytes.Equal(key, handedOverKey)
}

// isForLog has commitMu held.
func (d *DB) isForLog(key []byte) bool {
	return d.log.term != 0 || !isChangedDir(key)
}

// FormerLog hands on the last records from before StartLog, those of the time
// within, and returns the position they start at.
func (d *DB) FormerLog(within time.Duration, each func(LogRecord) error) (from uint64, err error) {
	last, err := d.LastLog()
	if err != nil {
		return 0, err
	}
	d.log.mu.Lock()
	former := last.Position
	if d.log.hasFormer {
		former = d.log.former
	}
	d.log.mu.Unlock()
	if former == 0 {
		return 0, nil
	}
	from = former - min(former, uint64(within))
	iter := d.NewIterator(&leveldb_util.Range{Start: logKey(from), Limit: logKey(former + 1)}, nil)
	defer iter.Release()
	for iter.Next() {
		record, err := toLogRecord(iter.Key(), iter.Value())
		if err == nil && record.Term != 0 {
			err = each(record)
		}
		if err != nil {
			return from, err
		}
	}
	return from, iter.Error()
}

// LastLog returns the last record without its changes, a zero one for none.
func (d *DB) LastLog() (LogRecord, error) {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	db, err := d.acquire()
	if err != nil {
		return LogRecord{}, err
	}
	defer d.mu.RUnlock()
	return d.log.lastIn(db)
}

func (l *changeLog) lastIn(db *leveldb.DB) (LogRecord, error) {
	if l.lastOf == db {
		return l.last, nil
	}
	iter := db.NewIterator(leveldb_util.BytesPrefix(logPrefix), nil)
	defer iter.Release()
	last := LogRecord{}
	if iter.Last() {
		var err error
		if last, err = toLogRecord(iter.Key(), iter.Value()); err != nil {
			return last, err
		}
	}
	if err := iter.Error(); err != nil {
		return LogRecord{}, err
	}
	last.Changes = nil
	l.last, l.lastOf = last, db
	return last, nil
}

// writeLogged writes batch, with its record if the log is on. A change that is
// not logged ends what the log can tell: a record of term 0 says so. The caller
// holds commitMu.
func (d *DB) writeLogged(batch *leveldb.Batch, wo *opt.WriteOptions) error {
	if batch.Len() == 0 {
		return nil
	}
	term := d.log.term
	if term == 0 {
		last, err := d.LastLog()
		if err != nil {
			return err
		}
		if last.Term == 0 {
			return d.Write(batch, wo)
		}
		if d.log.follows {
			return fmt.Errorf("%s: %w", d.name, filer.ErrFollowsLog)
		}
	}
	if d.log.hasLease != nil && !d.log.hasLease() {
		return fmt.Errorf("%s: the lease has run out: %w", d.name, filer.ErrFollowsLog)
	}
	if err := d.logChanges(term, batch.Dump(), wo); err != nil {
		return err
	}
	// stored after a takeover can begin, so it may be dropped: not ErrFollowsLog,
	// which would run the change again at the new owner
	if d.log.hasLease != nil && !d.log.hasLease() {
		return fmt.Errorf("%s: the lease ran out while the change was stored", d.name)
	}
	return nil
}

func (d *DB) logChanges(term uint64, changes []byte, wo *opt.WriteOptions) error {
	now := time.Now
	if d.log.now != nil {
		now = d.log.now
	}
	return d.writeRecord(wo, func(last LogRecord) (LogRecord, error) {
		position := max(last.Position+1, uint64(now().UnixNano()))
		return LogRecord{Position: position, After: last.Position, Term: term, Changes: changes}, nil
	})
}

// writeRecord writes the changes of the record that next makes, and the record.
// It asks next again after a reopen, which can bring back a write that failed.
func (d *DB) writeRecord(wo *opt.WriteOptions, next func(last LogRecord) (LogRecord, error)) error {
	position, err := d.writeNextRecord(wo, next)
	if err == nil && d.log.onRecord != nil {
		d.log.onRecord(position)
	}
	return err
}

func (d *DB) writeNextRecord(wo *opt.WriteOptions, next func(last LogRecord) (LogRecord, error)) (position uint64, err error) {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	err = d.write(func(db *leveldb.DB) error {
		last, err := d.log.lastIn(db)
		if err != nil {
			return err
		}
		record, err := next(last)
		if err != nil {
			return err
		}
		batch := new(leveldb.Batch)
		if len(record.Changes) > 0 {
			logged := new(leveldb.Batch)
			if err := logged.Load(slices.Clip(record.Changes)); err != nil {
				return fmt.Errorf("change %d: %w", record.Position, err)
			}
			if err := logged.Replay(storedChanges{batch}); err != nil {
				return fmt.Errorf("change %d: %w", record.Position, err)
			}
		}
		batch.Put(logKey(record.Position), record.value())
		if last.Term == 0 && record.Term != 0 {
			batch.Put(logBeganKey, binary.BigEndian.AppendUint64(nil, record.Position))
		}
		if err := db.Write(batch, wo); err != nil {
			d.log.lastOf = nil // it may be stored all the same
			return err
		}
		record.Changes = nil
		if d.log.term != 0 && !d.log.hasFormer {
			d.log.former, d.log.hasFormer = last.Position, true
		}
		d.log.last, d.log.lastOf = record, db
		position = record.Position
		return nil
	})
	return position, err
}

// storedChanges leaves out what is only for the log.
type storedChanges struct {
	*leveldb.Batch
}

func (s storedChanges) Put(key, value []byte) {
	if !isChangedDir(key) {
		s.Batch.Put(key, value)
	}
}

func (s storedChanges) Delete(key []byte) {
	if !IsHandedOver(key) {
		s.Batch.Delete(key)
	}
}

// ApplyLog makes the change of another DB's record here, and keeps the record.
func (d *DB) ApplyLog(record LogRecord, wo *opt.WriteOptions) error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	if d.log.term != 0 || record.Term == 0 {
		return fmt.Errorf("%w: %d of term %d to a db of term %d", ErrLogGap, record.Position, record.Term, d.log.term)
	}
	tried := false
	return d.writeRecord(wo, func(last LogRecord) (LogRecord, error) {
		again := tried && record.Position == last.Position && record.Term == last.Term
		if !again && (last.Term == 0 || record.After != last.Position || record.Position <= last.Position || record.Term < last.Term) {
			return record, fmt.Errorf("%w: %d of term %d comes after %d, not after %d of term %d", ErrLogGap, record.Position, record.Term, record.After, last.Position, last.Term)
		}
		tried = true
		return record, nil
	})
}

// LogBegan returns the time in ns from which on the db, or the one it is a copy
// of, has logged every change, and 0 if the last one was not logged.
func (d *DB) LogBegan() (uint64, error) {
	if last, err := d.LastLog(); err != nil || last.Term == 0 {
		return 0, err
	}
	value, err := d.Get(logBeganKey, nil)
	if err != nil {
		return 0, err
	}
	if len(value) != 8 {
		return 0, fmt.Errorf("bad start of the change log %x", value)
	}
	return binary.BigEndian.Uint64(value), nil
}

// ReadLog hands on the records after one that the reader has, until each
// returns false. The db can not be reopened meanwhile, so each must not wait
// for anything.
func (d *DB) ReadLog(after LogRecord, each func(LogRecord) bool) error {
	value, err := d.Get(logKey(after.Position), nil)
	if err != nil && err != leveldb.ErrNotFound {
		return err
	}
	if has, err := toLogRecord(logKey(after.Position), value); err != nil || has.Term != after.Term || after.Term == 0 {
		return fmt.Errorf("%w: no %d of term %d", ErrLogTrimmed, after.Position, after.Term)
	}
	slice := leveldb_util.BytesPrefix(logPrefix)
	slice.Start = logKey(after.Position + 1)
	iter := d.NewIterator(slice, nil)
	defer iter.Release()
	for position := after.Position; iter.Next(); {
		record, err := toLogRecord(iter.Key(), iter.Value())
		if err != nil {
			return err
		}
		if record.After != position || record.Term == 0 {
			return fmt.Errorf("%w: %d of term %d comes after %d, not %d", ErrLogTrimmed, record.Position, record.Term, record.After, position)
		}
		if !each(record) {
			return nil
		}
		position = record.Position
	}
	return iter.Error()
}

// Lacks reports whether the log never had a record of another DB's log. Records
// that were trimmed do not count.
func (d *DB) Lacks(record LogRecord) (bool, error) {
	slice := leveldb_util.BytesPrefix(logPrefix)
	slice.Start = logKey(record.Position)
	iter := d.NewIterator(slice, nil)
	defer iter.Release()
	if !iter.Next() {
		return true, iter.Error()
	}
	next, err := toLogRecord(iter.Key(), iter.Value())
	if next.Position == record.Position {
		return next.Term != record.Term, err
	}
	return next.After < record.Position, err
}

// TrimLog deletes the records before a position, and older ones of a log that
// takes more than maxSize. The last one stays, as it says where the log is.
func (d *DB) TrimLog(before uint64, maxSize int64) error {
	last, err := d.LastLog()
	if err != nil || last.Position == 0 {
		return err
	}
	slice := leveldb_util.BytesPrefix(logPrefix)
	if before, err = d.oversizedLog(slice, min(before, last.Position), last.Position, maxSize); err != nil {
		return err
	}
	slice.Limit = logKey(before)
	for {
		batch := new(leveldb.Batch)
		iter := d.NewIterator(slice, nil)
		for batch.Len() < trimBatchSize && iter.Next() {
			batch.Delete(iter.Key())
			slice.Start = append(slices.Clone(iter.Key()), 0) // not over the deleted ones again
		}
		err := iter.Error()
		iter.Release()
		if err != nil || batch.Len() == 0 {
			return err
		}
		if err = d.Write(batch, nil); err != nil {
			return err
		}
	}
}

// Size is 0 if the database is not open: it neither opens it nor counts as a use.
func (d *DB) Size() int64 {
	if !d.mu.TryRLock() {
		return 0
	}
	defer d.mu.RUnlock()
	if d.db == nil || d.closed.Load() {
		return 0
	}
	sizes, err := d.db.SizeOf([]leveldb_util.Range{{Limit: []byte{0xff}}})
	if err != nil {
		return 0
	}
	return sizes.Sum()
}

// oversizedLog returns before, or a later position that leaves half of maxSize.
func (d *DB) oversizedLog(log *leveldb_util.Range, before, last uint64, maxSize int64) (uint64, error) {
	size := func(from uint64) (int64, error) {
		db, err := d.acquire()
		if err != nil {
			return 0, err
		}
		defer d.mu.RUnlock()
		sizes, err := db.SizeOf([]leveldb_util.Range{{Start: logKey(from), Limit: log.Limit}})
		return sizes.Sum(), err
	}
	if left, err := size(before); err != nil || left <= maxSize {
		return before, err
	}
	low, high := before, last
	for low < high {
		middle := low + (high-low)/2
		left, err := size(middle)
		if err != nil {
			return before, err
		}
		if left > maxSize/2 {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low, nil
}

// Copy hands on all that the db has, as batches, and returns the record that
// this is the state after. The log itself is left out.
func (d *DB) Copy(each func(changes []byte) error) (LogRecord, error) {
	if err := d.beginLog(); err != nil {
		return LogRecord{}, err
	}
	iter := d.NewIterator(nil, nil)
	defer iter.Release()
	last, batch, size := LogRecord{}, new(leveldb.Batch), 0
	for iter.Next() {
		if bytes.HasPrefix(iter.Key(), logPrefix) {
			var err error
			if last, err = toLogRecord(iter.Key(), iter.Value()); err != nil {
				return last, err
			}
			continue
		}
		batch.Put(iter.Key(), iter.Value())
		if size += len(iter.Key()) + len(iter.Value()); size >= copyBatchSize {
			if err := each(batch.Dump()); err != nil {
				return last, err
			}
			batch, size = new(leveldb.Batch), 0
		}
	}
	if err := iter.Error(); err != nil {
		return last, err
	}
	if last.Term == 0 {
		return last, fmt.Errorf("%s: the log was stopped", d.name)
	}
	last.Changes = nil
	if batch.Len() == 0 {
		return last, nil
	}
	return last, each(batch.Dump())
}

// beginLog gives the state of a db that was not logged so far a position.
func (d *DB) beginLog() error {
	d.commitMu.RLock()
	defer d.commitMu.RUnlock()
	last, err := d.LastLog()
	if err != nil || last.Term != 0 {
		return err
	}
	if d.log.term == 0 {
		return fmt.Errorf("%s has no log", d.name)
	}
	return d.logChanges(d.log.term, nil, nil)
}

// EndCopy makes the db, filled with what Copy handed on, a copy that ApplyLog
// continues.
func (d *DB) EndCopy(last LogRecord) error {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	d.log.lastOf = nil
	return d.Put(logKey(last.Position), last.value(), syncWriteOptions)
}
