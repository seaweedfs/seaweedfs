package leveldb_handle

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"
)

var (
	// ErrLogTrimmed is for a reader that needs records which are gone.
	ErrLogTrimmed = errors.New("change log does not go back that far")
	// ErrLogGap is for a record that does not follow the last one.
	ErrLogGap = errors.New("change does not follow the last one")

	// shorter than any key of a store, which starts with a 16-byte hash or id
	logPrefix = []byte("\x00log")
)

const trimBatchSize = 1000

// LogRecord is one batch written to a DB whose log is on. The record is part of
// the batch, so a crash leaves both or none.
type LogRecord struct {
	Position uint64 // rises by one per record
	Term     uint64 // of the owner that made the change
	Changes  []byte // leveldb.Batch.Dump
}

type changeLog struct {
	term uint64 // 0 while the log is off, guarded by DB.commitMu

	mu     sync.Mutex
	last   LogRecord
	lastOf *leveldb.DB   // that last was read from, nil if unknown
	added  chan struct{} // closed by the next record
}

func logKey(position uint64) []byte {
	return binary.BigEndian.AppendUint64(logPrefix[:len(logPrefix):len(logPrefix)], position)
}

func (r LogRecord) value() []byte {
	return append(binary.BigEndian.AppendUint64(make([]byte, 0, 8+len(r.Changes)), r.Term), r.Changes...)
}

func toLogRecord(key, value []byte) (LogRecord, error) {
	if len(key) != len(logPrefix)+8 || len(value) < 8 {
		return LogRecord{}, fmt.Errorf("bad change log record %x", key)
	}
	return LogRecord{
		Position: binary.BigEndian.Uint64(key[len(logPrefix):]),
		Term:     binary.BigEndian.Uint64(value),
		Changes:  append([]byte(nil), value[8:]...),
	}, nil
}

// StartLog logs every change from here on with the term of the owner.
func (d *DB) StartLog(term uint64) error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	last, err := d.LastLog()
	if err != nil {
		return err
	}
	if term == 0 || term < last.Term {
		return fmt.Errorf("term %d after %d", term, last.Term)
	}
	d.log.term = term
	return nil
}

// StopLog returns once no logged change is on its way.
func (d *DB) StopLog() {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	d.log.term = 0
}

// LastLog returns the last record without its changes, a zero one for none.
func (d *DB) LastLog() (LogRecord, error) {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	return d.lastLog()
}

func (d *DB) lastLog() (LogRecord, error) {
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

// writeLogged writes batch, with its record if the log is on. The caller holds
// commitMu.
func (d *DB) writeLogged(batch *leveldb.Batch, wo *opt.WriteOptions) error {
	if d.log.term == 0 || batch.Len() == 0 {
		return d.Write(batch, wo)
	}
	return d.writeRecord(wo, func(last LogRecord) (LogRecord, error) {
		return LogRecord{Position: last.Position + 1, Term: d.log.term, Changes: batch.Dump()}, nil
	})
}

// writeRecord writes the changes of the record that next makes, and the record.
// It asks next again after a reopen, which can bring back a write that failed.
func (d *DB) writeRecord(wo *opt.WriteOptions, next func(last LogRecord) (LogRecord, error)) error {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	err := d.write(func(db *leveldb.DB) error {
		last, err := d.log.lastIn(db)
		if err != nil {
			return err
		}
		record, err := next(last)
		if err != nil {
			return err
		}
		batch := new(leveldb.Batch)
		if err := batch.Load(slices.Clip(record.Changes)); err != nil {
			return fmt.Errorf("change %d: %w", record.Position, err)
		}
		batch.Put(logKey(record.Position), record.value())
		if err := db.Write(batch, wo); err != nil {
			d.log.lastOf = nil // it may be stored all the same
			return err
		}
		record.Changes = nil
		d.log.last, d.log.lastOf = record, db
		return nil
	})
	if err == nil && d.log.added != nil {
		close(d.log.added)
		d.log.added = nil
	}
	return err
}

// ApplyLog makes the change of another DB's record here, and keeps the record.
func (d *DB) ApplyLog(record LogRecord, wo *opt.WriteOptions) error {
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	tried := false
	return d.writeRecord(wo, func(last LogRecord) (LogRecord, error) {
		again := tried && record.Position == last.Position && record.Term == last.Term
		if d.log.term != 0 || !again && (record.Position != last.Position+1 || record.Term < last.Term) {
			return record, fmt.Errorf("%w: %d of term %d after %d of term %d", ErrLogGap, record.Position, record.Term, last.Position, last.Term)
		}
		tried = true
		return record, nil
	})
}

// ReadLog hands on the records after a position until each returns false. The db
// can not be reopened meanwhile, so each must not wait for anything.
func (d *DB) ReadLog(after uint64, each func(LogRecord) bool) error {
	slice := leveldb_util.BytesPrefix(logPrefix)
	slice.Start = logKey(after + 1)
	iter := d.NewIterator(slice, nil)
	defer iter.Release()
	for next := after + 1; iter.Next(); next++ {
		record, err := toLogRecord(iter.Key(), iter.Value())
		if err != nil {
			return err
		}
		if record.Position != next {
			return fmt.Errorf("%w: %d is there, not %d", ErrLogTrimmed, record.Position, next)
		}
		if !each(record) {
			return nil
		}
	}
	return iter.Error()
}

// LogAdded is closed when the log has a record after position.
func (d *DB) LogAdded(position uint64) (<-chan struct{}, error) {
	d.log.mu.Lock()
	defer d.log.mu.Unlock()
	last, err := d.lastLog()
	if err != nil {
		return nil, err
	}
	if last.Position > position {
		added := make(chan struct{})
		close(added)
		return added, nil
	}
	if d.log.added == nil {
		d.log.added = make(chan struct{})
	}
	return d.log.added, nil
}

// TrimLog deletes the records up to a position. The last one stays, as it says
// where the log is.
func (d *DB) TrimLog(through uint64) error {
	last, err := d.LastLog()
	if err != nil || last.Position == 0 {
		return err
	}
	slice := leveldb_util.BytesPrefix(logPrefix)
	slice.Limit = logKey(min(through, last.Position-1) + 1)
	for {
		batch := new(leveldb.Batch)
		iter := d.NewIterator(slice, nil)
		for batch.Len() < trimBatchSize && iter.Next() {
			batch.Delete(iter.Key())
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
