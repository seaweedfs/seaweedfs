package storage

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/opt"

	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/syndtr/goleveldb/leveldb"

	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// mark it every watermarkBatchSize operations
const watermarkBatchSize = 10000

var watermarkKey = []byte("idx_entry_watermark")

// counters as of a close, tagged with the .idx size and mtime they describe
var metricSnapshotKey = []byte("idx_metric_snapshot")

const metricSnapshotSize = 8 * 8

// levelDbRows is a bare database, or the one of an open map.
type levelDbRows interface {
	Get(key []byte, ro *opt.ReadOptions) ([]byte, error)
	Put(key, value []byte, wo *opt.WriteOptions) error
	Delete(key []byte, wo *opt.WriteOptions) error
}

type LevelDbNeedleMap struct {
	baseNeedleMapper
	dbFileName string
	// opened again after a write failed for lack of space
	db            *leveldb_handle.DB
	ldbOpts       *opt.Options
	ldbAccessLock sync.RWMutex
	exitChan      chan bool
	// no need to use atomic
	accessFlag  int64
	ldbTimeout  int64
	recordCount uint64
	version     needle.Version
	metricStale bool
}

func NewLevelDbNeedleMap(dbFileName string, indexFile *os.File, opts *opt.Options, ldbTimeout int64, version needle.Version) (m *LevelDbNeedleMap, err error) {
	m = &LevelDbNeedleMap{dbFileName: dbFileName, version: version}
	m.indexFile = indexFile
	idxStat, err := indexFile.Stat()
	if err != nil {
		glog.Fatalf("stat file %s: %v", indexFile.Name(), err)
	}
	// Only the counters a clean close saved for this .idx prove that the
	// database holds every row.
	var mm *mapMetric
	var ok bool
	if m.db, err = leveldb_handle.OpenFileUnrepaired(dbFileName, opts); err == nil {
		if mm, ok, err = takeMetricSnapshot(m.db, idxStat); !ok {
			m.db.Close()
		}
		if err != nil {
			return nil, fmt.Errorf("load %s: %w", dbFileName, err)
		}
	}
	if !ok {
		glog.V(1).Infof("Start to Generate %s from %s", dbFileName, indexFile.Name())
		if err = generateLevelDbFile(dbFileName, indexFile); err != nil {
			return nil, fmt.Errorf("rebuild %s: %w", dbFileName, err)
		}
		glog.V(1).Infof("Finished Generating %s from %s", dbFileName, indexFile.Name())
		if mm, err = newNeedleMapMetricFromIndexFile(indexFile, version); err != nil {
			return nil, err
		}
		if m.db, err = leveldb_handle.OpenFileUnrepaired(dbFileName, opts); err != nil {
			return nil, err
		}
	}
	m.indexFileOffset = idxStat.Size()
	glog.V(1).Infof("Loading %s... , watermark: %d", dbFileName, getWatermark(m.db))
	m.recordCount = uint64(m.indexFileOffset / NeedleMapEntrySize)
	watermark := (m.recordCount / watermarkBatchSize) * watermarkBatchSize
	err = setWatermark(m.db, watermark)
	if err != nil {
		m.db.Close()
		return nil, fmt.Errorf("set watermark for %s: %w", dbFileName, err)
	}
	m.mapMetric = *mm
	m.ldbTimeout = ldbTimeout
	if m.ldbTimeout > 0 {
		m.ldbOpts = opts
		m.exitChan = make(chan bool, 1)
		m.accessFlag = 0
		go lazyLoadingRoutine(m)
	}
	return
}

func generateLevelDbFile(dbFileName string, indexFile *os.File) (err error) {
	stat, err := indexFile.Stat()
	if err != nil {
		return err
	}
	var watermark uint64
	db, openErr := leveldb.OpenFile(dbFileName, &opt.Options{ErrorIfMissing: true})
	if openErr == nil {
		watermark = getWatermark(db)
	} else if !os.IsNotExist(openErr) && !errors.IsCorrupted(openErr) {
		// for example, another process has it open
		return openErr
	}
	// Compare in entries, not bytes: watermark*NeedleMapEntrySize can overflow
	// uint64 for a corrupted watermark and wrap past the size check.
	if watermark == 0 || watermark > uint64(stat.Size())/NeedleMapEntrySize {
		// Replaying over the old database would keep keys the index lacks.
		if openErr == nil {
			db.Close()
		}
		if err = os.RemoveAll(dbFileName); err != nil {
			return err
		}
		if db, err = leveldb.OpenFile(dbFileName, nil); err != nil {
			return err
		}
		watermark = 0
	}
	glog.V(1).Infof("generateLevelDbFile %s, watermark %d, idx size %d", dbFileName, watermark, stat.Size())
	err = idx.WalkIndexFile(indexFile, watermark, func(key NeedleId, offset Offset, size Size) error {
		if !offset.IsZero() && !size.IsDeleted() {
			return levelDbWrite(db, key, offset, size, false, 0)
		}
		// like Delete, keep where the needle was for readDeleted
		old, getErr := levelDbGet(db, key)
		if getErr != nil {
			return getErr
		}
		if old != nil && old.Size.IsDeleted() {
			return nil
		} else if old != nil && old.Size.IsValid() {
			return levelDbWrite(db, key, old.Offset, -old.Size, false, 0)
		}
		return levelDbDelete(db, key)
	})
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		return nil
	}
	// The index has every row, so a damaged database need not fail the load.
	if rmErr := os.RemoveAll(dbFileName); rmErr != nil || watermark == 0 {
		return err
	}
	glog.Warningf("replay %s into %s: %v; rebuilding it", indexFile.Name(), dbFileName, err)
	return generateLevelDbFile(dbFileName, indexFile)
}

func (m *LevelDbNeedleMap) Get(key NeedleId) (element *needle_map.NeedleValue, ok bool) {
	if m.ldbTimeout > 0 {
		if err := m.ensureLdbLoaded(); err != nil {
			return nil, false
		}
		defer m.ldbAccessLock.RUnlock()
	}
	return m.getFromDb(key)
}

func (m *LevelDbNeedleMap) getFromDb(key NeedleId) (element *needle_map.NeedleValue, ok bool) {
	element, err := levelDbGet(m.db, key)
	return element, err == nil && element != nil
}

func (m *LevelDbNeedleMap) Put(key NeedleId, offset Offset, size Size) error {
	var oldSize Size
	var watermark uint64
	if m.ldbTimeout > 0 {
		if err := m.ensureLdbLoaded(); err != nil {
			return err
		}
		defer m.ldbAccessLock.RUnlock()
	}
	if oldNeedle, ok := m.getFromDb(key); ok {
		oldSize = oldNeedle.Size
	}
	// write to index file first
	if err := m.appendToIndexFile(key, offset, size); err != nil {
		return fmt.Errorf("cannot write to indexfile %s: %v", m.indexFile.Name(), err)
	}
	m.logPut(key, oldSize, size)
	m.MaybeSetMaxNeedleEnd(offset, size, m.version)
	m.recordCount++
	if m.recordCount%watermarkBatchSize != 0 || m.metricStale {
		watermark = 0
	} else {
		watermark = (m.recordCount / watermarkBatchSize) * watermarkBatchSize
		glog.V(1).Infof("put cnt:%d for %s,watermark: %d", m.recordCount, m.dbFileName, watermark)
	}
	return m.storeRow(key, offset, size, watermark)
}

// A row that only reached the .idx must be replayed on the next open: save no
// counters that skip the replay, and no watermark past the row.
func (m *LevelDbNeedleMap) storeRow(key NeedleId, offset Offset, size Size, watermark uint64) error {
	err := levelDbWrite(m.db, key, offset, size, watermark != 0, watermark)
	if err != nil {
		m.metricStale = true
	}
	return err
}

func (m *LevelDbNeedleMap) truncateIndex(offset int64) error {
	if err := m.baseNeedleMapper.truncateIndex(offset); err != nil {
		return err
	}
	m.recordCount = uint64(offset / NeedleMapEntrySize)
	m.metricStale = true
	return nil
}

// caller must keep writes out so the counters match the .idx it stats
func (m *LevelDbNeedleMap) saveMetricSnapshot() {
	if m.metricStale || m.db == nil || m.indexFile == nil {
		return
	}
	if err := m.indexFile.Sync(); err != nil {
		glog.Warningf("sync %s before saving counters: %v", m.indexFile.Name(), err)
		return
	}
	stat, err := m.indexFile.Stat()
	if err != nil {
		glog.Warningf("stat %s before saving counters: %v", m.indexFile.Name(), err)
		return
	}
	// a failed append can leave part of a row the counters never saw
	if stat.Size() != m.indexFileOffset {
		return
	}
	buf := make([]byte, metricSnapshotSize)
	for i, v := range []uint64{
		uint64(stat.Size()),
		uint64(stat.ModTime().UnixNano()),
		uint64(m.FileCount()),
		uint64(m.DeletedCount()),
		m.ContentSize(),
		m.DeletedSize(),
		uint64(m.MaxFileKey()),
		uint64(m.MaxNeedleEnd()),
	} {
		util.Uint64toBytes(buf[i*8:], v)
	}
	if err := m.db.Put(metricSnapshotKey, buf, nil); err != nil {
		glog.Warningf("save counters for %s: %v", m.dbFileName, err)
	}
}

// consumed on open so a crash later in the session leaves nothing to trust
func takeMetricSnapshot(db levelDbRows, idxStat os.FileInfo) (*mapMetric, bool, error) {
	data, err := db.Get(metricSnapshotKey, nil)
	if err == leveldb.ErrNotFound {
		return nil, false, nil
	}
	// left in place, even unreadable, it could vouch for a replay cut short after this
	if err = db.Delete(metricSnapshotKey, nil); err != nil {
		return nil, false, fmt.Errorf("drop saved counters: %w", err)
	}
	if len(data) != metricSnapshotSize {
		return nil, false, nil
	}
	field := func(i int) uint64 { return util.BytesToUint64(data[i*8 : i*8+8]) }
	if int64(field(0)) != idxStat.Size() || int64(field(1)) != idxStat.ModTime().UnixNano() {
		glog.V(1).Infof("saved counters do not match %s (size %d, mtime %v); recounting", idxStat.Name(), idxStat.Size(), idxStat.ModTime())
		return nil, false, nil
	}
	return &mapMetric{
		FileCounter:         uint32(field(2)),
		DeletionCounter:     uint32(field(3)),
		FileByteCounter:     field(4),
		DeletionByteCounter: field(5),
		MaximumFileKey:      field(6),
		MaximumNeedleEnd:    int64(field(7)),
	}, true, nil
}

func getWatermark(db levelDbRows) uint64 {
	data, err := db.Get(watermarkKey, nil)
	if err != nil || len(data) != 8 {
		glog.V(1).Infof("read previous watermark from db: %v, %d", err, len(data))
		return 0
	}
	return util.BytesToUint64(data)
}

func setWatermark(db levelDbRows, watermark uint64) error {
	glog.V(3).Infof("set watermark %d", watermark)
	var wmBytes = make([]byte, 8)
	util.Uint64toBytes(wmBytes, watermark)
	if err := db.Put(watermarkKey, wmBytes, nil); err != nil {
		return fmt.Errorf("failed to setWatermark: %w", err)
	}
	return nil
}

// levelDbGet returns nil when the key has no row.
func levelDbGet(db levelDbRows, key NeedleId) (*needle_map.NeedleValue, error) {
	bytes := make([]byte, NeedleIdSize)
	NeedleIdToBytes(bytes, key)
	data, err := db.Get(bytes, nil)
	if err == leveldb.ErrNotFound || err == nil && len(data) != OffsetSize+SizeSize {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &needle_map.NeedleValue{
		Key:    key,
		Offset: BytesToOffset(data[0:OffsetSize]),
		Size:   BytesToSize(data[OffsetSize : OffsetSize+SizeSize]),
	}, nil
}

func levelDbWrite(db levelDbRows, key NeedleId, offset Offset, size Size, updateWatermark bool, watermark uint64) error {

	bytes := needle_map.ToBytes(key, offset, size)

	if err := db.Put(bytes[0:NeedleIdSize], bytes[NeedleIdSize:NeedleIdSize+OffsetSize+SizeSize], nil); err != nil {
		return fmt.Errorf("failed to write leveldb: %w", err)
	}
	// set watermark
	if updateWatermark {
		return setWatermark(db, watermark)
	}
	return nil
}

func levelDbDelete(db levelDbRows, key NeedleId) error {
	bytes := make([]byte, NeedleIdSize)
	NeedleIdToBytes(bytes, key)
	return db.Delete(bytes, nil)
}

func (m *LevelDbNeedleMap) Delete(key NeedleId, offset Offset) error {
	var watermark uint64
	if m.ldbTimeout > 0 {
		if err := m.ensureLdbLoaded(); err != nil {
			return err
		}
		defer m.ldbAccessLock.RUnlock()
	}
	oldNeedle, err := levelDbGet(m.db, key)
	if err != nil {
		return fmt.Errorf("read needle %d from %s: %w", key, m.dbFileName, err)
	}
	if oldNeedle == nil || oldNeedle.Size.IsDeleted() {
		return nil
	}
	// write to index file first
	if err := m.appendToIndexFile(key, offset, TombstoneFileSize); err != nil {
		return err
	}
	m.logDelete(oldNeedle.Size)
	m.recordCount++
	if m.recordCount%watermarkBatchSize != 0 || m.metricStale {
		watermark = 0
	} else {
		watermark = (m.recordCount / watermarkBatchSize) * watermarkBatchSize
	}
	deletedSize := -oldNeedle.Size
	if deletedSize == 0 {
		// size=0 needles can't be marked deleted by negating, use tombstone
		deletedSize = TombstoneFileSize
	}
	return m.storeRow(key, oldNeedle.Offset, deletedSize, watermark)
}

func (m *LevelDbNeedleMap) Close() {
	m.ldbAccessLock.Lock()
	m.saveMetricSnapshot()
	m.ldbAccessLock.Unlock()
	if m.indexFile != nil {
		indexFileName := m.indexFile.Name()
		if err := m.indexFile.Sync(); err != nil {
			glog.Warningf("sync file %s failed: %v", indexFileName, err)
		}
		if err := m.indexFile.Close(); err != nil {
			glog.Warningf("close index file %s failed: %v", indexFileName, err)
		}
	}

	if m.db != nil {
		if err := m.db.Close(); err != nil {
			glog.Warningf("close levelDB failed: %v", err)
		}
	}
	if m.ldbTimeout > 0 {
		m.exitChan <- true
	}
}

func (m *LevelDbNeedleMap) Destroy() error {
	m.Close()
	os.Remove(m.indexFile.Name())
	return os.RemoveAll(m.dbFileName)
}

func (m *LevelDbNeedleMap) UpdateNeedleMap(v *Volume, indexFile *os.File, opts *opt.Options, ldbTimeout int64) error {
	if v.nm != nil {
		v.nm.Close()
		v.nm = nil
	}
	defer func() {
		if v.tmpNm != nil {
			v.tmpNm.Close()
			v.tmpNm = nil
		}
	}()
	levelDbFile := v.FileName(".ldb")
	m.indexFile = indexFile
	err := os.RemoveAll(levelDbFile)
	if err != nil {
		return err
	}
	if err = os.Rename(v.FileName(".cpldb"), levelDbFile); err != nil {
		return fmt.Errorf("rename %s: %v", levelDbFile, err)
	}

	db, err := openOrRecoverLevelDb(levelDbFile, opts)
	if err != nil {
		return err
	}
	m.db = db

	stat, e := indexFile.Stat()
	if e != nil {
		glog.Fatalf("stat file %s: %v", indexFile.Name(), e)
		return e
	}
	m.indexFileOffset = stat.Size()
	m.recordCount = uint64(stat.Size() / NeedleMapEntrySize)

	//set watermark
	watermark := (m.recordCount / watermarkBatchSize) * watermarkBatchSize
	err = setWatermark(db, uint64(watermark))
	if err != nil {
		glog.Fatalf("setting watermark failed %s: %v", indexFile.Name(), err)
		return err
	}
	v.nm = m
	v.tmpNm = nil
	m.ldbTimeout = ldbTimeout
	if m.ldbTimeout > 0 {
		m.ldbOpts = opts
		m.exitChan = make(chan bool, 1)
		m.accessFlag = 0
		go lazyLoadingRoutine(m)
	}
	return e
}

func (m *LevelDbNeedleMap) DoOffsetLoading(v *Volume, indexFile *os.File, startFrom uint64) (err error) {
	glog.V(0).Infof("loading idx to leveldb from offset %d for file: %s", startFrom, indexFile.Name())
	version := needle.GetCurrentVersion()
	if v != nil {
		version = v.Version()
	}
	m.version = version
	dbFileName := v.FileName(".cpldb")
	if startFrom == 0 {
		// A new compaction must never inherit keys from an abandoned copy.
		if err = os.RemoveAll(dbFileName); err != nil {
			return err
		}
	}
	db, dbErr := leveldb.OpenFile(dbFileName, nil)
	defer func() {
		if dbErr == nil {
			db.Close()
		}
		if err != nil {
			os.RemoveAll(dbFileName)
		}

	}()
	if dbErr != nil {
		if errors.IsCorrupted(dbErr) {
			db, dbErr = leveldb.RecoverFile(dbFileName, nil)
		}
		if dbErr != nil {
			return dbErr
		}
	}

	err = idx.WalkIndexFile(indexFile, startFrom, func(key NeedleId, offset Offset, size Size) (e error) {
		m.mapMetric.MaybeSetMaxFileKey(key)
		m.mapMetric.MaybeSetMaxNeedleEnd(offset, size, version)
		bytes := make([]byte, NeedleIdSize)
		NeedleIdToBytes(bytes[0:NeedleIdSize], key)
		validRow := !offset.IsZero() && !size.IsDeleted()
		if validRow {
			m.mapMetric.FileCounter++
		}
		// fresh loading
		if startFrom == 0 {
			if validRow {
				m.mapMetric.FileByteCounter += uint64(size)
			}
			e = levelDbWrite(db, key, offset, size, false, 0)
			return e
		}
		// increment loading
		data, err := db.Get(bytes, nil)
		if err != nil {
			if !strings.Contains(strings.ToLower(err.Error()), "not found") {
				// unexpected error
				return err
			}
			// new needle, unlikely happen
			if validRow {
				m.mapMetric.FileByteCounter += uint64(size)
			}
			e = levelDbWrite(db, key, offset, size, false, 0)
		} else {
			// needle is found
			oldSize := BytesToSize(data[OffsetSize : OffsetSize+SizeSize])
			oldOffset := BytesToOffset(data[0:OffsetSize])
			if validRow {
				// updated needle
				m.mapMetric.FileByteCounter += uint64(size)
				if !oldOffset.IsZero() && oldSize.IsValid() {
					m.mapMetric.DeletionCounter++
					m.mapMetric.DeletionByteCounter += uint64(oldSize)
				}
				e = levelDbWrite(db, key, offset, size, false, 0)
			} else {
				// deleted needle
				if oldSize > 0 {
					m.mapMetric.DeletionCounter++
					m.mapMetric.DeletionByteCounter += uint64(oldSize)
				}
				e = levelDbDelete(db, key)
			}
		}
		return e
	})
	return err
}

func (m *LevelDbNeedleMap) ensureLdbLoaded() error {
	for {
		m.ldbAccessLock.RLock()
		if m.db != nil {
			return nil
		}
		m.ldbAccessLock.RUnlock()
		m.ldbAccessLock.Lock()
		if m.db == nil {
			if err := reloadLdb(m); err != nil {
				m.ldbAccessLock.Unlock()
				return err
			}
		}
		m.ldbAccessLock.Unlock()
	}
}

func reloadLdb(m *LevelDbNeedleMap) (err error) {
	if m.db != nil {
		return nil
	}
	glog.V(1).Infof("reloading leveldb %s", m.dbFileName)
	m.accessFlag = 1
	if m.db, err = openOrRecoverLevelDb(m.dbFileName, m.ldbOpts); err != nil {
		glog.Fatalf("RecoverFile %s failed:%v", m.dbFileName, err)
		return err
	}
	return nil
}

func openOrRecoverLevelDb(dbFileName string, opts *opt.Options) (*leveldb_handle.DB, error) {
	db, err := leveldb_handle.OpenFileUnrepaired(dbFileName, opts)
	if !errors.IsCorrupted(err) {
		return db, err
	}
	recovered, err := leveldb.RecoverFile(dbFileName, opts)
	if err != nil {
		return nil, err
	}
	if err = recovered.Close(); err != nil {
		return nil, err
	}
	return leveldb_handle.OpenFileUnrepaired(dbFileName, opts)
}

func unloadLdb(m *LevelDbNeedleMap) (err error) {
	m.ldbAccessLock.Lock()
	defer m.ldbAccessLock.Unlock()
	if m.db != nil {
		glog.V(1).Infof("reached max idle count, unload leveldb, %s", m.dbFileName)
		// a write reloads the db, so a close finding it unloaded relies on this
		m.saveMetricSnapshot()
		m.db.Close()
		m.db = nil
	}
	return nil
}

func lazyLoadingRoutine(m *LevelDbNeedleMap) (err error) {
	glog.V(1).Infof("lazyLoadingRoutine %s", m.dbFileName)
	var accessRecord int64
	accessRecord = 1
	for {
		select {
		case exit := <-m.exitChan:
			if exit {
				glog.V(1).Infof("exit from lazyLoadingRoutine")
				return nil
			}
		case <-time.After(time.Hour * 1):
			glog.V(1).Infof("timeout %s", m.dbFileName)
			if m.accessFlag == 0 {
				accessRecord++
				glog.V(1).Infof("accessRecord++")
				if accessRecord >= m.ldbTimeout {
					unloadLdb(m)
				}
			} else {
				glog.V(1).Infof("reset accessRecord %s", m.dbFileName)
				// reset accessRecord
				accessRecord = 0
				m.accessFlag = 0
			}
			continue
		}
	}
}
