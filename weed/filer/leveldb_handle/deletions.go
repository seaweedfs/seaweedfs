package leveldb_handle

import (
	"encoding/binary"

	leveldb_util "github.com/syndtr/goleveldb/leveldb/util"
)

func DeletionsKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64(deletionsPrefix[:len(deletionsPrefix):len(deletionsPrefix)], id)
}

// EachDeletions calls each with the rows stored under DeletionsKey, by id.
func (d *DB) EachDeletions(each func(id uint64, value []byte)) error {
	iter := d.NewIterator(leveldb_util.BytesPrefix(deletionsPrefix), nil)
	defer iter.Release()
	for iter.Next() {
		if key := iter.Key(); len(key) == len(deletionsPrefix)+8 { // shorter than any key of a store
			each(binary.BigEndian.Uint64(key[len(deletionsPrefix):]), iter.Value())
		}
	}
	return iter.Error()
}
