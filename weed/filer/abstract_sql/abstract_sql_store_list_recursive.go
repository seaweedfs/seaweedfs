package abstract_sql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var _ filer.RecursiveLister = (*AbstractSqlStore)(nil)

// RecursiveListSqlGenerator is implemented by a generator whose rows are keyed
// by their path. GetSqlListRecursive selects directory, name and meta of the
// rows with after < path, from <= path and, unless to is empty, path < to, in
// path order.
type RecursiveListSqlGenerator interface {
	GetSqlListRecursive(tableName string, after, from, to string, limit int64) (string, []interface{})
}

// ListRecursivePrefixedEntries implements filer.RecursiveLister for a
// generator keyed by path, and for a directory whose subtree is in one table.
func (store *AbstractSqlStore) ListRecursivePrefixedEntries(ctx context.Context, dirPath, startPath util.FullPath, prefix string, limit int64, eachEntryFunc filer.ListEachEntryFunc) (lastPath util.FullPath, err error) {
	gen, ok := store.SqlGenerator.(RecursiveListSqlGenerator)
	if !ok {
		// the generator is set once, when the store is initialized
		return "", filer.ErrStoreCannotListRecursively
	}
	if store.SupportBucketTable && (dirPath == "/" || string(dirPath) == bucketsRoot) {
		return "", fmt.Errorf("%w: %s spans the bucket tables", filer.ErrUnsupportedRecursiveListing, dirPath)
	}
	db, table, shortPath, err := store.getTxOrDB(ctx, dirPath, true, false)
	if errors.Is(err, errNoTable) {
		return "", nil
	}
	if err != nil {
		if errors.Is(err, ErrInvalidBucketName) {
			return "", nil
		}
		return "", fmt.Errorf("findDB %s : %v", dirPath, err)
	}
	base := ""
	if table != DEFAULT_TABLE {
		base = bucketBase(table)
	}

	from := ChildPathPrefix(string(shortPath)) + prefix
	to, _ := PrefixEnd(from)
	after := string(startPath)
	if base != "" {
		switch {
		case strings.HasPrefix(after, base+"/"):
			after = after[len(base):]
		case after < base+"/":
			after = ""
		default:
			return "", nil
		}
	}
	sqlText, args := gen.GetSqlListRecursive(table, after, from, to, limit)
	rows, err := db.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return "", fmt.Errorf("list %s recursively: %v", dirPath, err)
	}
	defer rows.Close()

	// The callback may query the store (a hard link's record), so the entries
	// are handed over after the rows close.
	var entries []*filer.Entry
	decode := filer.ListedEntryDecoder(ctx)
	for rows.Next() {
		var dir, name string
		var data []byte
		if err = rows.Scan(&dir, &name, &data); err != nil {
			return lastPath, fmt.Errorf("scan %s: %v", dirPath, err)
		}
		// The path as it is keyed: a caller continues from the last one.
		entry := &filer.Entry{FullPath: util.FullPath(base + ChildPathPrefix(dir) + name)}
		if err = decode(entry, util.MaybeDecompressData(data)); err != nil {
			return lastPath, fmt.Errorf("decode %s : %v", entry.FullPath, err)
		}
		entries = append(entries, entry)
	}
	if err = rows.Err(); err != nil {
		return lastPath, fmt.Errorf("list %s recursively: %w", dirPath, err)
	}
	rows.Close()

	for _, entry := range entries {
		lastPath = entry.FullPath
		more, eachErr := eachEntryFunc(entry)
		if eachErr != nil {
			return lastPath, fmt.Errorf("failed to process eachEntryFunc: %w", eachErr)
		}
		if !more {
			break
		}
	}
	return lastPath, nil
}
