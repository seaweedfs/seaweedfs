package abstract_sql

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// PathListSqlGenerator is implemented by a generator whose rows are keyed by
// their path. GetSqlListPath selects directory, name and, for the rows of dir
// only, meta of the rows with after < path and from <= path < to, in path order.
type PathListSqlGenerator interface {
	GetSqlListPath(tableName, dir, after, from, to string, limit int64) (string, []interface{})
}

// In path order a directory's children interleave with their own subtrees,
// such as the versions of an object. A listing reads growing batches of the
// directory's range and skips subtree rows in Go; past pathListMaxSkip rows of
// one subtree it queries again from the end of that subtree, starting over
// with a small batch, as the rows a cut-short batch still holds are read anyway.
var (
	pathListMinBatch int64 = 8
	pathListMaxBatch int64 = 4096
	pathListMaxSkip        = 64
)

// SetPathListBatchesForTest lets tests drive a listing across batches and
// subtree skips. It returns the previous values.
func SetPathListBatchesForTest(minBatch, maxBatch int64, maxSkip int) (int64, int64, int) {
	prevMin, prevMax, prevSkip := pathListMinBatch, pathListMaxBatch, pathListMaxSkip
	pathListMinBatch, pathListMaxBatch, pathListMaxSkip = minBatch, maxBatch, maxSkip
	return prevMin, prevMax, prevSkip
}

// listDirectoryByPath lists the children of a directory, stored under shortPath in
// table, from a generator that keys rows by path.
func (store *AbstractSqlStore) listDirectoryByPath(ctx context.Context, gen PathListSqlGenerator, db TxOrDB, table string, shortPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc filer.ListEachEntryFunc) (lastFileName string, err error) {
	dir := string(shortPath)
	childPrefix := ChildPathPrefix(dir)
	base := ""
	if table != DEFAULT_TABLE {
		base = bucketBase(table)
	}
	from := childPrefix + prefix
	to, _ := PrefixEnd(from)
	after := ""
	if start := childPrefix + startFileName; !includeStartFile {
		after = start
	} else if start > from {
		from = start
	}

	// As in the directory-keyed listing, limit+1 entries are read.
	want := limit + 1
	batch := min(max(want, pathListMinBatch), pathListMaxBatch)
	for want > 0 {
		sqlText, args := gen.GetSqlListPath(table, dir, after, from, to, batch)
		entries, read, resume, err := readPathListBatch(ctx, db, sqlText, args, base, dir, childPrefix, want)
		if err != nil {
			return lastFileName, err
		}
		for _, entry := range entries {
			lastFileName = entry.Name()
			more, eachErr := eachEntryFunc(entry)
			if eachErr != nil {
				return lastFileName, fmt.Errorf("failed to process eachEntryFunc: %w", eachErr)
			}
			if !more {
				return lastFileName, nil
			}
		}
		want -= int64(len(entries))
		switch {
		case resume.cut:
			after, from, batch = "", resume.skipTo, pathListMinBatch
			continue
		case read < batch:
			return lastFileName, nil
		case resume.skipTo != "":
			after, from = "", resume.skipTo
		default:
			after = resume.after
		}
		next := batch * 2
		if n := int64(len(entries)); n > 0 {
			// Closing the rows reads the rest of a batch, so ask for about
			// as many rows as the remaining entries took so far.
			next = min(next, min(want, pathListMaxBatch)*read/n*5/4+pathListMinBatch)
		}
		batch = min(next, pathListMaxBatch)
	}
	return lastFileName, nil
}

type pathListResume struct {
	after  string // the last row read has this path and nothing below it to skip
	skipTo string // the last row read lies in a subtree ending before this path
	cut    bool   // the batch was left unread past pathListMaxSkip rows of that subtree
}

// readPathListBatch returns up to want children of dir from one batch, and
// where the next batch starts. read counts the rows taken from the batch.
func readPathListBatch(ctx context.Context, db TxOrDB, sqlText string, args []interface{}, base, dir, childPrefix string, want int64) (entries []*filer.Entry, read int64, resume pathListResume, err error) {
	rows, err := db.QueryContext(ctx, sqlText, args...)
	if err != nil {
		return nil, 0, resume, fmt.Errorf("list %s%s : %v", base, dir, err)
	}
	// A transaction has one connection, and the callback may query on it (a
	// hard link's KvGet), so entries are handed over after the rows close.
	defer rows.Close()

	skipping, skipped := "", 0
	decode := filer.ListedEntryDecoder(ctx)
	for rows.Next() {
		var rowDir, name string
		var data []byte
		if err = rows.Scan(&rowDir, &name, &data); err != nil {
			return nil, read, resume, fmt.Errorf("scan %s%s: %v", base, dir, err)
		}
		read++
		if rowDir != dir {
			rowPath := ChildPathPrefix(rowDir) + name
			child, _, below := strings.Cut(strings.TrimPrefix(rowPath, childPrefix), "/")
			if !below {
				resume = pathListResume{after: rowPath}
				continue
			}
			if child != skipping {
				skipping, skipped = child, 0
			}
			skipped++
			resume = pathListResume{skipTo: childPrefix + child + "0", cut: skipped >= pathListMaxSkip}
			if resume.cut {
				break
			}
			continue
		}
		resume = pathListResume{after: childPrefix + name}
		// The path as it is keyed, which finds the entry again.
		entry := &filer.Entry{FullPath: util.FullPath(base + childPrefix + name)}
		if err = decode(entry, util.MaybeDecompressData(data)); err != nil {
			return nil, read, resume, fmt.Errorf("scan decode %s : %v", entry.FullPath, err)
		}
		entries = append(entries, entry)
		if int64(len(entries)) == want {
			break
		}
	}
	if err = rows.Err(); err != nil {
		return nil, read, resume, fmt.Errorf("list %s%s: %w", base, dir, err)
	}
	return entries, read, resume, nil
}

// ChildPathPrefix returns what a path keyed by directory and name starts with
// for the children of dir. An object key with several slashes in a row makes
// directories that end in one, such as "/a/", which is not "/a".
func ChildPathPrefix(dir string) string {
	if dir == "" || dir == "/" {
		return dir
	}
	return dir + "/"
}

// PrefixEnd returns the least string greater than every string starting with
// p, in byte order. ok is false when there is none.
func PrefixEnd(p string) (end string, ok bool) {
	for len(p) > 0 {
		r, size := utf8.DecodeLastRuneInString(p)
		p = p[:len(p)-size]
		if r == utf8.MaxRune || r == utf8.RuneError && size == 1 {
			continue
		}
		r++
		if r >= 0xD800 && r <= 0xDFFF {
			r = 0xE000
		}
		return p + string(r), true
	}
	return "", false
}
