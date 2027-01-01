package abstract_sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestPrefixEnd(t *testing.T) {
	for p, want := range map[string]string{
		"/a/":          "/a0",
		"/a":           "/b",
		"/日本":          "/日\u672D",
		"/a\U0010FFFF": "/b",
		"/a퟿":          "/a",
	} {
		end, ok := PrefixEnd(p)
		require.True(t, ok, p)
		require.Equal(t, want, end, p)
		require.Less(t, p, end)
		require.Less(t, p+"\U0010FFFF\U0010FFFF", end)
	}
	_, ok := PrefixEnd("\U0010FFFF")
	require.False(t, ok)
}

// pathRowsDriver keeps rows by path, and answers the listing queries of
// pathRowsGen. A query that was asked before fails: the listing does not advance.
type pathRowsDriver struct {
	rows  []RowKey
	asked map[string]bool
}

type pathRowsGen struct {
	SqlGenerator
}

func (pathRowsGen) GetSqlListPath(_, dir, after, from, to string, limit int64) (string, []interface{}) {
	return "children", []interface{}{after, from, to, limit, dir}
}

func (pathRowsGen) GetSqlListRecursive(_, after, from, to string, limit int64) (string, []interface{}) {
	return "recursive", []interface{}{after, from, to, limit}
}

func (d *pathRowsDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *pathRowsDriver) Driver() driver.Driver                        { return nil }
func (d *pathRowsDriver) Prepare(string) (driver.Stmt, error)          { return nil, driver.ErrSkip }
func (d *pathRowsDriver) Close() error                                 { return nil }
func (d *pathRowsDriver) Begin() (driver.Tx, error)                    { return nil, driver.ErrSkip }

func (d *pathRowsDriver) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if asked := fmt.Sprintln(query, args); d.asked[asked] {
		return nil, fmt.Errorf("asked again: %s", asked)
	} else {
		d.asked[asked] = true
	}
	after, from, to, limit := args[0].Value.(string), args[1].Value.(string), args[2].Value.(string), args[3].Value.(int64)
	result := &pathRows{}
	for _, row := range d.rows {
		if path := ChildPathPrefix(row.Directory) + row.Name; path > after && path >= from && path < to && int64(len(result.rows)) < limit {
			result.rows = append(result.rows, row)
		}
	}
	return result, nil
}

type pathRows struct{ rows []RowKey }

func (r *pathRows) Columns() []string { return []string{"directory", "name", "meta"} }
func (r *pathRows) Close() error      { return nil }
func (r *pathRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	dest[0], dest[1], dest[2] = r.rows[0].Directory, r.rows[0].Name, []byte{}
	r.rows = r.rows[1:]
	return nil
}

func newPathRowsStore(t *testing.T, dirs ...string) (*AbstractSqlStore, *pathRowsDriver) {
	d := &pathRowsDriver{asked: map[string]bool{}}
	for _, dir := range dirs {
		for _, name := range []string{"-", "data", "x"} {
			d.rows = append(d.rows, EntryRowKey(dir, name))
		}
		for i := 0; i < 100; i++ {
			d.rows = append(d.rows, EntryRowKey(dir, fmt.Sprintf("a%02d", i)))
		}
	}
	sort.Slice(d.rows, func(i, j int) bool {
		return ChildPathPrefix(d.rows[i].Directory)+d.rows[i].Name < ChildPathPrefix(d.rows[j].Directory)+d.rows[j].Name
	})
	db := sql.OpenDB(d)
	t.Cleanup(func() { db.Close() })
	return &AbstractSqlStore{SqlGenerator: pathRowsGen{}, DB: db}, d
}

var slashDirs = []string{"/", "/data", "/data/", "/data//", "/data/x", "/data//x", "//", "//data"}

// Each directory lists its own children, however many slashes it ends in and
// whatever lies next to it, and no query is asked twice.
func TestListByPathKeepsDirectoriesWithSlashesApart(t *testing.T) {
	store, d := newPathRowsStore(t, slashDirs...)
	for _, dir := range append([]string{"", "///", "/data///", "/none/"}, slashDirs...) {
		for _, prefix := range []string{"", "a", "a5", "-", "/", "//", "/a", "data/", "x/a", "zz"} {
			for _, start := range []string{"", "a50", "/", "/a50", "data/a", "data//", "x/a50", "zz"} {
				for _, inclusive := range []bool{false, true} {
					for _, limit := range []int64{1, 1000} {
						var want, got []string
						for _, row := range d.rows {
							if row.Directory == dir && strings.HasPrefix(row.Name, prefix) && (row.Name > start || inclusive && row.Name == start) && int64(len(want)) <= limit {
								want = append(want, row.Name)
							}
						}
						clear(d.asked)
						_, err := store.ListDirectoryPrefixedEntries(context.Background(), util.FullPath(dir), start, inclusive, limit, prefix, func(entry *filer.Entry) (bool, error) {
							got = append(got, entry.Name())
							require.Equal(t, ChildPathPrefix(dir)+entry.Name(), string(entry.FullPath))
							return true, nil
						})
						what := fmt.Sprintf("list %q from %q (inclusive %v) prefix %q limit %d", dir, start, inclusive, prefix, limit)
						require.NoError(t, err, what)
						require.Equal(t, want, got, what)
					}
				}
			}
		}
	}
}

func TestListRecursivelyPagesThroughDirectoriesWithSlashes(t *testing.T) {
	store, d := newPathRowsStore(t, slashDirs...)
	for _, dir := range append([]string{"/none/"}, slashDirs...) {
		for _, prefix := range []string{"", "a", "/", "-", "data//", "x/a"} {
			var want, got []string
			for _, row := range d.rows {
				if path := ChildPathPrefix(row.Directory) + row.Name; strings.HasPrefix(path, ChildPathPrefix(dir)+prefix) {
					want = append(want, path)
				}
			}
			clear(d.asked)
			for last := util.FullPath(""); ; {
				read := 0
				next, err := store.ListRecursivePrefixedEntries(context.Background(), util.FullPath(dir), last, prefix, 7, func(entry *filer.Entry) (bool, error) {
					read++
					got = append(got, string(entry.FullPath))
					return true, nil
				})
				require.NoError(t, err, "list %q recursively, prefix %q", dir, prefix)
				if read < 7 {
					break
				}
				last = next
			}
			require.Equal(t, want, got, "list %q recursively, prefix %q", dir, prefix)
		}
	}
}
