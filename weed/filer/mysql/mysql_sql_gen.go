package mysql

import (
	"fmt"
	"strings"

	_ "github.com/go-sql-driver/mysql"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type SqlGenMysql struct {
	CreateTableSqlTemplate string
	DropTableSqlTemplate   string
	UpsertQueryTemplate    string
	// Force byte ordering on a non-binary name column; see ConfigureListOrdering.
	ForceBinaryCollation bool
	// The name column cannot store every character, so a prefix keeps the
	// LIKE range; see ConfigureListOrdering.
	NarrowCharset bool
}

// DefaultUpsertQuery keeps INSERTs idempotent so the inode-index KvPut
// after every entry write does not emit a duplicate-key roundtrip on
// every mutation. The VALUES() form works on MariaDB and MySQL >=5.7;
// the newer "AS new" alias from MySQL 8.0.19 errors on MariaDB, so it
// is left for users to opt into via an explicit upsertQuery.
const DefaultUpsertQuery = "INSERT INTO `%s` (`dirhash`,`name`,`directory`,`meta`) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE `meta` = VALUES(`meta`)"

// DefaultCreateTableQuery is used when createTable is left unset; an empty
// template would otherwise render as %!(EXTRA ...) garbage SQL. name is binary:
// a *_bin collation pads with spaces, so "a" and "a " would be one row.
const DefaultCreateTableQuery = "CREATE TABLE IF NOT EXISTS `%s` (`dirhash` BIGINT NOT NULL, `name` VARBINARY(3064) NOT NULL, `directory` TEXT NOT NULL, `meta` LONGBLOB, PRIMARY KEY (`dirhash`, `name`)) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"

var (
	_ = abstract_sql.SqlGenerator(&SqlGenMysql{})
)

func (gen *SqlGenMysql) GetSqlInsert(tableName string, key abstract_sql.RowKey, meta []byte) (string, []interface{}) {
	if gen.UpsertQueryTemplate != "" {
		return fmt.Sprintf(gen.UpsertQueryTemplate, tableName), key.Args(meta)
	}
	return fmt.Sprintf("INSERT INTO `%s` (`dirhash`,`name`,`directory`,`meta`) VALUES(?,?,?,?)", tableName), key.Args(meta)
}

func (gen *SqlGenMysql) GetSqlUpdate(tableName string, key abstract_sql.RowKey, meta []byte) (string, []interface{}) {
	return fmt.Sprintf("UPDATE `%s` SET `meta` = ? WHERE `dirhash` = ? AND `name` = ? AND `directory` = ?", tableName), append([]interface{}{meta}, key.Args()...)
}

func (gen *SqlGenMysql) GetSqlFind(tableName string, key abstract_sql.RowKey) (string, []interface{}) {
	return fmt.Sprintf("SELECT `meta` FROM `%s` WHERE `dirhash` = ? AND `name` = ? AND `directory` = ?", tableName), key.Args()
}

// GetSqlFindBatch matches each row by equality, which MySQL turns into one
// primary-key lookup per key.
func (gen *SqlGenMysql) GetSqlFindBatch(tableName string, keys []abstract_sql.RowKey) (string, []interface{}) {
	match := strings.TrimSuffix(strings.Repeat("(`dirhash` = ? AND `name` = ? AND `directory` = ?) OR ", len(keys)), " OR ")
	args := make([]interface{}, 0, 3*len(keys))
	for _, key := range keys {
		args = append(args, key.Args()...)
	}
	return fmt.Sprintf("SELECT `name`, `directory`, `meta` FROM `%s` WHERE %s", tableName, match), args
}

func (gen *SqlGenMysql) GetSqlDelete(tableName string, key abstract_sql.RowKey) (string, []interface{}) {
	return fmt.Sprintf("DELETE FROM `%s` WHERE `dirhash` = ? AND `name` = ? AND `directory` = ?", tableName), key.Args()
}

func (gen *SqlGenMysql) GetSqlDeleteFolderChildren(tableName string, dir string) (string, []interface{}) {
	return fmt.Sprintf("DELETE FROM `%s` WHERE `dirhash` = ? AND `directory` = ?", tableName), []interface{}{util.HashStringToLong(dir), dir}
}

func (gen *SqlGenMysql) GetSqlDeleteInodePointers(kvTable, bucketTable string, pointer []byte) (string, []interface{}) {
	return fmt.Sprintf("DELETE FROM `%s` WHERE `dirhash` BETWEEN ? AND ? AND `meta` = ? AND (`dirhash`, `name`) IN (SELECT `dirhash`, `name` FROM `%s` WHERE `dirhash` BETWEEN ? AND ?)", kvTable, bucketTable),
		[]interface{}{abstract_sql.InodeRowMinHash, abstract_sql.InodeRowMaxHash, pointer, abstract_sql.InodeRowMinHash, abstract_sql.InodeRowMaxHash}
}

// nameExpr forces byte ordering on a non-binary column at the cost of a filesort.
func (gen *SqlGenMysql) nameExpr() string {
	if gen.ForceBinaryCollation {
		return "BINARY `name`"
	}
	return "`name`"
}

// GetSqlScanPage spells the cursor as two primary-key ranges: MySQL 5.7 does
// not turn a row-value comparison into a range seek. The name keeps the
// column's own collation (BINARY would filesort every page); the scan promises
// no lexical order. SQLite overrides this method.
func (gen *SqlGenMysql) GetSqlScanPage(tableName string, after abstract_sql.RowKey, limit int) (string, []interface{}) {
	return fmt.Sprintf("SELECT `dirhash`, `name`, `directory`, `meta` FROM `%s` WHERE `dirhash` > ? OR (`dirhash` = ? AND `name` > ?) ORDER BY `dirhash` ASC, `name` ASC LIMIT ?", tableName),
		[]interface{}{after.DirHash, after.DirHash, after.Name, limit}
}

func (gen *SqlGenMysql) GetSqlListExclusive(tableName string, dir, startFileName, prefix string, limit int64) (string, []interface{}) {
	return gen.list(tableName, ">", dir, startFileName, prefix, limit)
}

func (gen *SqlGenMysql) GetSqlListInclusive(tableName string, dir, startFileName, prefix string, limit int64) (string, []interface{}) {
	return gen.list(tableName, ">=", dir, startFileName, prefix, limit)
}

// list bounds a prefix with comparisons: the index range the server makes of
// LIKE 'p%' ends before the names that continue with a 4-byte character.
// Under a PAD SPACE collation a name continuing with a control character
// sorts below the prefix, so the range starts at prefix+NUL, and the prefix
// itself is asked for by equality. CONCAT keeps LIKE out of the index range.
func (gen *SqlGenMysql) list(tableName, op, dir, startFileName, prefix string, limit int64) (string, []interface{}) {
	name := gen.nameExpr()
	match := name + " LIKE ? ESCAPE '!'"
	args := []interface{}{util.HashStringToLong(dir), startFileName, dir}
	if prefix != "" && !gen.NarrowCharset {
		bounds := name + " >= ?"
		args = append(args, prefix, prefix+"\x00")
		if end, ok := abstract_sql.PrefixEnd(prefix); ok {
			bounds += " AND " + name + " < ?"
			args = append(args, end)
		}
		match = fmt.Sprintf("(%s = ? OR %s) AND CONCAT(%s) LIKE ? ESCAPE '!'", name, bounds, name)
	}
	return fmt.Sprintf("SELECT `name`, `meta` FROM `%s` WHERE `dirhash` = ? AND %s %s ? AND `directory` = ? AND %s ORDER BY %s ASC LIMIT ?", tableName, name, op, match, name),
		append(args, abstract_sql.LikePattern(prefix), limit)
}

func (gen *SqlGenMysql) GetSqlCreateTable(tableName string) string {
	if gen.CreateTableSqlTemplate == "" {
		return ""
	}
	return fmt.Sprintf(gen.CreateTableSqlTemplate, tableName)
}

func (gen *SqlGenMysql) GetSqlDropTable(tableName string) string {
	return fmt.Sprintf(gen.DropTableSqlTemplate, tableName)
}
