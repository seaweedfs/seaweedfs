package postgres

import (
	"fmt"
	"regexp"
	"strings"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type SqlGenPostgres struct {
	CreateTableSqlTemplate string
	DropTableSqlTemplate   string
	UpsertQueryTemplate    string
	// Force byte ordering on a locale-aware name column; see ConfigureListOrdering.
	ForceBinaryCollation bool
}

// DefaultUpsertQuery keeps INSERTs idempotent so a duplicate-key failure
// (23505) cannot poison the surrounding transaction (25P02). Used when the
// user enables upsert but does not provide their own template. Two directories
// can have the same hash: only a row of the same one changes. The table has an
// alias as "excluded", a name that a bucket can have, means the new row.
const DefaultUpsertQuery = `INSERT INTO "%[1]s" AS t (dirhash,name,directory,meta) VALUES($1,$2,$3,$4) ON CONFLICT (dirhash, name) DO UPDATE SET meta=EXCLUDED.meta WHERE t.directory=EXCLUDED.directory`

// upsertQueryForm is the form of upsertQuery that takes the condition: the one
// of filer.toml, which may also set other columns from the new row or to the
// current time.
var upsertQueryForm = regexp.MustCompile(`(?i)^(\s*INSERT\s+INTO\s+"%(?:\[1\])?s")(\s*` +
	`\(\s*dirhash\s*,\s*name\s*,\s*directory\s*,\s*meta\s*\)\s*VALUES\s*\(\s*\$1\s*,\s*\$2\s*,\s*\$3\s*,\s*\$4\s*\)\s*` +
	`ON\s+CONFLICT\s*\(\s*dirhash\s*,\s*name\s*\)\s*DO\s+UPDATE\s+SET\s` + upsertAssignment + `(?:,` + upsertAssignment + `)*);?\s*$`)

const upsertAssignment = `\s*"?\w+"?\s*=\s*(?:EXCLUDED\."?\w+"?|NOW\(\)|CURRENT_TIMESTAMP)\s*`

// ResolveUpsertQuery returns the template to insert with, empty for a plain
// INSERT. A configured upsertQuery gets the condition of DefaultUpsertQuery,
// or gives way to that one.
func ResolveUpsertQuery(upsertQuery string, enableUpsert bool) string {
	if !enableUpsert {
		return ""
	}
	if upsertQuery == "" {
		return DefaultUpsertQuery
	}
	form := upsertQueryForm.FindStringSubmatch(upsertQuery)
	if form == nil {
		glog.Warningf("postgres: using the built-in upsertQuery, for the configured one cannot be limited to rows of the same directory: %s", upsertQuery)
		return DefaultUpsertQuery
	}
	return form[1] + ` AS t` + form[2] + ` WHERE t.directory=EXCLUDED.directory`
}

// DefaultCreateTableQuery is used when createTable is left unset; an empty
// template would otherwise render as %!(EXTRA ...) garbage SQL.
const DefaultCreateTableQuery = `CREATE TABLE IF NOT EXISTS "%s" (dirhash BIGINT, name VARCHAR(65535), directory VARCHAR(65535), meta bytea, PRIMARY KEY (dirhash, name))`

var (
	_ = abstract_sql.SqlGenerator(&SqlGenPostgres{})
)

// ResolveCreateTableQuery normalizes the createTable config value. A boolean
// true (read by viper as the string "true") selects the default template.
// An empty or false value returns an empty string so the caller can skip
// table creation. Any other value is treated as a custom SQL template.
func ResolveCreateTableQuery(createTable string) string {
	switch createTable {
	case "true":
		return DefaultCreateTableQuery
	case "false", "":
		return ""
	default:
		return createTable
	}
}

func (gen *SqlGenPostgres) GetSqlInsert(tableName string, key abstract_sql.RowKey, meta []byte) (string, []interface{}) {
	if gen.UpsertQueryTemplate != "" {
		return fmt.Sprintf(gen.UpsertQueryTemplate, tableIdent(tableName)), key.Args(meta)
	}
	return fmt.Sprintf(`INSERT INTO "%s" (dirhash,name,directory,meta) VALUES($1,$2,$3,$4)`, tableIdent(tableName)), key.Args(meta)
}

func (gen *SqlGenPostgres) GetSqlUpdate(tableName string, key abstract_sql.RowKey, meta []byte) (string, []interface{}) {
	return fmt.Sprintf(`UPDATE "%s" SET meta=$4 WHERE dirhash=$1 AND name=$2 AND directory=$3`, tableIdent(tableName)), key.Args(meta)
}

func (gen *SqlGenPostgres) GetSqlFind(tableName string, key abstract_sql.RowKey) (string, []interface{}) {
	return fmt.Sprintf(`SELECT meta FROM "%s" WHERE dirhash=$1 AND name=$2 AND directory=$3`, tableIdent(tableName)), key.Args()
}

func (gen *SqlGenPostgres) GetSqlFindBatch(tableName string, keys []abstract_sql.RowKey) (string, []interface{}) {
	rows := make([]string, len(keys))
	args := make([]interface{}, 0, 3*len(keys))
	for i, key := range keys {
		rows[i] = fmt.Sprintf("($%d,$%d,$%d)", 3*i+1, 3*i+2, 3*i+3)
		args = append(args, key.Args()...)
	}
	return fmt.Sprintf(`SELECT name, directory, meta FROM "%s" WHERE (dirhash, name, directory) IN (%s)`, tableIdent(tableName), strings.Join(rows, ",")), args
}

func (gen *SqlGenPostgres) GetSqlDelete(tableName string, key abstract_sql.RowKey) (string, []interface{}) {
	return fmt.Sprintf(`DELETE FROM "%s" WHERE dirhash=$1 AND name=$2 AND directory=$3`, tableIdent(tableName)), key.Args()
}

func (gen *SqlGenPostgres) GetSqlDeleteFolderChildren(tableName string, dir string) (string, []interface{}) {
	return fmt.Sprintf(`DELETE FROM "%s" WHERE dirhash=$1 AND directory=$2`, tableIdent(tableName)), []interface{}{util.HashStringToLong(dir), dir}
}

func (gen *SqlGenPostgres) GetSqlDeleteAll(tableName string) string {
	return fmt.Sprintf(`DELETE FROM "%s"`, tableIdent(tableName))
}

func (gen *SqlGenPostgres) GetSqlDeleteInodePointers(kvTable, bucketTable string, pointer []byte) (string, []interface{}) {
	return fmt.Sprintf(`DELETE FROM "%s" WHERE dirhash BETWEEN $1 AND $2 AND meta=$3 AND (dirhash,name) IN (SELECT dirhash,name FROM "%s" WHERE dirhash BETWEEN $1 AND $2)`, tableIdent(kvTable), tableIdent(bucketTable)),
		[]interface{}{abstract_sql.InodeRowMinHash, abstract_sql.InodeRowMaxHash, pointer}
}

// tableIdent escapes a table name for the double quotes the statements put
// around it.
func tableIdent(tableName string) string {
	return strings.ReplaceAll(tableName, `"`, `""`)
}

// nameExpr forces byte ordering on a locale-aware column via COLLATE "C".
func (gen *SqlGenPostgres) nameExpr() string {
	if gen.ForceBinaryCollation {
		return `name COLLATE "C"`
	}
	return "name"
}

// GetSqlScanPage uses a row-value comparison, one primary-key range seek on
// PostgreSQL. The name keeps the column's own collation (COLLATE "C" would
// sort every page); the scan promises no lexical order.
func (gen *SqlGenPostgres) GetSqlScanPage(tableName string, after abstract_sql.RowKey, limit int) (string, []interface{}) {
	return fmt.Sprintf(`SELECT dirhash, name, directory, meta FROM "%s" WHERE (dirhash, name) > ($1, $2) ORDER BY dirhash ASC, name ASC LIMIT $3`, tableIdent(tableName)),
		[]interface{}{after.DirHash, after.Name, limit}
}

func (gen *SqlGenPostgres) GetSqlListExclusive(tableName string, dir, startFileName, prefix string, limit int64) (string, []interface{}) {
	name := gen.nameExpr()
	return fmt.Sprintf(`SELECT NAME, meta FROM "%s" WHERE dirhash=$1 AND %s>$2 AND directory=$3 AND %s like $4 ESCAPE '!' ORDER BY %s ASC LIMIT $5`, tableIdent(tableName), name, name, name),
		[]interface{}{util.HashStringToLong(dir), startFileName, dir, abstract_sql.LikePattern(prefix), limit}
}

func (gen *SqlGenPostgres) GetSqlListInclusive(tableName string, dir, startFileName, prefix string, limit int64) (string, []interface{}) {
	name := gen.nameExpr()
	return fmt.Sprintf(`SELECT NAME, meta FROM "%s" WHERE dirhash=$1 AND %s>=$2 AND directory=$3 AND %s like $4 ESCAPE '!' ORDER BY %s ASC LIMIT $5`, tableIdent(tableName), name, name, name),
		[]interface{}{util.HashStringToLong(dir), startFileName, dir, abstract_sql.LikePattern(prefix), limit}
}

func (gen *SqlGenPostgres) GetSqlCreateTable(tableName string) string {
	if gen.CreateTableSqlTemplate == "" {
		return ""
	}
	return fmt.Sprintf(gen.CreateTableSqlTemplate, tableIdent(tableName))
}

func (gen *SqlGenPostgres) GetSqlDropTable(tableName string) string {
	return fmt.Sprintf(gen.DropTableSqlTemplate, tableIdent(tableName))
}
