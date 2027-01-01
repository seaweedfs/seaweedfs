package mysql

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
)

func TestDefaultUpsertQueryUsesOnDuplicateKey(t *testing.T) {
	gen := &SqlGenMysql{UpsertQueryTemplate: DefaultUpsertQuery}
	got, _ := gen.GetSqlInsert("filemeta", abstract_sql.RowKey{}, nil)
	if !strings.Contains(got, "ON DUPLICATE KEY UPDATE") {
		t.Fatalf("expected ON DUPLICATE KEY UPDATE in default upsert, got: %s", got)
	}
	if strings.Contains(got, "AS `new`") {
		t.Fatalf("default should avoid MySQL 8.0.19 row-alias syntax for MariaDB compat, got: %s", got)
	}
	if !strings.Contains(got, "`filemeta`") {
		t.Fatalf("expected backticked table name, got: %s", got)
	}
}

// A configured upsert changes no row of another directory either.
func TestResolveUpsertQuery(t *testing.T) {
	const insert = "INSERT INTO `%s` (`dirhash`,`name`,`directory`,`meta`) VALUES (?,?,?,?) "
	for query, want := range map[string]string{
		"": DefaultUpsertQuery,
		insert + "ON DUPLICATE KEY UPDATE `meta` = VALUES(`meta`)": insert +
			"ON DUPLICATE KEY UPDATE `meta` = IF(`%[1]s`.`directory` = VALUES(`directory`), VALUES(`meta`), `%[1]s`.`meta`)",
		insert + "AS `new` ON DUPLICATE KEY UPDATE `meta` = `new`.`meta`, updated = NOW(6);": insert +
			"AS `new` ON DUPLICATE KEY UPDATE `meta` = IF(`%[1]s`.`directory` = `new`.`directory`, `new`.`meta`, `%[1]s`.`meta`), updated = IF(`%[1]s`.`directory` = `new`.`directory`, NOW(6), `%[1]s`.updated)",
		insert + "ON DUPLICATE KEY UPDATE `meta` = VALUES(`meta`), updated = DEFAULT":                                                    DefaultUpsertQuery,
		insert + "ON DUPLICATE KEY UPDATE `meta` = `new`.`meta`":                                                                         DefaultUpsertQuery,
		"INSERT INTO `%s` (dirhash,name,directory,meta) SELECT ?,?,?,? FROM (SELECT 1) AS t ON DUPLICATE KEY UPDATE meta = VALUES(meta)": DefaultUpsertQuery,
		insert + "ON DUPLICATE KEY UPDATE `meta` = COALESCE(VALUES(`meta`), `meta`)":                                                     DefaultUpsertQuery,
		"REPLACE INTO `%s` (`dirhash`,`name`,`directory`,`meta`) VALUES (?,?,?,?)":                                                       DefaultUpsertQuery,
	} {
		if got := ResolveUpsertQuery(query, true); got != want {
			t.Errorf("ResolveUpsertQuery(%q) =\n%s, want\n%s", query, got, want)
		}
		if got := ResolveUpsertQuery(query, false); got != "" {
			t.Errorf("ResolveUpsertQuery(%q) without upserts = %q", query, got)
		}
	}
}

func TestDefaultCreateTableQueryRendersValidSql(t *testing.T) {
	gen := &SqlGenMysql{CreateTableSqlTemplate: DefaultCreateTableQuery}
	got := gen.GetSqlCreateTable("filemeta")
	if strings.Contains(got, "%!") {
		t.Fatalf("template rendered to malformed SQL, got: %s", got)
	}
	if !strings.Contains(got, "`filemeta`") {
		t.Fatalf("expected backticked table name, got: %s", got)
	}
	// Under a string collation "report" and "report " can be one row.
	if !strings.Contains(got, "`name` VARBINARY(3064)") {
		t.Fatalf("expected names compared by bytes, got: %s", got)
	}
}

func TestEmptyUpsertTemplateFallsBackToPlainInsert(t *testing.T) {
	gen := &SqlGenMysql{}
	got, _ := gen.GetSqlInsert("filemeta", abstract_sql.RowKey{}, nil)
	if strings.Contains(got, "ON DUPLICATE KEY UPDATE") {
		t.Fatalf("plain INSERT path should not contain ON DUPLICATE KEY UPDATE, got: %s", got)
	}
}

func TestListSqlDefaultOrderingFollowsColumn(t *testing.T) {
	gen := &SqlGenMysql{}
	for _, got := range listQueries(gen) {
		if strings.Contains(got, "BINARY") {
			t.Fatalf("default list query should not force BINARY, got: %s", got)
		}
		if !strings.Contains(got, "ORDER BY `name` ASC") {
			t.Fatalf("expected plain name ordering, got: %s", got)
		}
	}
}

func TestListSqlBinaryOrderingOnNonBinaryColumn(t *testing.T) {
	gen := &SqlGenMysql{ForceBinaryCollation: true}
	for _, got := range listQueries(gen) {
		if !strings.Contains(got, "ORDER BY BINARY `name` ASC") {
			t.Fatalf("expected BINARY ordering, got: %s", got)
		}
		if !strings.Contains(got, "BINARY `name` LIKE ?") {
			t.Fatalf("expected BINARY prefix filter, got: %s", got)
		}
		if strings.Contains(got, "AND `name` > ?") || strings.Contains(got, "AND `name` >= ?") {
			t.Fatalf("pagination comparison must also be BINARY, got: %s", got)
		}
	}
}

func TestListSqlEscapesLikeWildcards(t *testing.T) {
	gen := &SqlGenMysql{}
	for _, got := range listQueries(gen) {
		if !strings.Contains(got, "LIKE ? ESCAPE '!'") {
			t.Fatalf("list query must declare the escape char matching LikePattern, got: %s", got)
		}
	}
}

// The index range a server makes of LIKE 'p%' leaves out names that continue
// with a 4-byte character, so a prefix is bounded by comparisons.
func TestListSqlPrefixRange(t *testing.T) {
	dirHash := abstract_sql.EntryRowKey("/dir", "").DirHash
	for _, tc := range []struct {
		name   string
		gen    *SqlGenMysql
		prefix string
		where  string
		args   []interface{}
	}{
		{"prefix", &SqlGenMysql{}, "a_",
			"`name` > ? AND `directory` = ? AND (`name` = ? OR `name` >= ? AND `name` < ?) AND CONCAT(`name`) LIKE ? ESCAPE '!' ORDER BY `name` ASC",
			[]interface{}{dirHash, "start", "/dir", "a_", "a_\x00", "a`", "a!_%", int64(10)}},
		{"forced byte order", &SqlGenMysql{ForceBinaryCollation: true}, "a😀",
			"BINARY `name` > ? AND `directory` = ? AND (BINARY `name` = ? OR BINARY `name` >= ? AND BINARY `name` < ?) AND CONCAT(BINARY `name`) LIKE ? ESCAPE '!' ORDER BY BINARY `name` ASC",
			[]interface{}{dirHash, "start", "/dir", "a😀", "a😀\x00", "a😁", "a😀%", int64(10)}},
		{"nothing above the prefix", &SqlGenMysql{}, "\U0010FFFF",
			"`name` > ? AND `directory` = ? AND (`name` = ? OR `name` >= ?) AND CONCAT(`name`) LIKE ? ESCAPE '!' ORDER BY `name` ASC",
			[]interface{}{dirHash, "start", "/dir", "\U0010FFFF", "\U0010FFFF\x00", "\U0010FFFF%", int64(10)}},
		{"narrow charset", &SqlGenMysql{NarrowCharset: true}, "a_",
			"`name` > ? AND `directory` = ? AND `name` LIKE ? ESCAPE '!' ORDER BY `name` ASC",
			[]interface{}{dirHash, "start", "/dir", "a!_%", int64(10)}},
		{"no prefix", &SqlGenMysql{}, "",
			"`name` > ? AND `directory` = ? AND `name` LIKE ? ESCAPE '!' ORDER BY `name` ASC",
			[]interface{}{dirHash, "start", "/dir", "%", int64(10)}},
	} {
		got, args := tc.gen.GetSqlListExclusive("filemeta", "/dir", "start", tc.prefix, 10)
		if !strings.Contains(got, tc.where) || !reflect.DeepEqual(args, tc.args) {
			t.Errorf("%s: %s %q", tc.name, got, args)
		}
	}
}

func TestIsBinaryCollation(t *testing.T) {
	binary := []string{"", "binary", "utf8mb4_bin", "utf8mb3_bin", "latin1_bin", "UTF8MB4_BIN"}
	for _, c := range binary {
		if !isBinaryCollation(c) {
			t.Fatalf("expected %q to be treated as binary", c)
		}
	}
	ci := []string{"utf8mb4_general_ci", "utf8mb3_general_ci", "utf8mb4_0900_ai_ci", "latin1_swedish_ci"}
	for _, c := range ci {
		if isBinaryCollation(c) {
			t.Fatalf("expected %q to be treated as non-binary", c)
		}
	}
}

func TestHoldsAnyCharacter(t *testing.T) {
	for _, c := range []string{"", "binary", "utf8mb4", "UTF8MB4"} {
		if !holdsAnyCharacter(c) {
			t.Errorf("expected %q to hold any character", c)
		}
	}
	for _, c := range []string{"latin1", "utf8mb3", "utf8", "ascii", "ucs2"} {
		if holdsAnyCharacter(c) {
			t.Errorf("expected %q not to hold any character", c)
		}
	}
}

func TestNameColumnFixConvertsNonUTF8CharsetFirst(t *testing.T) {
	direct := "MODIFY name VARBINARY(3064) NOT NULL"
	for _, cs := range []string{"utf8mb4", "utf8mb3", "utf8", "UTF8MB4"} {
		if got := nameColumnFix(cs); !strings.Contains(got, direct) || strings.Contains(got, "CHARACTER SET") {
			t.Fatalf("charset %q should get the direct VARBINARY advice, got: %s", cs, got)
		}
	}
	for _, cs := range []string{"latin1", "ascii", "gbk", ""} {
		if got := nameColumnFix(cs); !strings.Contains(got, "CHARACTER SET utf8mb4 COLLATE utf8mb4_bin") {
			t.Fatalf("charset %q must be converted to utf8mb4 before VARBINARY, got: %s", cs, got)
		}
	}
}

func listQueries(gen *SqlGenMysql) []string {
	exclusive, _ := gen.GetSqlListExclusive("filemeta", "/dir", "", "", 10)
	inclusive, _ := gen.GetSqlListInclusive("filemeta", "/dir", "", "", 10)
	return []string{exclusive, inclusive}
}

func TestStatementArguments(t *testing.T) {
	key := abstract_sql.EntryRowKey("/dir", "name")
	other := abstract_sql.EntryRowKey("/other", "file")
	meta := []byte("meta")
	column := map[string]interface{}{"dirhash": key.DirHash, "name": key.Name, "directory": key.Directory, "meta": meta}
	plain, upsert := &SqlGenMysql{}, &SqlGenMysql{UpsertQueryTemplate: DefaultUpsertQuery}
	type statement struct {
		sql  string
		args []interface{}
	}
	stmt := func(sql string, args []interface{}) statement { return statement{sql, args} }
	for name, tc := range map[string]struct {
		got  statement
		want []interface{}
	}{
		"insert":          {stmt(plain.GetSqlInsert("t", key, meta)), []interface{}{key.DirHash, "name", "/dir", meta}},
		"upsert":          {stmt(upsert.GetSqlInsert("t", key, meta)), []interface{}{key.DirHash, "name", "/dir", meta}},
		"update":          {stmt(plain.GetSqlUpdate("t", key, meta)), []interface{}{meta, key.DirHash, "name", "/dir"}},
		"find":            {stmt(plain.GetSqlFind("t", key)), []interface{}{key.DirHash, "name", "/dir"}},
		"find batch":      {stmt(plain.GetSqlFindBatch("t", []abstract_sql.RowKey{key, other})), []interface{}{key.DirHash, "name", "/dir", other.DirHash, "file", "/other"}},
		"delete":          {stmt(plain.GetSqlDelete("t", key)), []interface{}{key.DirHash, "name", "/dir"}},
		"delete children": {stmt(plain.GetSqlDeleteFolderChildren("t", "/dir")), []interface{}{key.DirHash, "/dir"}},
		"list exclusive":  {stmt(plain.GetSqlListExclusive("t", "/dir", "start", "", 10)), []interface{}{key.DirHash, "start", "/dir", "%", int64(10)}},
		"list inclusive":  {stmt(plain.GetSqlListInclusive("t", "/dir", "start", "", 10)), []interface{}{key.DirHash, "start", "/dir", "%", int64(10)}},
		"scan page":       {stmt(plain.GetSqlScanPage("t", key, 10)), []interface{}{key.DirHash, key.DirHash, "name", 10}},
	} {
		if !reflect.DeepEqual(tc.got.args, tc.want) {
			t.Errorf("%s: args %v, want %v", name, tc.got.args, tc.want)
		}
		if n := strings.Count(tc.got.sql, "?"); n != len(tc.got.args) {
			t.Errorf("%s: %d placeholders for %d args in %s", name, n, len(tc.got.args), tc.got.sql)
		}
		if name == "find batch" {
			continue
		}
		for i, m := range regexp.MustCompile("(?:`(\\w+)` = )?\\?").FindAllStringSubmatch(tc.got.sql, -1) {
			if want, ok := column[m[1]]; ok && i < len(tc.got.args) && !reflect.DeepEqual(tc.got.args[i], want) {
				t.Errorf("%s: `%s` bound to %v, want %v", name, m[1], tc.got.args[i], want)
			}
		}
	}
}
