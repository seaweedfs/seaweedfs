package postgres

import (
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
)

func TestDefaultUpsertQueryIsConflictSafe(t *testing.T) {
	gen := &SqlGenPostgres{UpsertQueryTemplate: DefaultUpsertQuery}
	got, _ := gen.GetSqlInsert("filemeta", abstract_sql.RowKey{}, nil)
	if !strings.Contains(got, "ON CONFLICT") {
		t.Fatalf("expected ON CONFLICT in default upsert, got: %s", got)
	}
	if !strings.Contains(got, `"filemeta"`) {
		t.Fatalf("expected quoted table name, got: %s", got)
	}
}

// A configured upsert changes no row of another directory either.
func TestResolveUpsertQuery(t *testing.T) {
	const (
		columns = ` (dirhash,name,directory,meta) VALUES($1,$2,$3,$4) ON CONFLICT (dirhash,name) `
		update  = columns + `DO UPDATE SET directory=EXCLUDED.directory, meta=EXCLUDED.meta`
	)
	for query, want := range map[string]string{
		"":                                     DefaultUpsertQuery,
		`INSERT INTO "%[1]s"` + update + ";\n": `INSERT INTO "%[1]s"` + update + ` WHERE "%[1]s".directory=EXCLUDED.directory`,
		"\n  INSERT INTO \"%[1]s\" (dirhash, name, directory, meta)\n    VALUES($1, $2, $3, $4)\n    ON CONFLICT (dirhash, name) DO UPDATE SET\n      directory=EXCLUDED.directory,\n      meta=EXCLUDED.meta\n": "\n  INSERT INTO \"%[1]s\" (dirhash, name, directory, meta)\n    VALUES($1, $2, $3, $4)\n    ON CONFLICT (dirhash, name) DO UPDATE SET\n      directory=EXCLUDED.directory,\n      meta=EXCLUDED.meta\n WHERE \"%[1]s\".directory=EXCLUDED.directory",
		`INSERT INTO "%s" AS t` + update:                    DefaultUpsertQuery,
		`INSERT INTO "%s"` + update + `, updated = NOW()`:   `INSERT INTO "%s"` + update + `, updated = NOW() WHERE "%[1]s".directory=EXCLUDED.directory`,
		`INSERT INTO "%s"` + update + `, updated = DEFAULT`: DefaultUpsertQuery,
		`INSERT INTO "%s"` + update + ` WHERE true`:         DefaultUpsertQuery,
		`INSERT INTO "%s"` + update + ` -- all`:             DefaultUpsertQuery,
		`INSERT INTO "%s"` + columns + `DO NOTHING`:         DefaultUpsertQuery,
		`UPSERT INTO "%s" VALUES($1,$2,$3,$4)`:              DefaultUpsertQuery,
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
	gen := &SqlGenPostgres{CreateTableSqlTemplate: DefaultCreateTableQuery}
	got := gen.GetSqlCreateTable("filemeta")
	if strings.Contains(got, "%!") {
		t.Fatalf("template rendered to malformed SQL, got: %s", got)
	}
	if !strings.Contains(got, `"filemeta"`) {
		t.Fatalf("expected quoted table name, got: %s", got)
	}
}

func TestEmptyUpsertTemplateFallsBackToPlainInsert(t *testing.T) {
	gen := &SqlGenPostgres{}
	got, _ := gen.GetSqlInsert("filemeta", abstract_sql.RowKey{}, nil)
	if strings.Contains(got, "ON CONFLICT") {
		t.Fatalf("plain INSERT path should not contain ON CONFLICT, got: %s", got)
	}
}

func TestListSqlDefaultOrderingFollowsColumn(t *testing.T) {
	gen := &SqlGenPostgres{}
	for _, got := range listQueries(gen) {
		if strings.Contains(got, "COLLATE") {
			t.Fatalf("default list query should not force a collation, got: %s", got)
		}
		if !strings.Contains(got, "ORDER BY name ASC") {
			t.Fatalf("expected plain name ordering, got: %s", got)
		}
	}
}

func TestListSqlBinaryOrderingOnNonBinaryColumn(t *testing.T) {
	gen := &SqlGenPostgres{ForceBinaryCollation: true}
	for _, got := range listQueries(gen) {
		if !strings.Contains(got, `ORDER BY name COLLATE "C" ASC`) {
			t.Fatalf(`expected COLLATE "C" ordering, got: %s`, got)
		}
		if !strings.Contains(got, `name COLLATE "C" like $4`) {
			t.Fatalf(`expected COLLATE "C" prefix filter, got: %s`, got)
		}
		if strings.Contains(got, "AND name>$2") || strings.Contains(got, "AND name>=$2") {
			t.Fatalf("pagination comparison must also be byte-ordered, got: %s", got)
		}
	}
}

func TestListSqlEscapesLikeWildcards(t *testing.T) {
	gen := &SqlGenPostgres{}
	for _, got := range listQueries(gen) {
		if !strings.Contains(got, "like $4 ESCAPE '!'") {
			t.Fatalf("list query must declare the escape char matching LikePattern, got: %s", got)
		}
	}
}

func TestIsByteOrderedCollation(t *testing.T) {
	byteOrdered := []string{"C", "POSIX", "c", "C.UTF-8", "C.utf8"}
	for _, c := range byteOrdered {
		if !isByteOrderedCollation(c) {
			t.Fatalf("expected %q to be treated as byte-ordered", c)
		}
	}
	locale := []string{"en_US.UTF-8", "en_US.utf8", "en-US-x-icu", "und-x-icu", ""}
	for _, c := range locale {
		if isByteOrderedCollation(c) {
			t.Fatalf("expected %q to be treated as locale-aware", c)
		}
	}
}

func TestResolveCreateTableQuery(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"", ""},
		{"true", DefaultCreateTableQuery},
		{"false", ""},
		{"CREATE TABLE custom", "CREATE TABLE custom"},
	}
	for _, c := range cases {
		if got := ResolveCreateTableQuery(c.in); got != c.want {
			t.Fatalf("ResolveCreateTableQuery(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func listQueries(gen *SqlGenPostgres) []string {
	exclusive, _ := gen.GetSqlListExclusive("filemeta", "/dir", "", "", 10)
	inclusive, _ := gen.GetSqlListInclusive("filemeta", "/dir", "", "", 10)
	return []string{exclusive, inclusive}
}

func TestStatementArguments(t *testing.T) {
	key := abstract_sql.EntryRowKey("/dir", "name")
	other := abstract_sql.EntryRowKey("/other", "file")
	meta := []byte("meta")
	column := map[string]interface{}{"dirhash": key.DirHash, "name": key.Name, "directory": key.Directory, "meta": meta}
	plain, upsert := &SqlGenPostgres{}, &SqlGenPostgres{UpsertQueryTemplate: DefaultUpsertQuery}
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
		"update":          {stmt(plain.GetSqlUpdate("t", key, meta)), []interface{}{key.DirHash, "name", "/dir", meta}},
		"find":            {stmt(plain.GetSqlFind("t", key)), []interface{}{key.DirHash, "name", "/dir"}},
		"find batch":      {stmt(plain.GetSqlFindBatch("t", []abstract_sql.RowKey{key, other})), []interface{}{key.DirHash, "name", "/dir", other.DirHash, "file", "/other"}},
		"delete":          {stmt(plain.GetSqlDelete("t", key)), []interface{}{key.DirHash, "name", "/dir"}},
		"delete children": {stmt(plain.GetSqlDeleteFolderChildren("t", "/dir")), []interface{}{key.DirHash, "/dir"}},
		"list exclusive":  {stmt(plain.GetSqlListExclusive("t", "/dir", "start", "p", 10)), []interface{}{key.DirHash, "start", "/dir", "p%", int64(10)}},
		"list inclusive":  {stmt(plain.GetSqlListInclusive("t", "/dir", "start", "p", 10)), []interface{}{key.DirHash, "start", "/dir", "p%", int64(10)}},
		"scan page":       {stmt(plain.GetSqlScanPage("t", key, 10)), []interface{}{key.DirHash, "name", 10}},
	} {
		if !reflect.DeepEqual(tc.got.args, tc.want) {
			t.Errorf("%s: args %v, want %v", name, tc.got.args, tc.want)
		}
		used := map[int]bool{}
		for _, m := range regexp.MustCompile(`\$(\d+)`).FindAllStringSubmatch(tc.got.sql, -1) {
			n, _ := strconv.Atoi(m[1])
			used[n] = true
		}
		for n := 1; n <= len(tc.got.args); n++ {
			if !used[n] {
				t.Errorf("%s: $%d unused in %s", name, n, tc.got.sql)
			}
		}
		if len(used) != len(tc.got.args) {
			t.Errorf("%s: %d placeholders for %d args in %s", name, len(used), len(tc.got.args), tc.got.sql)
		}
		if name == "find batch" {
			continue
		}
		for _, m := range regexp.MustCompile(`(\w+)\s*=\s*\$(\d+)`).FindAllStringSubmatch(tc.got.sql, -1) {
			n, _ := strconv.Atoi(m[2])
			if want, ok := column[m[1]]; ok && n <= len(tc.got.args) && !reflect.DeepEqual(tc.got.args[n-1], want) {
				t.Errorf("%s: %s bound to %v, want %v", name, m[1], tc.got.args[n-1], want)
			}
		}
	}
}

func TestStatementsEscapeTheTableName(t *testing.T) {
	gen := &SqlGenPostgres{UpsertQueryTemplate: DefaultUpsertQuery, CreateTableSqlTemplate: DefaultCreateTableQuery}
	key := abstract_sql.EntryRowKey("/", "x")
	insert, _ := gen.GetSqlInsert(`a"b`, key, nil)
	find, _ := gen.GetSqlFind(`a"b`, key)
	for _, statement := range []string{insert, find, gen.GetSqlCreateTable(`a"b`)} {
		if !strings.Contains(statement, `"a""b"`) {
			t.Fatalf("table name not escaped: %s", statement)
		}
	}
}
