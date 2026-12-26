package mysql

import (
	"database/sql"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// ConfigureListOrdering switches the list queries to BINARY byte ordering when
// the live filemeta.name collation is not binary, so S3 ListObjectsV2 stays
// lexicographic. The fallback costs a filesort, so warn the operator to fix it.
func ConfigureListOrdering(db *sql.DB, gen *SqlGenMysql) {
	collation, charset, err := nameColumnCollation(db)
	if err != nil {
		glog.V(1).Infof("mysql: skip filemeta.name collation check: %v", err)
		return
	}
	gen.NarrowCharset = !holdsAnyCharacter(charset)
	if isBinaryCollation(collation) {
		return
	}
	gen.ForceBinaryCollation = true
	glog.Warningf("mysql: filemeta.name collation %q is not binary, so S3 list order is not byte-lexicographic and clients that merge sorted listings may report spurious diffs. Falling back to a slower BINARY sort; for correct, indexed ordering, on filemeta and, with mysql2, on each bucket table, %s.", collation, nameColumnFix(charset))
}

func nameColumnCollation(db *sql.DB) (collation, charset string, err error) {
	row := db.QueryRow("SELECT COLLATION_NAME, CHARACTER_SET_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'name'", abstract_sql.DEFAULT_TABLE)
	var c, cs sql.NullString
	if err = row.Scan(&c, &cs); err != nil {
		return "", "", err
	}
	return c.String, cs.String, nil
}

// isBinaryCollation reports whether a collation orders by byte value: a NULL
// collation (BINARY column) or any *_bin collation.
func isBinaryCollation(collation string) bool {
	c := strings.ToLower(strings.TrimSpace(collation))
	return c == "" || c == "binary" || strings.HasSuffix(c, "_bin")
}

// holdsAnyCharacter reports whether a charset stores every character, so a
// prefix's upper bound converts to it: a NULL charset (BINARY column) or utf8mb4.
func holdsAnyCharacter(charset string) bool {
	c := strings.ToLower(strings.TrimSpace(charset))
	return c == "" || c == "binary" || c == "utf8mb4"
}

// nameColumnFix returns the ALTER advice for a non-binary name column.
// Converting to VARBINARY keeps the stored bytes, which are the filer's UTF-8
// names only when the column charset is in the UTF-8 family. CONVERT TO keeps
// each column's length, so a name too long for the key fails the ALTER
// instead of being cut.
func nameColumnFix(charset string) string {
	switch strings.ToLower(strings.TrimSpace(charset)) {
	case "utf8mb4", "utf8mb3", "utf8":
		return "run ALTER TABLE <table> MODIFY name VARBINARY(3064) NOT NULL"
	}
	return "convert the table to utf8mb4 first with ALTER TABLE <table> CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, then run ALTER TABLE <table> MODIFY name VARBINARY(3064) NOT NULL"
}
