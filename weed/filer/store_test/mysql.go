package store_test

import (
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

// MysqlTestDatabase is the MySQL a store test runs against.
type MysqlTestDatabase struct {
	Host, User, Password, Database string
	Port                           int
}

// NewMysqlTestDatabase gives the test a database of its own, dropped after
// it. MYSQL_HOST, MYSQL_PORT, MYSQL_USER and MYSQL_PASSWORD override the defaults.
func NewMysqlTestDatabase(t *testing.T) MysqlTestDatabase {
	if os.Getenv("RUN_MYSQL_TESTS") != "1" {
		t.Skip("mysql tests are disabled. Start a mysql server and set RUN_MYSQL_TESTS=1 to enable, it defaults to root:root@127.0.0.1:3306.")
	}
	port, _ := strconv.Atoi(envOr("MYSQL_PORT", "3306"))
	db := MysqlTestDatabase{
		Host:     envOr("MYSQL_HOST", "127.0.0.1"),
		Port:     port,
		User:     envOr("MYSQL_USER", "root"),
		Password: envOr("MYSQL_PASSWORD", "root"),
		Database: fmt.Sprintf("test_%d", time.Now().UnixNano()),
	}
	conn, err := sql.Open("mysql", fmt.Sprintf("%s:%s@tcp(%s:%d)/", db.User, db.Password, db.Host, db.Port))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec("CREATE DATABASE `" + db.Database + "`"); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Exec("DROP DATABASE `" + db.Database + "`")
		conn.Close()
	})
	return db
}
