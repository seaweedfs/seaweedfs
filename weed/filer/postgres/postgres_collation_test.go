package postgres

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestConfigureListOrderingSkipsCockroachDB(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery("SELECT version\\(\\)").WillReturnRows(
		sqlmock.NewRows([]string{"version"}).AddRow("CockroachDB CCL v22.1.22 (x86_64-pc-linux-gnu)"))

	gen := &SqlGenPostgres{}
	ConfigureListOrdering(db, gen)
	if gen.ForceBinaryCollation {
		t.Fatal("CockroachDB default ordering is byte-ordered; COLLATE \"C\" must not be forced")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestConfigureListOrderingForcesBinaryOnLocalePostgres(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery("SELECT version\\(\\)").WillReturnRows(
		sqlmock.NewRows([]string{"version"}).AddRow("PostgreSQL 16.2 on x86_64-pc-linux-gnu"))
	mock.ExpectQuery("datcollate").WillReturnRows(
		sqlmock.NewRows([]string{"collation_name", "datcollate", "datlocprovider", "datlocale"}).AddRow(nil, "en_US.UTF-8", "c", nil))

	gen := &SqlGenPostgres{}
	ConfigureListOrdering(db, gen)
	if !gen.ForceBinaryCollation {
		t.Fatal("locale-aware Postgres collation must force byte ordering")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestConfigureListOrderingChecksEveryOrderedColumn(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery("SELECT version\\(\\)").WillReturnRows(
		sqlmock.NewRows([]string{"version"}).AddRow("PostgreSQL 16.2 on x86_64-pc-linux-gnu"))
	mock.ExpectQuery("datcollate").WithArgs("filemeta", "name").WillReturnRows(
		sqlmock.NewRows([]string{"collation_name", "datcollate", "datlocprovider", "datlocale"}).AddRow("C", "en_US.UTF-8", "c", nil))
	mock.ExpectQuery("datcollate").WithArgs("filemeta", "path").WillReturnRows(
		sqlmock.NewRows([]string{"collation_name", "datcollate", "datlocprovider", "datlocale"}).AddRow(nil, "en_US.UTF-8", "c", nil))

	gen := &SqlGenPostgres{}
	ConfigureListOrdering(db, gen, "name", "path")
	if !gen.ForceBinaryCollation {
		t.Fatal("a locale-aware path column must force byte ordering")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestConfigureListOrderingUsesDatabaseLocaleProvider(t *testing.T) {
	for _, tc := range []struct {
		provider, locale string
		forced           bool
	}{
		{"i", "en-US", true},
		{"b", "C.UTF-8", false},
	} {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("sqlmock: %v", err)
		}
		mock.ExpectQuery("SELECT version\\(\\)").WillReturnRows(
			sqlmock.NewRows([]string{"version"}).AddRow("PostgreSQL 17.2 on x86_64-pc-linux-gnu"))
		mock.ExpectQuery("datcollate").WillReturnRows(
			sqlmock.NewRows([]string{"collation_name", "datcollate", "datlocprovider", "datlocale"}).AddRow(nil, "C", tc.provider, tc.locale))

		gen := &SqlGenPostgres{}
		ConfigureListOrdering(db, gen)
		if gen.ForceBinaryCollation != tc.forced {
			t.Errorf("provider %q locale %q with datcollate C: ForceBinaryCollation = %v, want %v", tc.provider, tc.locale, gen.ForceBinaryCollation, tc.forced)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("unmet expectations: %v", err)
		}
		db.Close()
	}
}
