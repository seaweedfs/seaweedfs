// Package postgres2 provides PostgreSQL filer store implementation with bucket support
// Migrated from github.com/lib/pq to github.com/jackc/pgx for:
// - Active development and support
// - Better performance and PostgreSQL-specific features
// - Improved error handling (no more panics)
// - Built-in logging capabilities
// - Superior SSL certificate support
package postgres2

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/abstract_sql"
	"github.com/seaweedfs/seaweedfs/weed/filer/postgres"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var _ filer.BucketAware = (*PostgresStore2)(nil)

func init() {
	filer.Stores = append(filer.Stores, &PostgresStore2{})
}

type PostgresStore2 struct {
	abstract_sql.AbstractSqlStore
}

func (store *PostgresStore2) GetName() string {
	return "postgres2"
}

func (store *PostgresStore2) Initialize(configuration util.Configuration, prefix string) (err error) {
	// Default on so minimal configs are not exposed to duplicate-key tx
	// poisoning on Postgres; an explicit false still disables it.
	configuration.SetDefault(prefix+"enableUpsert", true)
	return store.initialize(
		configuration.GetString(prefix+"createTable"),
		configuration.GetString(prefix+"upsertQuery"),
		configuration.GetBool(prefix+"enableUpsert"),
		postgres.ReadConnection(configuration, prefix),
	)
}

func (store *PostgresStore2) initialize(createTable, upsertQuery string, enableUpsert bool, conn postgres.Connection) (err error) {

	store.SupportBucketTable = true
	store.SkipDDL = createTable == "false"
	createTable = postgres.ResolveCreateTableQuery(createTable)
	if createTable == "" && !store.SkipDDL {
		createTable = postgres.DefaultCreateTableQuery
	}
	if !enableUpsert {
		upsertQuery = ""
	} else if upsertQuery == "" {
		upsertQuery = postgres.DefaultUpsertQuery
	}
	gen := &postgres.SqlGenPostgres{
		CreateTableSqlTemplate: createTable,
		DropTableSqlTemplate:   `drop table if exists "%s"`,
		UpsertQueryTemplate:    upsertQuery,
	}
	store.SqlGenerator = gen
	postgres.RefuseConflictsOnRequest(&store.AbstractSqlStore)

	if err = conn.Open(&store.AbstractSqlStore); err != nil {
		return err
	}

	if !store.SkipDDL {
		if err = store.CreateTable(context.Background(), abstract_sql.DEFAULT_TABLE); err != nil {
			return fmt.Errorf("init table %s: %v", abstract_sql.DEFAULT_TABLE, err)
		}
	}

	postgres.ConfigureListOrdering(store.DB, gen)

	return nil
}
