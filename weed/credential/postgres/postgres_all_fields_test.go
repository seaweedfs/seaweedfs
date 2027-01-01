package postgres

import (
	"database/sql"
	"testing"

	credential_store_test "github.com/seaweedfs/seaweedfs/weed/credential/store_test"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util/pgxutil"
	"github.com/stretchr/testify/require"
)

func TestKeepsAllFields(t *testing.T) {
	credential_store_test.TestKeepsAllFields(t, newTestStore(t, store_test.NewPostgresTestDatabase(t)))
}

// The tables of the first versions get the columns that they do not have.
func TestKeepsAllFieldsInOldTables(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	dsn, _ := pgxutil.BuildDSN(db)
	conn, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.Exec(`
		CREATE TABLE users (username VARCHAR(255) PRIMARY KEY, email VARCHAR(255), account_data JSONB, actions JSONB,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE credentials (id SERIAL PRIMARY KEY, username VARCHAR(255) REFERENCES users(username) ON DELETE CASCADE,
			access_key VARCHAR(255) UNIQUE NOT NULL, secret_key VARCHAR(255) NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
		CREATE TABLE policies (name VARCHAR(255) PRIMARY KEY, document JSONB NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);`)
	require.NoError(t, err)
	credential_store_test.TestKeepsAllFields(t, newTestStore(t, db))
}
