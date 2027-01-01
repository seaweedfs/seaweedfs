package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// CreatePolicyWithDetails implements credential.PolicyDetailsStore
func (store *PostgresStore) CreatePolicyWithDetails(ctx context.Context, name string, document policy_engine.PolicyDocument, details credential.PolicyDetails) error {
	if !store.configured {
		return fmt.Errorf("store not configured")
	}
	documentJSON, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("failed to marshal policy document: %w", err)
	}
	tagsJSON, err := json.Marshal(details.Tags)
	if err != nil {
		return fmt.Errorf("failed to marshal tags: %w", err)
	}
	result, err := store.db.ExecContext(ctx,
		"INSERT INTO policies (name, document, description, tags) VALUES ($1, $2, $3, $4) ON CONFLICT (name) DO NOTHING",
		name, jsonbParam(documentJSON), details.Description, jsonbParam(tagsJSON))
	if err != nil {
		return fmt.Errorf("failed to insert policy: %w", err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}
	if rowsAffected == 0 {
		return credential.ErrPolicyAlreadyExists
	}
	return nil
}

// GetPolicyDetails implements credential.PolicyDetailsStore
func (store *PostgresStore) GetPolicyDetails(ctx context.Context, name string) (credential.PolicyDetails, error) {
	if !store.configured {
		return credential.PolicyDetails{}, fmt.Errorf("store not configured")
	}
	return scanPolicyDetails(store.db.QueryRowContext(ctx, "SELECT description, tags FROM policies WHERE name = $1", name))
}

// ChangePolicyDetails implements credential.PolicyDetailsStore
func (store *PostgresStore) ChangePolicyDetails(ctx context.Context, name string, change func(details *credential.PolicyDetails) error) error {
	if !store.configured {
		return fmt.Errorf("store not configured")
	}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	details, err := scanPolicyDetails(tx.QueryRowContext(ctx, "SELECT description, tags FROM policies WHERE name = $1 FOR UPDATE", name))
	if err != nil {
		return err
	}
	if err := change(&details); err != nil {
		return err
	}
	tagsJSON, err := json.Marshal(details.Tags)
	if err != nil {
		return fmt.Errorf("failed to marshal tags: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE policies SET description = $2, tags = $3 WHERE name = $1",
		name, details.Description, jsonbParam(tagsJSON)); err != nil {
		return fmt.Errorf("failed to update the details of policy %s: %w", name, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit the details of policy %s: %w", name, err)
	}
	return nil
}

func scanPolicyDetails(row *sql.Row) (details credential.PolicyDetails, err error) {
	var tagsJSON []byte
	if err := row.Scan(&details.Description, &tagsJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return details, credential.ErrPolicyNotFound
		}
		return details, fmt.Errorf("failed to query the details of a policy: %w", err)
	}
	if len(tagsJSON) > 0 {
		if err := json.Unmarshal(tagsJSON, &details.Tags); err != nil {
			return details, fmt.Errorf("failed to unmarshal the tags of a policy: %w", err)
		}
	}
	return details, nil
}
