package arangodb

import (
	"context"
	"errors"
	"testing"

	"github.com/arangodb/go-driver"
	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

type removeCollection struct {
	driver.Collection
	err error
}

func (c removeCollection) RemoveDocument(ctx context.Context, key string) (driver.DocumentMeta, error) {
	return driver.DocumentMeta{}, c.err
}

func TestKvDeleteErrors(t *testing.T) {
	unavailable := errors.New("connection refused")
	for _, tc := range []struct {
		name        string
		remove, end error
	}{
		{name: "removed"},
		{name: "no such key", remove: driver.ArangoError{HasError: true, Code: 404}},
		{name: "failed", remove: unavailable, end: unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &ArangodbStore{kvCollection: removeCollection{err: tc.remove}}
			err := store.KvDelete(context.Background(), []byte("key"))
			assert.ErrorIs(t, err, tc.end)
			assert.NotErrorIs(t, err, filer.ErrKvNotFound)
		})
	}
}
