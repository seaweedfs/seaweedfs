package arangodb

import (
	"context"
	"errors"
	"testing"

	"github.com/arangodb/go-driver"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type unreachableCollection struct {
	driver.Collection
}

func (unreachableCollection) ReadDocument(ctx context.Context, key string, result interface{}) (driver.DocumentMeta, error) {
	return driver.DocumentMeta{}, errors.New("connect: connection refused")
}

func TestFindEntryReportsAFailedReadAsAnError(t *testing.T) {
	store := &ArangodbStore{buckets: map[string]driver.Collection{"b": unreachableCollection{}}}

	_, err := store.FindEntry(context.Background(), util.FullPath("/buckets/b/kept.bin"))
	if err == nil {
		t.Fatal("find succeeded although the server cannot be reached")
	}
	if errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("a failed read was reported as a missing entry: %v", err)
	}
}
