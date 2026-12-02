package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestFindEntryReportsAFailedReadAsAnError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI("mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200"))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Disconnect(context.Background())
	store := &MongodbStore{connect: client, database: "seaweedfs_test", collectionName: "find"}

	_, err = store.FindEntry(ctx, util.FullPath("/buckets/b/kept.bin"))
	if err == nil {
		t.Fatal("find succeeded although the server cannot be reached")
	}
	if errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("a failed read was reported as a missing entry: %v", err)
	}
}
