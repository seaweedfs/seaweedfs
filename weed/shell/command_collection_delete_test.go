package shell

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

type collectionDeleteTestMaster struct {
	fakeDiscoveryServer
	deleted []string
}

func (m *collectionDeleteTestMaster) CollectionList(context.Context, *master_pb.CollectionListRequest) (*master_pb.CollectionListResponse, error) {
	return &master_pb.CollectionListResponse{Collections: []*master_pb.Collection{{Name: ""}, {Name: "photos"}}}, nil
}

func (m *collectionDeleteTestMaster) CollectionDelete(_ context.Context, req *master_pb.CollectionDeleteRequest) (*master_pb.CollectionDeleteResponse, error) {
	m.deleted = append(m.deleted, req.Name)
	return &master_pb.CollectionDeleteResponse{}, nil
}

func TestCollectionDeleteFailsForAnUnknownCollection(t *testing.T) {
	master := &collectionDeleteTestMaster{}
	commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, master), 10*time.Second)
	defer cancel()
	commandEnv.noLock = true

	run := func(args ...string) error {
		return (&commandCollectionDelete{}).Do(args, commandEnv, io.Discard)
	}
	for _, args := range [][]string{{"-collection", "photo"}, {"-collection", "photo", "-apply"}} {
		if err := run(args...); err == nil || !strings.Contains(err.Error(), "collection 'photo' not found") {
			t.Errorf("collection.delete %v: %v, want not found", args, err)
		}
	}
	for _, name := range []string{"photos", "_default"} {
		if err := run("-collection", name, "-apply"); err != nil {
			t.Errorf("collection.delete %s: %v", name, err)
		}
	}
	if want := []string{"photo", "photos", ""}; !slices.Equal(master.deleted, want) {
		t.Errorf("deleted %q, want %q", master.deleted, want)
	}
}
