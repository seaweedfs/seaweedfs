package weed_server

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// leftoverTestStore stands for a store whose rows expire on their own.
type leftoverTestStore struct {
	*renameTestStore
	asked []util.FullPath
}

func (s *leftoverTestStore) RemoveExpiredLeftover(_ context.Context, p util.FullPath) (bool, error) {
	s.asked = append(s.asked, p)
	return false, nil
}

// A lookup that finds nothing under a TTL rule may be of an entry such a
// store expired, which only the store can clear the rest of.
func TestLookupMissUnderATTLRuleAsksTheStoreForWhatExpiryLeft(t *testing.T) {
	fs, store := newTxnTestServer(t, nil)
	leaving := &leftoverTestStore{renameTestStore: store}
	fs.filer.Store = filer.NewFilerStoreWrapper(leaving)
	fs.filer.FilerConf = filer.NewFilerConf()
	if err := fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/cam/", Ttl: "1h"}); err != nil {
		t.Fatal(err)
	}

	for _, bucket := range []string{"cam", "other"} {
		_, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/" + bucket + "/day1", Name: "a.mp4"})
		if !errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("lookup in %s: %v, want not found", bucket, err)
		}
	}
	if want := []util.FullPath{"/buckets/cam/day1/a.mp4"}; !slices.Equal(leaving.asked, want) {
		t.Fatalf("store asked about %v, want %v", leaving.asked, want)
	}
}
