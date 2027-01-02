package treewalk

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk/treewalktest"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// Whoever calls it gets all that had changed by then, by the clock of the filer.
func TestFollowThroughNow(t *testing.T) {
	for _, skew := range []time.Duration{0, time.Hour, -time.Hour} {
		f := treewalktest.NewFiler()
		f.Skew = skew
		client := treewalktest.Serve(t, f)
		f.Put("/before", 1, 0)
		sinceNs, err := SnapshotTsNs(context.Background(), client, "/")
		if err != nil {
			t.Fatal(err)
		}
		f.Put("/made", 1, 0)
		f.Rename("/before", "/renamed")
		var got []string
		if err := FollowThroughNow(context.Background(), client, "test", "/", sinceNs, func(event *filer_pb.SubscribeMetadataResponse) error {
			got = append(got, event.EventNotification.NewEntry.GetName())
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if want := []string{"made", "renamed"}; !slices.Equal(got, want) {
			t.Errorf("with the filer's clock %v ahead: got the changes %v, want %v", skew, got, want)
		}
	}
}
