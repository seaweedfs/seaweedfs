package treewalk

import (
	"context"
	"slices"
	"sync"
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

// A change that others overtake while it is under way gets its place in the log after them.
func TestFollowThroughNowGetsAnOvertakenChange(t *testing.T) {
	f := treewalktest.NewFiler()
	client := treewalktest.Serve(t, f)
	f.Put("/before", 1, 0)
	sinceNs, err := SnapshotTsNs(t.Context(), client, "/")
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	f.BeforeList = func(string) { // it waits for the change
		once.Do(func() {
			f.Skew = 3 * time.Second
			f.Put("/overtaken", 1, 0)
		})
	}
	var got []string
	if err := FollowThroughNow(t.Context(), client, "test", "/", sinceNs, func(event *filer_pb.SubscribeMetadataResponse) error {
		got = append(got, event.EventNotification.NewEntry.GetName())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"overtaken"}; !slices.Equal(got, want) {
		t.Errorf("got the changes %v, want %v", got, want)
	}
}

// resendingFiler goes back in its log, and has two events with one stamp.
type resendingFiler struct {
	*treewalktest.Filer
}

func (f resendingFiler) SubscribeMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	for i, name := range []string{"a", "b", "c"} {
		if err := stream.Send(&filer_pb.SubscribeMetadataResponse{
			Directory:         "/",
			EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: name}},
			TsNs:              req.SinceNs + []int64{2, 2, 1}[i],
		}); err != nil {
			return err
		}
	}
	return nil
}

func TestFollowThroughNowLeavesNoEventOut(t *testing.T) {
	client := treewalktest.Serve(t, resendingFiler{treewalktest.NewFiler()})
	var got []string
	if err := FollowThroughNow(t.Context(), client, "test", "/", time.Now().UnixNano(), func(event *filer_pb.SubscribeMetadataResponse) error {
		got = append(got, event.EventNotification.NewEntry.GetName())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("got the changes %v, want %v", got, want)
	}
}
