package treewalk

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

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

// replicaFiler may list from replicas of its store, so a listing gives no log position.
type replicaFiler struct {
	*treewalktest.Filer
	underWay atomic.Int64 // the stamp of a change that is not in the log yet, or 0
}

type silentListing struct {
	filer_pb.SeaweedFiler_ListEntriesServer
}

func (silentListing) SetTrailer(metadata.MD) {}
func (s silentListing) Send(resp *filer_pb.ListEntriesResponse) error {
	return s.SeaweedFiler_ListEntriesServer.Send(&filer_pb.ListEntriesResponse{Entry: resp.Entry})
}

func (f *replicaFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	return f.Filer.ListEntries(req, silentListing{stream})
}

func (f *replicaFiler) Ping(ctx context.Context, req *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	resp, err := f.Filer.Ping(ctx, req)
	resp.LogCompleteTsNs = resp.LogTsNs
	if stamp := f.underWay.Load(); stamp != 0 {
		resp.LogCompleteTsNs = stamp - 1
	}
	return resp, err
}

func TestFollowThroughNowWaitsForAChangeWithoutAListing(t *testing.T) {
	f := &replicaFiler{Filer: treewalktest.NewFiler()}
	client := treewalktest.Serve(t, f)
	f.Put("/before", 1, 0)
	sinceNs := f.LastTs()
	f.underWay.Store(time.Now().UnixNano())
	logMove := f.MoveQuietly("/before", "/renamed")
	go func() {
		time.Sleep(filersApart + 500*time.Millisecond)
		logMove()
		f.underWay.Store(0)
	}()
	var got []string
	if err := FollowThroughNow(t.Context(), client, "test", "/", sinceNs, func(event *filer_pb.SubscribeMetadataResponse) error {
		got = append(got, event.EventNotification.NewEntry.GetName())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"renamed"}; !slices.Equal(got, want) {
		t.Errorf("got the changes %v, want %v", got, want)
	}
}

// oldReplicaFiler is a replicaFiler from before Ping gave a position.
type oldReplicaFiler struct{ *replicaFiler }

func (f oldReplicaFiler) Ping(ctx context.Context, req *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	return f.Filer.Ping(ctx, req)
}

// What is not known to be complete must not be taken for that.
func TestFollowThroughNowFailsWithoutAPosition(t *testing.T) {
	client := treewalktest.Serve(t, oldReplicaFiler{&replicaFiler{Filer: treewalktest.NewFiler()}})
	if err := FollowThroughNow(t.Context(), client, "test", "/", time.Now().UnixNano(), func(*filer_pb.SubscribeMetadataResponse) error { return nil }); err == nil {
		t.Error("a filer that gives no position was taken to have logged everything")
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
