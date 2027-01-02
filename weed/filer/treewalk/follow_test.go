package treewalk

import (
	"context"
	"slices"
	"sync/atomic"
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

// pingedFiler calls pinged before it answers the n-th Ping, and can change the answer.
type pingedFiler struct {
	*treewalktest.Filer
	pings  atomic.Int32
	pinged func(n int32, answer *filer_pb.PingResponse)
}

func (f *pingedFiler) Ping(ctx context.Context, req *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	resp, err := f.Filer.Ping(ctx, req)
	f.pinged(f.pings.Add(1), resp)
	return resp, err
}

// A change that others overtake while it is under way gets its place in the log after them.
func TestFollowThroughNowGetsAnOvertakenChange(t *testing.T) {
	f := &pingedFiler{Filer: treewalktest.NewFiler()}
	client := treewalktest.Serve(t, f)
	f.Put("/before", 1, 0)
	f.pinged = func(n int32, _ *filer_pb.PingResponse) {
		if n == 2 { // the end is set, and this waits for the change
			f.Skew = 3 * time.Second
			f.Put("/overtaken", 1, 0)
		}
	}
	var got []string
	if err := FollowThroughNow(t.Context(), client, "test", "/", f.LastTs(), func(event *filer_pb.SubscribeMetadataResponse) error {
		got = append(got, event.EventNotification.NewEntry.GetName())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"overtaken"}; !slices.Equal(got, want) {
		t.Errorf("got the changes %v, want %v", got, want)
	}
}

func TestFollowThroughNowWaitsForAChange(t *testing.T) {
	var underWay atomic.Int64 // the stamp of a change that is not in the log yet, or 0
	f := &pingedFiler{Filer: treewalktest.NewFiler(), pinged: func(_ int32, answer *filer_pb.PingResponse) {
		if stamp := underWay.Load(); stamp != 0 {
			answer.LogCompleteTsNs = stamp - 1
		}
	}}
	client := treewalktest.Serve(t, f)
	f.Put("/before", 1, 0)
	sinceNs := f.LastTs()
	underWay.Store(time.Now().UnixNano())
	logMove := f.MoveQuietly("/before", "/renamed")
	go func() {
		time.Sleep(filersApart + 500*time.Millisecond)
		logMove()
		underWay.Store(0)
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

// An older filer gives a position with its listings. That goes on without another filer
// that is behind, so it must not be taken for a complete log.
func TestFollowThroughNowFailsWithAnOlderFiler(t *testing.T) {
	f := &pingedFiler{Filer: treewalktest.NewFiler(), pinged: func(_ int32, answer *filer_pb.PingResponse) { answer.LogCompleteTsNs = 0 }}
	client := treewalktest.Serve(t, f)
	f.Put("/file", 1, 0)
	if err := FollowThroughNow(t.Context(), client, "test", "/", f.LastTs(), func(*filer_pb.SubscribeMetadataResponse) error { return nil }); err == nil {
		t.Error("a filer that does not say what it has logged was taken to have logged everything")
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
