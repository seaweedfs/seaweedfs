package treewalk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Follow reads the metadata events under prefix logged after sinceNs and up
// to untilNs, in log order, and passes each to each. Responses that carry no
// event are left out. It returns the position of the last event read, or
// sinceNs if there was none.
func Follow(ctx context.Context, client filer_pb.FilerClient, clientName, prefix string, sinceNs, untilNs int64, each func(event *filer_pb.SubscribeMetadataResponse) error) (int64, error) {
	if untilNs == 0 {
		return sinceNs, fmt.Errorf("follow %s: no end", prefix)
	}
	last := sinceNs
	err := subscribe(ctx, client, clientName, prefix, sinceNs, untilNs, func(event *filer_pb.SubscribeMetadataResponse) error {
		if event.EventNotification == nil || event.TsNs <= last {
			return nil
		}
		if err := each(event); err != nil {
			return err
		}
		last = event.TsNs
		return nil
	})
	return last, err
}

const (
	// filersApart is how far the clocks that the filers on one store stamp their
	// changes by can be apart. They keep them closer than that.
	filersApart = time.Second
	// maxLogLag is how long FollowThroughNow waits for a change that is still
	// under way. A filer that the master no longer lists holds the log of the others
	// back for less.
	maxLogLag = 5 * time.Minute
)

// FollowThroughNow passes each the events that Follow does, up to the last change that
// was made before the call, by any of the filers on the store of the one that is asked.
// It leaves out none that is not stamped above the one before: two filers can stamp
// alike, and a filer can go back in its log. So an event can come twice.
func FollowThroughNow(ctx context.Context, client filer_pb.FilerClient, clientName, prefix string, sinceNs int64, each func(event *filer_pb.SubscribeMetadataResponse) error) error {
	waitCtx, cancel := context.WithTimeoutCause(ctx, maxLogLag, fmt.Errorf("for more than %v a change is under way, or a filer is behind or can not be reached by the others", maxLogLag))
	defer cancel()
	var untilNs int64
	// A change that is under way gets its place in the log after those that overtake it. So
	// wait for all that have begun, and then read as far as the log has come by that time.
	for range 2 {
		reachedNs, err := LogReachedTsNs(waitCtx, client)
		if err != nil {
			return err
		}
		untilNs = reachedNs + int64(filersApart)
		if err := waitForLog(waitCtx, client, util.FullPath(prefix), untilNs); err != nil {
			return fmt.Errorf("wait for the metadata log to come to %v: %w", time.Unix(0, untilNs), err)
		}
	}
	return subscribe(ctx, client, clientName, prefix, sinceNs, untilNs, func(event *filer_pb.SubscribeMetadataResponse) error {
		if event.EventNotification == nil {
			return nil
		}
		return each(event)
	})
}

// LogReachedTsNs is a log position that no change the filer has made is above, by the
// clock of the filer.
func LogReachedTsNs(ctx context.Context, client filer_pb.FilerClient) (int64, error) {
	reachedNs, _, err := logPositions(ctx, client)
	return reachedNs, err
}

// logPositions returns LogReachedTsNs and the position that the log has every change up
// to, or 0 for it if the filer is too old to say.
func logPositions(ctx context.Context, client filer_pb.FilerClient) (reachedNs, completeNs int64, err error) {
	err = client.WithFilerClient(false, func(c filer_pb.SeaweedFilerClient) error {
		resp, err := c.Ping(ctx, &filer_pb.PingRequest{WithLogTsNs: true})
		if err != nil {
			return fmt.Errorf("ask how far the metadata log has come: %w", err)
		}
		if reachedNs, completeNs = resp.LogTsNs, resp.LogCompleteTsNs; reachedNs == 0 { // an older filer
			reachedNs = resp.StartTimeNs
		}
		return nil
	})
	return reachedNs, completeNs, err
}

// waitForLog returns once the filer's log has every change up to tsNs. It fails if the
// filer does not say so: an older one only tells with a listing, and not even then if it
// may have read a replica of the store.
func waitForLog(ctx context.Context, client filer_pb.FilerClient, dir util.FullPath, tsNs int64) error {
	for {
		_, completeNs, err := logPositions(ctx, client)
		if err == nil && completeNs == 0 {
			completeNs, err = SnapshotTsNs(ctx, client, dir)
		}
		if err != nil || completeNs >= tsNs {
			return err
		}
		if completeNs == 0 {
			return errors.New("the filer does not say up to where its metadata log is complete, which a newer version does")
		}
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// subscribe streams the responses of one metadata subscription to each, up to
// untilNs, or until ctx ends when untilNs is 0. With no end it asks for idle
// heartbeats, so a caller learns how far the log is read while nothing happens.
func subscribe(ctx context.Context, client filer_pb.FilerClient, clientName, prefix string, sinceNs, untilNs int64, each func(event *filer_pb.SubscribeMetadataResponse) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	return client.WithFilerClient(true, func(c filer_pb.SeaweedFilerClient) error {
		stream, err := c.SubscribeMetadata(ctx, &filer_pb.SubscribeMetadataRequest{
			ClientName:                  clientName,
			PathPrefix:                  prefix,
			SinceNs:                     sinceNs,
			UntilNs:                     untilNs,
			ClientId:                    util.RandomInt32(),
			ClientSupportsBatching:      true,
			ClientSupportsIdleHeartbeat: untilNs == 0,
		})
		if err != nil {
			return fmt.Errorf("subscribe %s: %w", prefix, err)
		}
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			for _, event := range append([]*filer_pb.SubscribeMetadataResponse{resp}, resp.Events...) {
				if untilNs != 0 && event.TsNs > untilNs {
					return nil
				}
				if err := each(event); err != nil {
					return err
				}
			}
		}
	})
}

// LogStartTsNs is when the oldest metadata log the filer keeps starts; the
// events before it are gone. It is 0 when no log is kept. A day with no log
// left in it, as a purge that stopped midway leaves, is passed over.
func LogStartTsNs(ctx context.Context, client filer_pb.SeaweedFilerClient) (int64, error) {
	days, err := names(ctx, client, filer.SystemLogDir, func(name string) bool {
		_, err := time.Parse("2006-01-02", name)
		return err == nil
	})
	if err != nil {
		return 0, err
	}
	sort.Strings(days)
	for _, day := range days {
		minutes, err := names(ctx, client, filer.SystemLogDir+"/"+day, func(name string) bool {
			if len(name) < 5 {
				return false
			}
			_, err := time.Parse("15-04", name[:5])
			return err == nil
		})
		if err != nil {
			return 0, err
		}
		if len(minutes) == 0 {
			continue
		}
		sort.Strings(minutes)
		t, err := time.Parse("2006-01-02-15-04", day+"-"+minutes[0][:5])
		return t.UnixNano(), err
	}
	return 0, nil
}

// SnapshotTsNs is the log position the filer says it has logged every event
// up to, from a listing of dir that reads one entry; 0 when the filer does
// not say.
func SnapshotTsNs(ctx context.Context, client filer_pb.FilerClient, dir util.FullPath) (int64, error) {
	var snapshot int64
	err := client.WithFilerClient(false, func(c filer_pb.SeaweedFilerClient) error {
		var err error
		snapshot, err = filer_pb.DoSeaweedListWithSnapshot(ctx, c, dir, "", func(*filer_pb.Entry, bool) error { return nil }, "", false, 1, 0)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("list %s: %w", dir, err)
	}
	return snapshot, nil
}

// waitForSnapshot returns once the filer says it has logged every event up
// to tsNs. A filer that does not say is taken to have.
func waitForSnapshot(ctx context.Context, client filer_pb.FilerClient, dir util.FullPath, tsNs int64) error {
	for {
		snapshot, err := SnapshotTsNs(ctx, client, dir)
		if err != nil || snapshot == 0 || snapshot >= tsNs {
			return err
		}
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
}

// names are the names in dir that valid accepts.
func names(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string, valid func(string) bool) ([]string, error) {
	var found []string
	err := filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if valid(entry.Name) {
			found = append(found, entry.Name)
		}
		return nil
	}, "", false, math.MaxInt32)
	if errors.Is(err, filer_pb.ErrNotFound) {
		err = nil
	}
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", dir, err)
	}
	return found, nil
}
