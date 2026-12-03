package treewalk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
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
// events before it are gone. It is 0 when no log is kept.
func LogStartTsNs(ctx context.Context, client filer_pb.SeaweedFilerClient) (int64, error) {
	day, err := firstName(ctx, client, filer.SystemLogDir, func(name string) bool {
		_, err := time.Parse("2006-01-02", name)
		return err == nil
	})
	if err != nil || day == "" {
		return 0, err
	}
	minute, err := firstName(ctx, client, filer.SystemLogDir+"/"+day, func(name string) bool {
		if len(name) < 5 {
			return false
		}
		_, err := time.Parse("15-04", name[:5])
		return err == nil
	})
	if err != nil {
		return 0, err
	}
	stamp := day + "-00-00"
	if minute != "" {
		stamp = day + "-" + minute[:5]
	}
	t, err := time.Parse("2006-01-02-15-04", stamp)
	return t.UnixNano(), err
}

// firstName is the smallest name in dir that valid accepts. The whole
// directory is read, since some stores do not list in name order.
func firstName(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string, valid func(string) bool) (string, error) {
	first := ""
	err := filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if valid(entry.Name) && (first == "" || entry.Name < first) {
			first = entry.Name
		}
		return nil
	}, "", false, math.MaxInt32)
	if errors.Is(err, filer_pb.ErrNotFound) {
		err = nil
	}
	if err != nil {
		return "", fmt.Errorf("list %s: %w", dir, err)
	}
	return first, nil
}
