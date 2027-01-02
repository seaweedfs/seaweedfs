package weed_server

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// timedStream notes when the events come, as the time after start.
type timedStream struct {
	ctx   context.Context
	start time.Time
	came  []time.Duration
}

func (s *timedStream) Context() context.Context { return s.ctx }

func (s *timedStream) Send(resp *filer_pb.SubscribeMetadataResponse) error {
	if resp.GetEventNotification().GetNewEntry() != nil {
		s.came = append(s.came, time.Since(s.start))
	}
	return nil
}

// Every wake-up of a subscriber costs a filer more than an event does, so events that
// come fast are sent in groups. One that comes after a pause does not wait.
func TestSubscriberIsSentFastEventsInGroups(t *testing.T) {
	h := newSubscribeHarness(t) // not below: a filer has loops that do not end
	synctest.Test(t, func(t *testing.T) {
		// Time only goes on while everybody waits for something that was made here.
		log := h.f.LocalMetaLogBuffer
		h.f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", time.Minute, h.flushToStore, nil, nil)
		defer func() {
			h.f.LocalMetaLogBuffer.ShutdownLogBuffer()
			h.f.LocalMetaLogBuffer.WaitForShutdown()
			h.f.LocalMetaLogBuffer = log
		}()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := &timedStream{ctx: ctx, start: time.Now()}
		done := make(chan error, 1)
		go func() {
			req := &filer_pb.SubscribeMetadataRequest{ClientName: "mount", ClientId: 7, ClientEpoch: 1, SinceNs: stream.start.UnixNano()}
			done <- h.fs.subscribeLocalMetadata(req, stream, make(chan struct{}))
		}()

		var logged []time.Duration
		event := func() {
			h.append(time.Now().UnixNano())
			logged = append(logged, time.Since(stream.start))
			synctest.Wait()
		}
		time.Sleep(time.Second)
		for range 100 {
			event()
			time.Sleep(time.Millisecond)
		}
		for i := range 300 {
			time.Sleep(200*time.Millisecond + time.Duration(i)*time.Millisecond)
			event()
		}
		time.Sleep(time.Second)

		if len(stream.came) != len(logged) {
			t.Fatalf("%d of %d events came", len(stream.came), len(logged))
		}
		groups := 0
		for i, came := range stream.came {
			if i == 0 || came != stream.came[i-1] {
				groups++
			}
			if late := came - logged[i]; late > eventGroupInterval || late > 0 && (i == 0 || i >= 100) {
				t.Errorf("event %d came %v late", i, late)
			}
		}
		if limit := int(100*time.Millisecond/eventGroupInterval) + 2 + 300; groups > limit {
			t.Errorf("%d events came at %d times, want %d at most", len(logged), groups, limit)
		}

		cancel()
		<-done
	})
}
