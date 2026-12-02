package nvme

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func TestSessionRetryableWriteLogsReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		expired bool
	}{
		{"busy", frontend.ErrBackendBusy, false},
		{"not-ready", frontend.ErrNotReady, false},
		{"deadline", context.DeadlineExceeded, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			backend := &pressureWriteBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), err: tc.err}
			s := &Session{handler: NewIOHandler(HandlerConfig{Backend: backend}), target: &Target{}, logger: log.New(&logs, "", 0), qid: 7, respCh: make(chan *response, 1), done: make(chan struct{})}
			req := &Request{payload: make([]byte, 512), receivedAt: time.Now(), capsule: CapsuleCommand{OpCode: ioWrite, NSID: 1, D10: 23}}
			if tc.expired {
				req.receivedAt = time.Now().Add(-5 * time.Second)
			}
			s.handleWrite(context.Background(), req)
			if got := (<-s.respCh).resp.Status; got != MakeStatusField(SCTGeneric, SCNamespaceNotReady, false) {
				t.Fatalf("completion=%#x", got)
			}
			for _, want := range []string{"nvme: Write failed", "qid=7", "nsid=1", "lba=23", "sc=0x82", "backend temporarily unavailable on write", tc.err.Error()} {
				if !strings.Contains(logs.String(), want) {
					t.Fatalf("missing %q in log %q", want, logs.String())
				}
			}
			if strings.Count(logs.String(), "\n") != 1 {
				t.Fatalf("want one failure line: %q", logs.String())
			}
		})
	}
}

func TestSessionRetryableWriteLogBoundAcrossConnections(t *testing.T) {
	var logs bytes.Buffer
	logger := log.New(&logs, "", 0)
	target := &Target{}
	write := func(target *Target, cause error) {
		backend := &pressureWriteBackend{Backend: testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}), err: cause}
		s := &Session{handler: NewIOHandler(HandlerConfig{Backend: backend}), target: target, logger: logger, respCh: make(chan *response, 1), done: make(chan struct{})}
		req := &Request{payload: make([]byte, 512), receivedAt: time.Now(), capsule: CapsuleCommand{OpCode: ioWrite, NSID: 1}}
		s.handleWrite(context.Background(), req)
		<-s.respCh
	}
	// Neither a successful write nor an unrelated error consumes the first
	// transient diagnostic or creates a new log stream.
	write(target, nil)
	write(target, errors.New("permanent failure"))
	if logs.Len() != 0 {
		t.Fatalf("unrelated writes logged: %q", logs.String())
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() { defer wg.Done(); write(target, frontend.ErrBackendBusy) }()
	}
	wg.Wait()
	if got := strings.Count(logs.String(), "nvme: Write failed"); got != 1 {
		t.Fatalf("burst across connections logged %d lines, want 1", got)
	}
	// A different volume must retain its first diagnostic.
	write(&Target{}, frontend.ErrNotReady)
	if got := strings.Count(logs.String(), "nvme: Write failed"); got != 2 {
		t.Fatalf("second target did not log independently: %d lines", got)
	}
	time.Sleep(1100 * time.Millisecond)
	write(target, frontend.ErrBackendBusy)
	if got := strings.Count(logs.String(), "nvme: Write failed"); got != 3 {
		t.Fatalf("diagnostics did not resume after the rate window: %d lines", got)
	}
}
