package mount

import (
	"context"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestIsFilerConfUpdateEventMatchesRenameTarget(t *testing.T) {
	event := &filer_pb.SubscribeMetadataResponse{
		Directory: "/tmp",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: filer.FilerConfName},
			NewEntry:      &filer_pb.Entry{Name: filer.FilerConfName},
			NewParentPath: filer.DirectoryEtcSeaweedFS,
		},
	}

	if !isFilerConfUpdateEvent(event, filer.DirectoryEtcSeaweedFS, filer.FilerConfName) {
		t.Fatalf("expected rename target to match filer.conf watcher")
	}
}

const (
	wormFilerConf     = `{"version":2,"locations":[{"locationPrefix":"/worm/","worm":true}]}`
	readOnlyFilerConf = `{"version":2,"locations":[{"locationPrefix":"/ro/","readOnly":true}]}`
	// What a later release writes once it adds a rule field: ProtoToText
	// emits every field, so the field is there whether a rule uses it or not.
	laterReleaseFilerConf = `{"version":2,"locations":[{"locationPrefix":"/worm/","worm":false,"aFieldAddedLater":false}]}`
)

// confFiler serves metadata events and a filer.conf.
type confFiler struct {
	*eventFilerServer
	conf      string
	chunkOnly bool
}

func (f *confFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.chunkOnly {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 64}}}}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: []byte(f.conf)}}, nil
}

func filerConfEvent(content string) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		Directory: filer.DirectoryEtcSeaweedFS,
		TsNs:      time.Now().UnixNano(),
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{Name: filer.FilerConfName, Content: []byte(content)},
		},
	}
}

// newFilerConfMount is a mount that loaded wormFilerConf, with the follower of
// its changes.
func newFilerConfMount(t *testing.T) (*WFS, *eventFilerServer, *meta_cache.MetadataFollower) {
	t.Helper()
	wfs, events := newMetaSubscriberMount(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, &confFiler{eventFilerServer: events, conf: wormFilerConf})}
	follower, err := wfs.subscribeFilerConfEvents()
	if err != nil {
		t.Fatalf("subscribeFilerConfEvents: %v", err)
	}
	if !wfs.FilerConf.MatchStorageRule("/worm/f").GetWorm() {
		t.Fatal("the WORM rule of the filer.conf the mount started with was not loaded")
	}
	return wfs, events, follower
}

// The read refuses a filer.conf held only in chunks; the mount starts without
// rules instead of failing.
// A filer that is down after it must not turn that answer into a failure.
func TestFilerConfHeldOnlyInChunksLeavesTheMountRunning(t *testing.T) {
	for name, down := range map[string]bool{"one filer": false, "next filer down": true} {
		t.Run(name, func(t *testing.T) {
			wfs, events := newMetaSubscriberMount(t)
			wfs.FilerConf = filer.NewFilerConf()
			wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, &confFiler{eventFilerServer: events, chunkOnly: true})}
			if down {
				wfs.option.FilerAddresses = append(wfs.option.FilerAddresses, closedFilerAddress(t))
			}
			if _, err := wfs.subscribeFilerConfEvents(); err != nil {
				t.Fatalf("a filer.conf held only in chunks failed the mount: %v", err)
			}
			if wfs.FilerConf != nil {
				t.Error("the mount kept rules for a filer.conf it could not read")
			}
		})
	}
}

func closedFilerAddress(t *testing.T) pb.ServerAddress {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	_ = listener.Close()
	return pb.NewServerAddressWithGrpcPort("127.0.0.1:1", port)
}

// A filer.conf change the mount cannot parse, such as one carrying a field from
// a later release, leaves the rules the mount has in force; the next change
// that parses applies as usual.
func TestFilerConfChangeThatDoesNotParseKeepsTheRules(t *testing.T) {
	wfs, _, follower := newFilerConfMount(t)

	if err := follower.ProcessEventFn(filerConfEvent(laterReleaseFilerConf)); err != nil {
		t.Fatalf("a filer.conf change the mount cannot parse failed its event, which ends the mount through FatalOnError: %v", err)
	}
	if !wfs.FilerConf.MatchStorageRule("/worm/f").GetWorm() {
		t.Error("a filer.conf change the mount could not parse dropped the WORM rule")
	}

	if err := follower.ProcessEventFn(filerConfEvent(readOnlyFilerConf)); err != nil {
		t.Fatalf("process a filer.conf change: %v", err)
	}
	if !wfs.FilerConf.MatchStorageRule("/ro/f").GetReadOnly() || wfs.FilerConf.MatchStorageRule("/worm/f").GetWorm() {
		t.Error("the filer.conf change after the one that did not parse was not applied")
	}
}

// TestFilerConfChangeThatDoesNotParseLeavesTheMountRunning drives the real
// subscription. The follower's error used to reach FatalOnError, and
// glog.Fatalf ended the mount. The child runs in its own process so the parent
// can read the exit code: 255 is glog's fatal exit.
func TestFilerConfChangeThatDoesNotParseLeavesTheMountRunning(t *testing.T) {
	if os.Getenv(subscriberChildEnv) == "1" {
		runFilerConfChangeThatDoesNotParse(t)
		return
	}

	cmd := exec.Command(os.Args[0],
		"-test.run=TestFilerConfChangeThatDoesNotParseLeavesTheMountRunning$",
		"-test.timeout=120s",
		"-test.v",
	)
	cmd.Env = append(os.Environ(), subscriberChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		return
	}
	if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 255 {
		t.Fatalf("a filer.conf change the mount could not parse ended the mount through glog.Fatalf (exit 255).\n%s",
			headLines(string(out), 40))
	}
	t.Fatalf("child test failed: %v\n%s", err, headLines(string(out), 40))
}

func runFilerConfChangeThatDoesNotParse(t *testing.T) {
	wfs, events, follower := newFilerConfMount(t)
	processed := make(chan struct{}, 2)
	process := follower.ProcessEventFn
	follower.ProcessEventFn = func(resp *filer_pb.SubscribeMetadataResponse) error {
		err := process(resp)
		select {
		case processed <- struct{}{}:
		default:
		}
		return err
	}
	wfs.followMetadataUpdates(time.Now(), follower)
	defer wfs.stopMetadataFollow()

	select {
	case <-events.subscribed:
	case <-time.After(15 * time.Second):
		t.Fatal("the mount never subscribed to the filer")
	}

	events.push(filerConfEvent(laterReleaseFilerConf))
	events.push(filerConfEvent(readOnlyFilerConf))
	for range 2 {
		select {
		case <-processed:
		case <-time.After(15 * time.Second):
			t.Fatal("the subscription did not deliver both filer.conf changes")
		}
	}
	if !wfs.FilerConf.MatchStorageRule("/ro/f").GetReadOnly() {
		t.Error("the filer.conf change after the one that did not parse was not applied")
	}
}
