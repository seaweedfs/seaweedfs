package master

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// attachMaster is a blockmaster with a published volume, vol-rf3.
func attachMaster(t *testing.T) *services {
	t.Helper()
	h := newTestMasterWithControllerConfig(t, t.TempDir(), authority.TopologyControllerConfig{ExpectedSlotsPerVolume: 3})
	t.Cleanup(func() { closeTestMaster(t, h) })
	rf3Primary(t, h)
	return newServices(h)
}

func attachVol(s *services, node string) error {
	_, err := s.AttachVolume(context.Background(), &control.AttachVolumeRequest{VolumeId: "vol-rf3", NodeId: node})
	return err
}

func detachVol(s *services, node string) error {
	_, err := s.DetachVolume(context.Background(), &control.DetachVolumeRequest{VolumeId: "vol-rf3", NodeId: node})
	return err
}

// One node has the volume at a time. Only its own detach takes it away: a late
// or repeated one of the node before leaves the next node alone.
func TestAVolumeIsAttachedToOneNode(t *testing.T) {
	s := attachMaster(t)
	first := s.host.nodes.last
	want := func(step, node string, change uint64) {
		t.Helper()
		if got := s.host.nodes.vols["vol-rf3"]; got.Node != node || got.Number-first != change {
			t.Fatalf("%s: the record is node %q, change %d; want node %q, change %d", step, got.Node, got.Number-first, node, change)
		}
	}
	ok := func(step string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	ok("detach before any attach", detachVol(s, "node-a"))
	ok("detach from any node before any attach", detachVol(s, ""))
	if _, had := s.host.nodes.vols["vol-rf3"]; had {
		t.Fatal("a detach made a record for a volume that had none")
	}
	ok("attach a", attachVol(s, "node-a"))
	want("attach a", "node-a", 1)
	ok("attach a again", attachVol(s, "node-a"))
	want("attach a again", "node-a", 1)
	err := attachVol(s, "node-b")
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("attach b while a has the volume: %v; want FailedPrecondition", err)
	}
	if reason, about := lifecycleclient.ReasonDetail(err); reason != lifecycleclient.ReasonAttachedElsewhere || about[lifecycleclient.NodeMetadata] != "node-a" {
		t.Fatalf("attach b while a has the volume: reason %q, %v; want that node-a has it", reason, about)
	}
	want("attach b refused", "node-a", 1)
	ok("detach a", detachVol(s, "node-a"))
	want("detach a", "", 2)
	ok("detach a again", detachVol(s, "node-a"))
	want("detach a again", "", 2)
	ok("attach b", attachVol(s, "node-b"))
	want("attach b", "node-b", 3)
	ok("late detach a", detachVol(s, "node-a"))
	want("late detach a", "node-b", 3)
	ok("detach any", detachVol(s, ""))
	want("detach any", "", 4)
}

// A call that waited for the lock until its caller gave up changes nothing: the
// caller may have made the opposite call since, and that one may be through.
func TestALateAttachOrDetachChangesNothing(t *testing.T) {
	for _, c := range []struct {
		name string
		late func(*services, context.Context) error
		then func(*services) error
		want string
	}{
		{"attach", func(s *services, ctx context.Context) error {
			_, err := s.AttachVolume(ctx, &control.AttachVolumeRequest{VolumeId: "vol-rf3", NodeId: "node-a"})
			return err
		}, func(s *services) error { return detachVol(s, "node-a") }, ""},
		{"detach", func(s *services, ctx context.Context) error {
			_, err := s.DetachVolume(ctx, &control.DetachVolumeRequest{VolumeId: "vol-rf3", NodeId: "node-a"})
			return err
		}, func(s *services) error { return attachVol(s, "node-a") }, "node-a"},
	} {
		s := attachMaster(t)
		if err := errors.Join(attachVol(s, "node-a"), c.then(s)); err != nil {
			t.Fatal(err)
		}
		ctx, giveUp := context.WithCancel(context.Background())
		answer := make(chan error, 1)
		s.host.workspaceMu.Lock()
		go func() { answer <- c.late(s, ctx) }()
		giveUp()
		s.host.workspaceMu.Unlock()
		if err := c.then(s); err != nil { // the opposite call, before or after the late one has the lock
			t.Fatal(err)
		}
		if err := <-answer; status.Code(err) != codes.Canceled {
			t.Errorf("the late %s: %v; want Canceled", c.name, err)
		}
		if got := s.host.nodes.vols["vol-rf3"].Node; got != c.want {
			t.Errorf("after a late %s node %q has the volume; want %q", c.name, got, c.want)
		}
	}
}

func TestAttachVolumeChecksItsRequest(t *testing.T) {
	s := attachMaster(t)
	ctx := context.Background()
	for _, c := range []struct {
		volume, node string
		want         codes.Code
	}{{"", "node-a", codes.InvalidArgument}, {"vol-rf3", "", codes.InvalidArgument}, {"no-such", "node-a", codes.NotFound}} {
		if _, err := s.AttachVolume(ctx, &control.AttachVolumeRequest{VolumeId: c.volume, NodeId: c.node}); status.Code(err) != c.want {
			t.Errorf("attach %q to %q: %v; want %v", c.volume, c.node, err, c.want)
		}
	}
	if _, err := s.DetachVolume(ctx, &control.DetachVolumeRequest{NodeId: "node-a"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("detach without a volume: %v; want InvalidArgument", err)
	}
	if _, err := s.DetachVolume(ctx, &control.DetachVolumeRequest{VolumeId: "no-such", NodeId: "node-a"}); err != nil {
		t.Errorf("detach of a volume that is gone: %v; want success", err)
	}
}

// A restarted blockmaster knows the node and goes on counting, also past the
// number of a volume that is deleted.
func TestNodeAttachmentsOutliveARestart(t *testing.T) {
	dir := t.TempDir()
	load := func() *nodeAttachments {
		t.Helper()
		a, err := loadNodeAttachments(dir)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	attach := func(a *nodeAttachments, volume, node string) {
		t.Helper()
		if _, err := a.attach(volume, node); err != nil {
			t.Fatal(err)
		}
	}
	a := load()
	first := a.last
	attach(a, "v1", "node-a")
	attach(a, "v2", "node-a")
	must(a.detach("v2", "node-a"))
	a = load()
	if a.vols["v1"] != (nodeAttachment{"node-a", first + 1}) || a.vols["v2"] != (nodeAttachment{"", first + 3}) {
		t.Fatalf("after a restart: %+v; the first number was %d", a.vols, first+1)
	}
	must(a.forget("v2"))
	a = load()
	if _, had := a.vols["v2"]; had {
		t.Fatal("the record of a deleted volume is there again")
	}
	attach(a, "v2", "node-b")
	if got := a.vols["v2"].Number; got <= first+3 {
		t.Fatalf("a new volume of the same name begins with number %d; want one never given before, above %d", got, first+3)
	}
	// Even if the clock has gone back.
	ahead := uint64(time.Now().Add(time.Hour).UnixMicro())
	must(os.WriteFile(filepath.Join(dir, nodeAttachmentFile), fmt.Appendf(nil, `{"last":%d,"volumes":{}}`, ahead), 0o600))
	if a = load(); a.last != ahead {
		t.Fatalf("the count goes on from %d; want %d, the last number in the file", a.last, ahead)
	}
	// Even if the file is lost.
	must(os.Remove(filepath.Join(dir, nodeAttachmentFile)))
	if a = load(); a.last <= first+3 {
		t.Fatalf("without the file the count begins again at %d; want it above %d", a.last, first+3)
	}
}

func TestDeletingAVolumeForgetsItsNode(t *testing.T) {
	h := newTestMaster(t, t.TempDir())
	defer closeTestMaster(t, h)
	s := newServices(h)
	if _, err := s.CreateVolume(context.Background(), &control.CreateVolumeRequest{VolumeId: "pvc-a", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.nodes.attach("pvc-a", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteVolume(context.Background(), &control.DeleteVolumeRequest{VolumeId: "pvc-a"}); err != nil {
		t.Fatal(err)
	}
	if r, had := h.nodes.vols["pvc-a"]; had {
		t.Fatalf("the deleted volume still has the record %+v", r)
	}
}

// What is not stored is not answered, and the same call can be made again.
func TestAnAttachmentThatIsNotStoredIsNotGiven(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	a, err := loadNodeAttachments(dir) // the directory is not there yet
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.attach("v1", "node-a"); err == nil {
		t.Fatal("an attach that could not be stored succeeded")
	}
	if len(a.vols) != 0 {
		t.Fatalf("it left %+v", a.vols)
	}
	if err := a.detach("v1", "node-a"); err == nil {
		t.Fatal("a detach succeeded that cannot know what the disk has")
	}
	if err := a.forget("v1"); err == nil {
		t.Fatal("a delete succeeded that cannot know what the disk has")
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	// The write that failed went to the disk all the same.
	if err := os.WriteFile(filepath.Join(dir, nodeAttachmentFile), fmt.Appendf(nil, `{"last":%d,"volumes":{"v1":{"node":"node-a","number":%[1]d}}}`, a.last+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := a.detach("v1", "node-a"); err != nil {
		t.Fatalf("the detach again: %v", err)
	}
	if b, err := loadNodeAttachments(dir); err != nil || len(b.vols) != 0 {
		t.Fatalf("after that detach a restart finds %+v, %v; want no record", b.vols, err)
	}
	if _, err := a.attach("v1", "node-a"); err != nil {
		t.Fatalf("the same attach again: %v", err)
	}
}

// The process before may have ended between writing the file and syncing it: a
// record that was read is stored again before an answer relies on it.
func TestARecordThatWasReadIsStoredBeforeItIsGiven(t *testing.T) {
	dir := t.TempDir()
	a, err := loadNodeAttachments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.attach("v1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if a, err = loadNodeAttachments(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, nodeAttachmentFile)); err != nil { // as a power loss may leave it
		t.Fatal(err)
	}
	if _, err := a.attach("v1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if b, err := loadNodeAttachments(dir); err != nil || b.vols["v1"].Node != "node-a" {
		t.Fatalf("after the attach the disk has %+v, %v; want node-a", b.vols, err)
	}
}

func TestDamagedNodeAttachmentsStopTheStart(t *testing.T) {
	for _, body := range []string{"{", `{"last":1,"volumes":{"v1":{"node":"a","number":2}}}`, `{"last":1,"volumes":{"v1":{"node":"a"}}}`} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, nodeAttachmentFile), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadNodeAttachments(dir); err == nil {
			t.Errorf("%s was accepted", body)
		}
	}
}
