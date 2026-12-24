package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/require"
)

func enterAsync(in *uploadIntake, ctx context.Context) <-chan *uploadIntakeTicket {
	ch := make(chan *uploadIntakeTicket, 1)
	go func() { ch <- in.enter(ctx, 30*time.Second) }()
	return ch
}

func waitForWaiters(t *testing.T, in *uploadIntake, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		in.mu.Lock()
		w := len(in.waiters)
		in.mu.Unlock()
		if w == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waiters = %d, want %d", w, n)
		}
		time.Sleep(time.Millisecond)
	}
}

func fullIntake(t *testing.T) (*uploadIntake, []*uploadIntakeTicket) {
	in := newUploadIntake()
	var tickets []*uploadIntakeTicket
	for range uploadIntakeMinWindow {
		tickets = append(tickets, in.enter(context.Background(), uploadIntakeMaxWait))
	}
	return in, tickets
}

func TestUploadIntakeLetsUploadsInInOrder(t *testing.T) {
	in, tickets := fullIntake(t)
	first := enterAsync(in, context.Background())
	waitForWaiters(t, in, 1)
	second := enterAsync(in, context.Background())
	waitForWaiters(t, in, 2)
	select {
	case <-first:
		t.Fatal("an upload past the window was let in")
	default:
	}
	tickets[0].done()
	a := <-first
	select {
	case <-second:
		t.Fatal("the later upload was let in first")
	default:
	}
	tickets[1].done()
	b := <-second
	a.done()
	b.done()
	if in.admitted != 0 || len(in.waiters) != 0 {
		t.Fatalf("admitted=%d waiters=%d after all done", in.admitted, len(in.waiters))
	}
}

func TestUploadIntakeGrowsWhenWritesRunDry(t *testing.T) {
	in, tickets := fullIntake(t)
	waiter := enterAsync(in, context.Background())
	waitForWaiters(t, in, 1)
	// The body took longer to arrive than its write, and the write left
	// nothing to write while an upload waits: the link is slower than the disk.
	tickets[0].admittedAt = time.Now().Add(-time.Second)
	tickets[0].bodyRead()
	tickets[0].done()
	if in.window != uploadIntakeMinWindow+1 {
		t.Fatalf("window = %d, want %d", in.window, uploadIntakeMinWindow+1)
	}
	(<-waiter).done()
	tickets[1].done()
}

func TestUploadIntakeShrinksWhenBodiesWaitToBeWritten(t *testing.T) {
	in := newUploadIntake()
	in.window = 4
	tk := in.enter(context.Background(), uploadIntakeMaxWait)
	tk.bodyRead()
	tk.readAt = time.Now().Add(-time.Second)
	tk.admittedAt = tk.readAt
	tk.done()
	if in.window != 3 {
		t.Fatalf("window = %d after a body waited to be written, want 3", in.window)
	}
}

func TestUploadIntakeLetsAnUploadInAfterTheWait(t *testing.T) {
	in, tickets := fullIntake(t)
	late := in.enter(context.Background(), 20*time.Millisecond)
	if in.admitted != uploadIntakeMinWindow+1 || len(in.waiters) != 0 {
		t.Fatalf("admitted=%d waiters=%d, want %d and 0", in.admitted, len(in.waiters), uploadIntakeMinWindow+1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := enterAsync(in, ctx)
	waitForWaiters(t, in, 1)
	cancel()
	(<-cancelled).done()
	late.done()
	for _, tk := range tickets {
		tk.done()
	}
	if in.admitted != 0 || len(in.waiters) != 0 {
		t.Fatalf("admitted=%d waiters=%d after all done", in.admitted, len(in.waiters))
	}
}

func TestUploadIntakeNilTicket(t *testing.T) {
	var tk *uploadIntakeTicket
	tk.bodyRead()
	tk.done()
}

func TestUploadIntakeOnlyGatesClientsThatWait(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/1,01637037d6", nil)
	if (&VolumeServer{}).enterUploadIntake(context.Background(), r, 1) != nil {
		t.Fatal("an upload that sends its body at once was gated")
	}
	r.Header.Set("Expect", "100-continue")
	if (&VolumeServer{concurrentUploadLimit: 1 << 20}).enterUploadIntake(context.Background(), r, 1) != nil {
		t.Fatal("an upload was gated under an upload limit")
	}
}

func newIntakeTestVolumeServer(t *testing.T, vid needle.VolumeId) *VolumeServer {
	vs := &VolumeServer{fileSizeLimitBytes: 1 << 20, guard: security.NewGuard(nil, "", 0, "", 0, "", "")}
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	require.NoError(t, vs.store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	return vs
}

func TestUploadIntakeRefusesAnUploadThatWaitedIntoMemoryPressure(t *testing.T) {
	vid := needle.VolumeId(849300301)
	vs := newIntakeTestVolumeServer(t, vid)
	in, tickets := fullIntake(t)
	vs.uploadIntakes = map[needle.VolumeId]*uploadIntake{vid: in}

	resp := httptest.NewRecorder()
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		req := httptest.NewRequest(http.MethodPost, "/"+needle.NewFileId(vid, 1, 0x1234).String(), strings.NewReader("body"))
		req.Header.Set("Expect", "100-continue")
		vs.PostHandler(resp, req)
	}()
	waitForWaiters(t, in, 1)
	underMemoryPressure(t)
	for _, tk := range tickets {
		tk.done()
	}
	<-handled
	require.Equal(t, http.StatusServiceUnavailable, resp.Code, resp.Body.String())
	in.mu.Lock()
	defer in.mu.Unlock()
	require.Zero(t, in.admitted)
}

func TestUploadIntakeDropsTheIntakesOfVolumesGone(t *testing.T) {
	vid := needle.VolumeId(849300302)
	vs := newIntakeTestVolumeServer(t, vid)
	busy, tickets := fullIntake(t)
	entering := newUploadIntake()
	vs.uploadIntakes = map[needle.VolumeId]*uploadIntake{1: newUploadIntake(), 2: busy, 4: entering}
	require.Same(t, entering, vs.lookUpUploadIntake(4, vs.store.HasVolume))
	r := httptest.NewRequest(http.MethodPost, "/"+needle.NewFileId(vid, 1, 0x1234).String(), nil)
	r.Header.Set("Expect", "100-continue")
	vs.enterUploadIntake(context.Background(), r, vid).done()

	var held []needle.VolumeId
	for k := range vs.uploadIntakes {
		held = append(held, k)
	}
	require.ElementsMatch(t, []needle.VolumeId{2, 4, vid}, held)
	entering.entering.Add(-1)
	for _, tk := range tickets {
		tk.done()
	}
}

// A volume check that waits, as on a disk whose volume is being closed, holds
// up only the upload that asked it, not the intakes of other volumes.
func TestUploadIntakeLookUpDoesNotWaitForAnotherVolumesCheck(t *testing.T) {
	vs := &VolumeServer{uploadIntakes: map[needle.VolumeId]*uploadIntake{1: newUploadIntake()}}
	checking, release := make(chan struct{}), make(chan struct{})
	pruned := make(chan *uploadIntake)
	go func() {
		pruned <- vs.lookUpUploadIntake(2, func(needle.VolumeId) bool {
			close(checking)
			<-release
			return false
		})
	}()
	<-checking

	looked := make(chan *uploadIntake, 1)
	go func() { looked <- vs.lookUpUploadIntake(1, func(needle.VolumeId) bool { return true }) }()
	select {
	case in := <-looked:
		in.entering.Add(-1)
	case <-time.After(5 * time.Second):
		t.Fatal("looking up a volume's intake waited for another volume's check")
	}
	close(release)
	(<-pruned).entering.Add(-1)

	vs.uploadIntakesLock.Lock()
	defer vs.uploadIntakesLock.Unlock()
	require.NotContains(t, vs.uploadIntakes, needle.VolumeId(1))
	require.Contains(t, vs.uploadIntakes, needle.VolumeId(2))
}
