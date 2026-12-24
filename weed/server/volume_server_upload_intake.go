package weed_server

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// An upload that sent Expect: 100-continue keeps its body on the client until
// the handler reads it. The intake gate reads a volume's bodies only as fast
// as its writes take them, so a body that would sit in memory waiting for the
// volume's append lock waits on the client instead.
//
// The window is how many bodies of a volume may be read or written at once.
// It shrinks when a body waited more than twice as long for its write as it
// took to arrive, as over loopback, where reading it later would have cost
// nothing. It grows
// when a write finishes with nothing left to write while uploads wait, as on a
// link slower than the disk. Uploads are let in in arrival order, and none
// waits longer than uploadIntakeMaxWait.
const (
	uploadIntakeMaxWait   = time.Second
	uploadIntakeMinWindow = 2
	uploadIntakeMaxWindow = 64
)

type uploadIntake struct {
	mu       sync.Mutex
	window   int
	admitted int
	writing  int
	waiters  []chan struct{}
	entering atomic.Int32
}

type uploadIntakeTicket struct {
	intake     *uploadIntake
	admittedAt time.Time
	readAt     time.Time
}

// enterUploadIntake waits for the volume's intake gate when the client waits
// for 100 Continue and the write stays on this server, and returns the ticket
// to report the body read and the write done; nil means no gate applies.
func (vs *VolumeServer) enterUploadIntake(ctx context.Context, r *http.Request, vid needle.VolumeId) *uploadIntakeTicket {
	// An upload limit already bounds the bodies held, and a body waiting here
	// would keep its share of the limit from other uploads.
	if !strings.EqualFold(r.Header.Get("Expect"), "100-continue") || vs.concurrentUploadLimit > 0 {
		return nil
	}
	v := vs.store.GetVolume(vid)
	if v == nil {
		return nil
	}
	// A primary that forwards to replicas writes for as long as its slowest
	// replica takes, which says nothing about its own append.
	if r.FormValue("type") != "replicate" && (v.ReplicaPlacement == nil || v.ReplicaPlacement.HasReplication()) {
		return nil
	}
	in := vs.lookUpUploadIntake(vid, vs.store.HasVolume)
	defer in.entering.Add(-1)
	return in.enter(ctx, uploadIntakeMaxWait)
}

// lookUpUploadIntake counts the caller as entering the volume's intake, so a
// prune does not drop it before the caller is let in. As a volume gets its
// first gated upload, the idle intakes of volumes held reports gone are
// dropped, so the intakes stay as many as the volumes held. held is asked
// without uploadIntakesLock: a volume being closed or deleted holds its disk.
func (vs *VolumeServer) lookUpUploadIntake(vid needle.VolumeId, held func(needle.VolumeId) bool) *uploadIntake {
	vs.uploadIntakesLock.Lock()
	in, ok := vs.uploadIntakes[vid]
	var others []needle.VolumeId
	if !ok {
		for v := range vs.uploadIntakes {
			others = append(others, v)
		}
		if vs.uploadIntakes == nil {
			vs.uploadIntakes = make(map[needle.VolumeId]*uploadIntake)
		}
		in = newUploadIntake()
		vs.uploadIntakes[vid] = in
	}
	in.entering.Add(1)
	vs.uploadIntakesLock.Unlock()

	var gone []needle.VolumeId
	for _, v := range others {
		if !held(v) {
			gone = append(gone, v)
		}
	}
	if len(gone) > 0 {
		vs.uploadIntakesLock.Lock()
		for _, v := range gone {
			if other, ok := vs.uploadIntakes[v]; ok && other.idle() {
				delete(vs.uploadIntakes, v)
			}
		}
		vs.uploadIntakesLock.Unlock()
	}
	return in
}

func (in *uploadIntake) idle() bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.admitted == 0 && len(in.waiters) == 0 && in.entering.Load() == 0
}

func newUploadIntake() *uploadIntake {
	return &uploadIntake{window: uploadIntakeMinWindow}
}

func (in *uploadIntake) enter(ctx context.Context, maxWait time.Duration) *uploadIntakeTicket {
	in.mu.Lock()
	if in.admitted < in.window && len(in.waiters) == 0 {
		in.admitted++
		in.mu.Unlock()
		return &uploadIntakeTicket{intake: in, admittedAt: time.Now()}
	}
	admit := make(chan struct{})
	in.waiters = append(in.waiters, admit)
	in.mu.Unlock()

	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	select {
	case <-admit:
	case <-timer.C:
		in.stopWaiting(admit)
	case <-ctx.Done():
		in.stopWaiting(admit)
	}
	return &uploadIntakeTicket{intake: in, admittedAt: time.Now()}
}

// stopWaiting lets a waiter in past the window, unless it was let in already.
func (in *uploadIntake) stopWaiting(admit chan struct{}) {
	in.mu.Lock()
	defer in.mu.Unlock()
	for i, w := range in.waiters {
		if w == admit {
			in.waiters = append(in.waiters[:i], in.waiters[i+1:]...)
			in.admitted++
			return
		}
	}
}

func (in *uploadIntake) admitWaiters() {
	for in.admitted < in.window && len(in.waiters) > 0 {
		close(in.waiters[0])
		in.waiters = in.waiters[1:]
		in.admitted++
	}
}

// bodyRead marks the body read and the write starting.
func (t *uploadIntakeTicket) bodyRead() {
	if t == nil || !t.readAt.IsZero() {
		return
	}
	in := t.intake
	in.mu.Lock()
	defer in.mu.Unlock()
	t.readAt = time.Now()
	in.writing++
}

func (t *uploadIntakeTicket) done() {
	if t == nil {
		return
	}
	in := t.intake
	in.mu.Lock()
	defer in.mu.Unlock()
	if !t.readAt.IsZero() {
		in.writing--
		if time.Since(t.readAt) > 2*t.readAt.Sub(t.admittedAt) {
			if in.window > uploadIntakeMinWindow {
				in.window--
			}
		} else if in.writing == 0 && len(in.waiters) > 0 && in.window < uploadIntakeMaxWindow {
			in.window++
		}
	}
	in.admitted--
	in.admitWaiters()
}
