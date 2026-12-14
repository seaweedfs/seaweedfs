package csi

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// volumeOpLocks serialises the node operations that read a volume's staged
// state and then change its paths or that state: NodeStageVolume,
// NodeUnstageVolume and the mounted NVMe reconnect loop. Each holds the
// volume's lock from its read through connect, prune and the staged-state
// write, so no Unstage + Stage lands between another operation's check and
// its act. Kubelet serialises its own calls per volume, but not against the
// plugin's background loop.
type volumeOpLocks struct {
	mu    sync.Mutex
	locks map[string]chan struct{}
}

// lock takes volumeID's lock, or gives up when ctx ends. The returned
// function releases it.
func (l *volumeOpLocks) lock(ctx context.Context, volumeID string) (func(), error) {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[string]chan struct{})
	}
	ch, ok := l.locks[volumeID]
	if !ok {
		ch = make(chan struct{}, 1)
		l.locks[volumeID] = ch
	}
	l.mu.Unlock()
	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, status.Errorf(codes.Aborted, "volume %s: another node operation is in progress: %v", volumeID, ctx.Err())
	}
}
