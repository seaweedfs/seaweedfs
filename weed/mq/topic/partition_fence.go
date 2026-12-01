package topic

import (
	"sync"
	"sync/atomic"
)

// PartitionFenceName is the partition directory entry naming the one broker allowed to write it.
const PartitionFenceName = ".fence"

// PartitionFence is the fence this broker stored; every write requires its current token.
type PartitionFence struct {
	Path  string
	Epoch int64
	mu    sync.Mutex
	token string
	lost  atomic.Bool
}

func NewPartitionFence(path string, epoch int64, token string) *PartitionFence {
	return &PartitionFence{Path: path, Epoch: epoch, token: token}
}

func PartitionFencePath(t Topic, p Partition) string {
	return PartitionDir(t, p) + "/" + PartitionFenceName
}

// Token is the etag of the fence entry as this broker last wrote it.
func (f *PartitionFence) Token() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.token
}

// Hold replaces the token after this broker rewrote the fence.
func (f *PartitionFence) Hold(token string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.token = token
}

// MarkLost records that another broker has taken the fence.
func (f *PartitionFence) MarkLost() {
	f.lost.Store(true)
}

func (f *PartitionFence) IsLost() bool {
	return f.lost.Load()
}
