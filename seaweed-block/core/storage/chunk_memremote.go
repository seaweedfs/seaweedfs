package storage

// MemChunkRemote is an in-memory chunkRemote for development, demos and
// provider tests: immutable keys (a key that ever existed is never
// rewritten), SHA-256-checked chunk refs, the {gen, epoch} HEAD CAS, and
// monotonic ownership (a proposal never lowers the epoch).
// It has no fault injection; the contract tests use their own fake.

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
)

type MemChunkRemote struct {
	mu   sync.Mutex
	objs map[string][]byte
	ever map[string]bool
	head chunkHead
	puts int
	// session is the open cut session ("" = none); sessions counts every
	// Begin that opened one, aborts every Abort that ended one.
	session          string
	sessions, aborts int
	// writeV11: its layer set the v1.1 HEAD format; headV11: a CAS made
	// under it installed a version-1 HEAD (one way, as a real HEAD).
	writeV11, headV11 bool
}

// SetHeadFormat is ChunkHeadFormatter: the HEAD format its CASes write.
func (m *MemChunkRemote) SetHeadFormat(v11 bool, _ uint8) bool {
	m.mu.Lock()
	m.writeV11 = v11
	m.mu.Unlock()
	return true
}

// HeadV11 is ChunkHeadFormatter: whether its HEAD is version 1.
func (m *MemChunkRemote) HeadV11() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.headV11
}

func NewMemChunkRemote() *MemChunkRemote {
	return &MemChunkRemote{objs: map[string][]byte{}, ever: map[string]bool{}}
}

// Begin opens the cut's session, or replays the open one.
func (m *MemChunkRemote) Begin(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.session == "" {
		m.sessions++
		m.session = fmt.Sprintf("s%d", m.sessions)
	}
	return m.session, nil
}

// Abort ends the open session without a commit.
func (m *MemChunkRemote) Abort() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.session != "" {
		m.aborts++
		m.session = ""
	}
}

// OpenSession is the open session ("" = none), for tests.
func (m *MemChunkRemote) OpenSession() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.session
}

func (m *MemChunkRemote) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validChunkKey(key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ever[key] {
		return errChunkKeyExists
	}
	m.objs[key] = append([]byte(nil), data...)
	m.ever[key] = true
	m.puts++
	return nil
}

func (m *MemChunkRemote) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return nil, fmt.Errorf("storage: mem remote: no key %q", key)
	}
	return append([]byte(nil), b...), nil
}

func (m *MemChunkRemote) GetHead(ctx context.Context) (chunkHead, error) {
	if err := ctx.Err(); err != nil {
		return chunkHead{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return copyHead(m.head), nil
}

func (m *MemChunkRemote) CASHead(ctx context.Context, expected chunkHeadVersion, next chunkHead) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if expected.Gen != m.head.Gen || expected.Epoch != m.head.Epoch {
		return 0, errChunkHeadPrecondition
	}
	// Ownership only moves forward: a proposal never lowers the epoch, and
	// the image never moves to an earlier LSN.
	if next.Epoch < m.head.Epoch || next.RemoteLSN < m.head.RemoteLSN {
		return 0, errChunkHeadPrecondition
	}
	for idx, ref := range next.Chunks {
		b, ok := m.objs[ref.Key]
		if !ok || sha256.Sum256(b) != ref.SHA256 {
			return 0, fmt.Errorf("storage: mem remote: HEAD chunk %d ref %q is not stored with that hash", idx, ref.Key)
		}
	}
	installed := copyHead(next)
	installed.Gen = m.head.Gen + 1
	m.head = installed
	if m.writeV11 {
		m.headV11 = true
	}
	m.session = "" // the commit ends the cut's session
	return installed.Gen, nil
}

func (m *MemChunkRemote) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objs, key)
	return nil
}

// Puts reports how many chunks were stored (for tests and demos).
func (m *MemChunkRemote) Puts() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.puts
}

var _ chunkRemote = (*MemChunkRemote)(nil)

// CASHeadDelta is CASHead of HEAD's chunk map with changes applied (nil:
// the index reads as zeros). The memory remote keeps a flat map, so this is
// a convenience, not a cost bound. The map is built from the HEAD read here;
// CASHead's own generation check refuses it if HEAD moved since.
func (m *MemChunkRemote) CASHeadDelta(ctx context.Context, expected chunkHeadVersion, next chunkHead, changes map[uint64]*chunkRef) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	next.Chunks = ApplyChunkChanges(m.head.Chunks, changes)
	m.mu.Unlock()
	return m.CASHead(ctx, expected, next)
}

// ApplyChunkChanges returns base with changes applied: a changed index set
// to its new reference, or removed where the change is nil (zeros). base is
// not modified.
func ApplyChunkChanges(base map[uint64]chunkRef, changes map[uint64]*chunkRef) map[uint64]chunkRef {
	out := make(map[uint64]chunkRef, len(base)+len(changes))
	for i, r := range base {
		out[i] = r
	}
	for i, r := range changes {
		if r == nil {
			delete(out, i)
		} else {
			out[i] = *r
		}
	}
	return out
}
