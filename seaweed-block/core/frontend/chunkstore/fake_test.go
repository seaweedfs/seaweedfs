package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

// fakeFiler is an in-memory filer with the same precondition semantics as
// seaweed-mono's UpdateEntry (validateUpdateEntryPreconditions) and
// CreateEntry(o_excl). It records every entry ever written so tests can
// check that no HEAD or snapshot entry carries chunks.
type fakeFiler struct {
	mu      sync.Mutex
	entries map[string]*filerpb.Entry
	written []*filerpb.Entry

	// failUpdate, if set, is called before an UpdateEntry is applied; a
	// non-nil return fails the call and the update is NOT applied.
	failUpdate func(p string) error
	// failUpdateAfterApply, if set, is called after an UpdateEntry was
	// applied; a non-nil return is reported to the caller (ambiguous error).
	failUpdateAfterApply func(p string) error
	// sentUpdate, if set, sees every UpdateEntry as sent (before failUpdate
	// and the precondition), under the lock; a non-nil return fails the call
	// and the update is NOT applied (a dropped send).
	sentUpdate func(p string, e *filerpb.Entry) error
	// holdUpdate, if set (under holdMu), runs for every UpdateEntry BEFORE
	// the filer's lock is taken: it may block (a send held in flight)
	// while other calls of the filer go on.
	holdMu     sync.Mutex
	holdUpdate func(p string, e *filerpb.Entry)
	updates    int
	deletes    int
	// failDelete, if set, is called before a DeleteEntry is applied; a
	// non-nil return fails the call and the entry is NOT deleted.
	failDelete func(p string) error
	// failLookup, if set, is called before a LookupEntry reads p; a non-nil
	// return is the lookup's error (a read or transport failure).
	failLookup func(p string) error
	// beforeCreate, if set, runs under the lock just before an entry is
	// created (it may read f.entries but must not call f's methods).
	beforeCreate func(p string)
	// failCreate, if set, is called before a create is applied; a non-nil
	// return fails the call and the entry is NOT created (an ambiguous
	// transport error from the caller's view).
	failCreate func(p string) error
	// failCreateAfterApply, if set, is called after a create was applied; a
	// non-nil return is reported to the caller (applied, response lost).
	failCreateAfterApply func(p string) error
	// deferCreate, if set and true for a create, makes the server retain
	// it (not applied yet) and return an error; releaseDeferredCreates
	// applies retained creates later, each only if its name is still free
	// (exclusive create, evaluated when the server finally runs it). It
	// runs under the lock and may read or change f.entries (e is the
	// caller's entry: read it, do not keep it).
	deferCreate func(p string, e *filerpb.Entry) bool
	stallCreate func(p string) bool
	// afterLookup, if set, runs under the lock after a lookup of p has read
	// its result: a change it makes is seen by the next read only.
	afterLookup func(p string)
	// slowLookup, if set, gives a lookup of p a latency, outside the lock
	// (lookups overlap) and bounded by ctx, as a remote filer's.
	slowLookup      func(p string) time.Duration
	deferredCreates []deferredCreate
	// ignoreChunkCondition makes UpdateEntryIfChunks ignore its condition,
	// as a filer that predates IF_CHUNKS_EQUAL drops the unknown field.
	ignoreChunkCondition bool
}

func newFakeFiler() *fakeFiler { return &fakeFiler{entries: map[string]*filerpb.Entry{}} }

func (f *fakeFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	p := path.Join(dir, name)
	if slow := f.slowLookup; slow != nil {
		if d := slow(p); d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failLookup != nil {
		if err := f.failLookup(p); err != nil {
			return nil, err
		}
	}
	e, ok := f.entries[p]
	var out *filerpb.Entry
	if ok {
		out = proto.Clone(e).(*filerpb.Entry)
	}
	if hook := f.afterLookup; hook != nil {
		hook(p)
	}
	if !ok {
		return nil, ErrNotFound
	}
	return out, nil
}

func (f *fakeFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	// stallCreate, if set and true for a path, makes the create hang until
	// its context ends (a filer that never answers); set it before use.
	if stall := f.stallCreate; stall != nil && stall(path.Join(dir, e.Name)) {
		<-ctx.Done()
		return ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p := path.Join(dir, e.Name)
	if _, ok := f.entries[p]; ok && oExcl {
		return fmt.Errorf("%w: %s", ErrExists, p)
	}
	if f.beforeCreate != nil {
		f.beforeCreate(p)
	}
	if f.failCreate != nil {
		if err := f.failCreate(p); err != nil {
			return err
		}
	}
	if f.deferCreate != nil && f.deferCreate(p, e) {
		f.deferredCreates = append(f.deferredCreates, deferredCreate{p: p, e: proto.Clone(e).(*filerpb.Entry)})
		return errors.New("fake: create retained by the server")
	}
	c := proto.Clone(e).(*filerpb.Entry)
	f.entries[p] = c
	f.written = append(f.written, proto.Clone(e).(*filerpb.Entry))
	if f.failCreateAfterApply != nil {
		if err := f.failCreateAfterApply(p); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeFiler) UpdateEntry(_ context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	return f.updateEntry(dir, e, expected, nil)
}

// UpdateEntryIfChunks evaluates IF_CHUNKS_EQUAL as the filer does (stored
// chunk fids equal fids as a multiset), unless ignoreChunkCondition.
func (f *fakeFiler) UpdateEntryIfChunks(_ context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	if fids == nil {
		fids = []string{}
	}
	return f.updateEntry(dir, e, expected, fids)
}

func (f *fakeFiler) updateEntry(dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	f.holdMu.Lock()
	hold := f.holdUpdate
	f.holdMu.Unlock()
	if hold != nil {
		hold(path.Join(dir, e.Name), e)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p := path.Join(dir, e.Name)
	if f.sentUpdate != nil {
		if err := f.sentUpdate(p, e); err != nil {
			return err
		}
	}
	if f.failUpdate != nil {
		if err := f.failUpdate(p); err != nil {
			return err
		}
	}
	cur, ok := f.entries[p]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, p)
	}
	for k, want := range expected {
		got, has := cur.Extended[k]
		if has && !bytes.Equal(got, want) || !has && len(want) > 0 {
			return fmt.Errorf("%w: extended %q changed", ErrPrecondition, k)
		}
	}
	if fids != nil && !f.ignoreChunkCondition && !fidsEqual(entryFids(cur), fids) {
		return fmt.Errorf("%w: chunks of %s changed", ErrPrecondition, p)
	}
	f.entries[p] = proto.Clone(e).(*filerpb.Entry)
	f.written = append(f.written, proto.Clone(e).(*filerpb.Entry))
	f.updates++
	if f.failUpdateAfterApply != nil {
		if err := f.failUpdateAfterApply(p); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeFiler) ListEntries(_ context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// As a filer does, a directory that holds entries lists as a child of
	// its parent even when no entry was created for it.
	seen := map[string]bool{}
	var names []string
	for p := range f.entries {
		n := childOf(path.Clean(dir), p)
		if n == "" || seen[n] {
			continue
		}
		seen[n] = true
		if strings.HasPrefix(n, prefix) && n > startAfter {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	if limit > 0 && len(names) > int(limit) {
		names = names[:limit]
	}
	out := make([]*filerpb.Entry, 0, len(names))
	for _, n := range names {
		if e, ok := f.entries[path.Join(dir, n)]; ok {
			out = append(out, proto.Clone(e).(*filerpb.Entry))
		} else {
			out = append(out, &filerpb.Entry{Name: n, IsDirectory: true})
		}
	}
	return out, nil
}

func (f *fakeFiler) DeleteEntry(_ context.Context, dir, name string, expected map[string][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := path.Join(dir, name)
	if f.failDelete != nil {
		if err := f.failDelete(p); err != nil {
			return err
		}
	}
	cur, ok := f.entries[p]
	if len(expected) > 0 {
		if !ok {
			return fmt.Errorf("%w: %s not found", ErrPrecondition, p)
		}
		for k, want := range expected {
			got, has := cur.Extended[k]
			if has && !bytes.Equal(got, want) || !has && len(want) > 0 {
				return fmt.Errorf("%w: extended %q changed", ErrPrecondition, k)
			}
		}
	}
	delete(f.entries, p)
	f.deletes++
	return nil
}

type deferredCreate struct {
	p string
	e *filerpb.Entry
}

// releaseDeferredCreates lets the server finish retained creates; it returns
// how many applied (a name that is taken by then is not overwritten).
func (f *fakeFiler) releaseDeferredCreates() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	applied := 0
	for _, d := range f.deferredCreates {
		if _, taken := f.entries[d.p]; taken {
			continue
		}
		f.entries[d.p] = d.e
		f.written = append(f.written, proto.Clone(d.e).(*filerpb.Entry))
		applied++
	}
	f.deferredCreates = nil
	return applied
}

// releaseOneDeferredCreate lets the server finish the oldest retained create
// only (applied unless its name is taken by then); false when none is left.
func (f *fakeFiler) releaseOneDeferredCreate() (applied, any bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.deferredCreates) == 0 {
		return false, false
	}
	d := f.deferredCreates[0]
	f.deferredCreates = f.deferredCreates[1:]
	if _, taken := f.entries[d.p]; taken {
		return false, true
	}
	f.entries[d.p] = d.e
	f.written = append(f.written, proto.Clone(d.e).(*filerpb.Entry))
	return true, true
}

// bumpExtended mutates a stored entry's extended key, as another writer would.
func (f *fakeFiler) bumpExtended(p, key, val string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[p].Extended[key] = []byte(val)
}

func (f *fakeFiler) allWritten() []*filerpb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*filerpb.Entry(nil), f.written...)
}

// fakeBlobs is an in-memory needle store.
type fakeBlobs struct {
	mu      sync.Mutex
	data    map[string][]byte
	next    int
	puts    int
	gets    int
	failPut func(n int) error
}

func newFakeBlobs() *fakeBlobs { return &fakeBlobs{data: map[string][]byte{}} }

func (b *fakeBlobs) HeadBlob(_ context.Context, fid string) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d, ok := b.data[fid]
	if !ok {
		return 0, ErrBlobNotFound
	}
	return uint64(len(d)), nil
}

func (b *fakeBlobs) Put(_ context.Context, d []byte) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.puts++
	if b.failPut != nil {
		if err := b.failPut(b.puts); err != nil {
			return "", err
		}
	}
	b.next++
	fid := fmt.Sprintf("3,%08x", b.next)
	b.data[fid] = append([]byte(nil), d...)
	return fid, nil
}

func (b *fakeBlobs) Get(_ context.Context, fid string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gets++
	d, ok := b.data[fid]
	if !ok {
		return nil, fmt.Errorf("fake: no such fid %s: %w", fid, ErrBlobNotFound)
	}
	return append([]byte(nil), d...), nil
}

func (b *fakeBlobs) counts() (puts, gets, stored int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.puts, b.gets, len(b.data)
}

// childOf returns the child of dir on the way to p ("" when p is not under
// dir): p's own name when p is directly in dir, else the directory between.
func childOf(dir, p string) string {
	rest, ok := strings.CutPrefix(p, strings.TrimSuffix(dir, "/")+"/")
	if !ok || rest == "" {
		return ""
	}
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		return rest[:i]
	}
	return rest
}
