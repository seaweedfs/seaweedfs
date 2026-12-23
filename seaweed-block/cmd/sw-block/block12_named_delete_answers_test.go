package main

import (
	"context"
	"errors"
	"path"
	"regexp"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// What named-delete ANSWERS, kept apart. Three successes (exit 0):
// DELETED (its own mark, sweep and Deleted write), FINISHED (it found
// Deleting; it swept and wrote Deleted), ALREADY_DELETED (it found Deleted;
// it wrote nothing and swept again). Three failures: a definite refusal
// (final, nothing swept), an unknown mark (repeat with the same version), a
// conflict after the sweep (never "nothing deleted"). The answer of a success
// is the Deleted record of the command's own write, never a later read of
// the name.

// recordHookStore is the command's store; it runs before the nth record
// write of the command and may replace that write's reply. What a hook does
// on the store below is not counted.
type recordHookStore struct {
	*memChunkStore
	seen   int
	before map[int]func()
	after  map[int]func(error) error
	// reads counts the command's reads of the record; beforeRead runs before
	// the nth of them.
	reads      int
	beforeRead map[int]func()
}

func (s *recordHookStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if path.Base(dir) == layout.NamedRecordDir {
		s.reads++
		if b := s.beforeRead[s.reads]; b != nil {
			b()
		}
	}
	return s.memChunkStore.LookupEntry(ctx, dir, name)
}

func (s *recordHookStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if path.Base(dir) != layout.NamedRecordDir {
		return s.memChunkStore.UpdateEntry(ctx, dir, e, expected)
	}
	s.seen++
	n := s.seen
	if b := s.before[n]; b != nil {
		b()
	}
	err := s.memChunkStore.UpdateEntry(ctx, dir, e, expected)
	if a := s.after[n]; a != nil {
		err = a(err)
	}
	return err
}

type noOldLease struct{}

func (noOldLease) OldLeaseEnded(context.Context, uint64) error { return nil }

type namedDeleteCase struct {
	hook   *recordHookStore
	other  *chunkstore.BCatalog // another call, another process: on the store below the hook
	ref    chunkstore.VolumeRef
	at     layout.At
	id     string
	master string
	own    string // ids/<id>
}

// newNamedDeleteCase creates "n" by the command and puts three objects under
// its id; the delete under test goes through the hook.
func newNamedDeleteCase(t *testing.T) *namedDeleteCase {
	t.Helper()
	base := newMemChunkStore()
	useMemChunkStore(t, base)
	master, _ := countMaster(t)
	code, a, out := namedCmd(t, master, "named-create", "--name", "n", "--size-bytes", "268435456")
	if code != 0 {
		t.Fatalf("create: %d %s", code, out)
	}
	c := &namedDeleteCase{hook: &recordHookStore{memChunkStore: base, before: map[int]func(){}, after: map[int]func(error) error{}}, id: a.ID, master: master}
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return c.hook, func() error { return nil }, nil
	}
	var err error
	if c.other, err = chunkstore.NewBCatalog(base, base, defaultChunkPathCLI); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if c.ref, _, err = c.other.OpenNamed(ctx, "n"); err != nil {
		t.Fatal(err)
	}
	c.at = layout.At{VolumeID: c.ref.ID, Gen: a.Gen}
	c.own = path.Join(defaultChunkPathCLI, layout.NamedObjectsDir, a.ID)
	for _, rel := range []string{"pool/0/a", "pool/1/b", "seg/s"} {
		if err := base.CreateEntry(ctx, path.Join(c.own, path.Dir(rel)), &filerpb.Entry{Name: path.Base(rel), Content: []byte("x")}, true); err != nil {
			t.Fatalf("plant %s: %v", rel, err)
		}
	}
	return c
}

// objects counts the files under ids/<id>.
func (c *namedDeleteCase) objects(t *testing.T) int {
	t.Helper()
	var walk func(dir string) int
	walk = func(dir string) int {
		es, err := c.hook.ListEntries(context.Background(), dir, "", "", 1000)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, e := range es {
			if e.GetIsDirectory() {
				n += walk(path.Join(dir, e.Name))
			} else {
				n++
			}
		}
		return n
	}
	return walk(c.own)
}

func (c *namedDeleteCase) delete(t *testing.T) (int, namedVolumeAnswer, string) {
	t.Helper()
	return namedCmd(t, c.master, "named-delete", "--name", "n", "--at", c.id+",1")
}

func TestNamedDeleteAnswers_AClaimWinsBetweenTheReadAndTheMark(t *testing.T) {
	c := newNamedDeleteCase(t)
	c.hook.before[1] = func() {
		s, err := c.other.Store(c.ref)
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := layout.RunClaim(context.Background(), s, noOldLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}); err != nil {
			t.Errorf("the claim: %v", err)
		}
	}
	code, _, out := c.delete(t)
	if code == 0 {
		t.Fatalf("a delete whose mark lost to a claim succeeded: %s", out)
	}
	e := chunkErrorOut(t, out)
	for _, want := range []string{"refused", "nothing deleted", "nothing swept", "id " + c.id, "state live"} {
		if !strings.Contains(e.Message, want) {
			t.Errorf("the refusal lacks %q: %s", want, e.Message)
		}
	}
	if e.Retryable || strings.Contains(e.Message, "unknown") || strings.Contains(e.Message, "repeat") {
		t.Errorf("a definite refusal of the mark must be final: retryable %t: %s", e.Retryable, e.Message)
	}
	if n := c.objects(t); n != 3 {
		t.Fatalf("after the refusal %d objects are left of 3: the sweep ran", n)
	}
}

func TestNamedDeleteAnswers_ALostMarkReplyIsUnknownAndTheRepeatFinishes(t *testing.T) {
	c := newNamedDeleteCase(t)
	c.hook.after[1] = func(error) error { return errors.New("the reply was lost") } // the write landed
	code, _, out := c.delete(t)
	if code == 0 {
		t.Fatalf("a delete whose mark's reply was lost succeeded: %s", out)
	}
	e := chunkErrorOut(t, out)
	for _, want := range []string{"unknown", "nothing was swept by this call", "--at " + c.id + ",1"} {
		if !strings.Contains(e.Message, want) {
			t.Errorf("the unknown answer lacks %q: %s", want, e.Message)
		}
	}
	if strings.Contains(e.Message, "refused") || strings.Contains(e.Message, "nothing deleted") {
		t.Errorf("an unknown mark is not a refusal: %s", e.Message)
	}
	if n := c.objects(t); n != 3 {
		t.Fatalf("after the unknown mark %d objects are left of 3: the sweep ran", n)
	}
	delete(c.hook.after, 1)
	code, a, out := c.delete(t) // the same version; it cannot know the mark as its own
	if code != 0 || a.Outcome != "FINISHED" || a.Matched != "id only" || a.ID != c.id || a.State != layout.StateDeleted || a.Gen != 3 || len(a.Removed) != 3 {
		t.Fatalf("the repeat: %d %s; want FINISHED, matched by id only, (id, 3) deleted, three removed", code, out)
	}
	if !strings.Contains(a.Note, "the mark was not this call's") || c.objects(t) != 0 {
		t.Fatalf("the repeat's note %q, %d objects left", a.Note, c.objects(t))
	}
}

// Today the only writer of a Deleting record is the delete itself, so a
// conflict after the sweep is another call of the SAME delete.
func TestNamedDeleteAnswers_AnotherCallFinishesAfterThisCallSwept(t *testing.T) {
	c := newNamedDeleteCase(t)
	c.hook.before[2] = func() { // this call's Deleted write is about to be sent
		if _, err := c.other.DeleteNamedVolume(context.Background(), c.ref, c.at); err != nil {
			t.Errorf("the other call: %v", err)
		}
	}
	code, _, out := c.delete(t)
	if code == 0 {
		t.Fatalf("a delete whose Deleted write was refused succeeded: %s", out)
	}
	e := chunkErrorOut(t, out)
	for _, want := range []string{"swept 3", "another call of the same delete", "id " + c.id, "state deleted"} {
		if !strings.Contains(e.Message, want) {
			t.Errorf("the answer lacks %q: %s", want, e.Message)
		}
	}
	if strings.Contains(e.Message, "nothing deleted") || strings.Contains(e.Message, "nothing swept") {
		t.Errorf("a conflict after the sweep said nothing was deleted: %s", e.Message)
	}
	code, a, out := c.delete(t)
	if code != 0 || a.Outcome != "ALREADY_DELETED" || a.Matched != "id only" || a.ID != c.id || a.Gen != 3 || len(a.Removed) != 0 || !strings.Contains(a.Note, "nothing written by this call") {
		t.Fatalf("the repeat: %d %s; want ALREADY_DELETED, matched by id only, nothing written", code, out)
	}
}

// The name is reused between the accepted Deleted
// write and the answer. The answer is the command's own write: the old id
// with ITS generation and state, nothing of the replacement.
func TestNamedDeleteAnswers_TheAnswerIsItsOwnWriteNotALaterReadOfTheName(t *testing.T) {
	c := newNamedDeleteCase(t)
	ctx := context.Background()
	_, born, err := c.other.OpenNamed(ctx, "n")
	if err != nil {
		t.Fatal(err)
	}
	g, _ := born.Birth()
	bigger := g
	bigger.SizeBytes *= 2
	var replacement string
	c.hook.after[2] = func(err error) error { // the Deleted write was accepted; the name is reused at once
		if derr := c.hook.memChunkStore.DeleteEntry(ctx, path.Join(defaultChunkPathCLI, layout.NamedRecordDir), "n", nil); derr != nil {
			t.Errorf("drop the deleted record: %v", derr)
		}
		res, cerr := c.other.CreateNamed(ctx, "n", bigger)
		if cerr != nil {
			t.Errorf("the replacement: %v", cerr)
		}
		replacement = res.Ref.ID.String()
		return err
	}
	code, a, out := c.delete(t)
	if code != 0 {
		t.Fatalf("delete: %d %s", code, out)
	}
	if replacement == "" || replacement == c.id {
		t.Fatalf("the name was not reused in this test (replacement %q)", replacement)
	}
	if a.Outcome != "DELETED" || a.Matched != "id and generation" || a.ID != c.id || a.Gen != 3 || a.State != layout.StateDeleted || a.SizeBytes != g.SizeBytes || len(a.Removed) != 3 {
		t.Fatalf("the answer %s; want DELETED of (%s, 3), deleted, size %d: its own write, nothing of the replacement (%s, 1, detached, size %d)", out, c.id, g.SizeBytes, replacement, bigger.SizeBytes)
	}
}

// A note must not state a generation or a
// state this call did not act on. Another call B is interposed before EACH of
// the command's reads of the record, once marking only and once deleting
// whole: A first reads Detached at 1, B marks at 2 before A reads again, A
// finishes at 3. Whatever A answers, its tuple is the Deleted record (id, 3)
// and its note names no generation at all.
func TestNamedDeleteAnswers_NoFalseStateOrGenerationWhenAnotherCallIsInterposed(t *testing.T) {
	tuple := regexp.MustCompile(`\(\w+, \d+\)|generation \d+|at \d+`)
	for _, whole := range []bool{false, true} {
		for k := 1; ; k++ {
			c := newNamedDeleteCase(t)
			ran := false
			c.hook.beforeRead = map[int]func(){k: func() {
				ran = true
				ctx := context.Background()
				if whole {
					if _, err := c.other.DeleteNamedVolume(ctx, c.ref, c.at); err != nil {
						t.Errorf("B's delete before A's read %d: %v", k, err)
					}
					return
				}
				s, err := c.other.Store(c.ref)
				if err != nil {
					t.Error(err)
					return
				}
				if _, _, err := layout.RunMarkDeletingDetachedAt(ctx, s, c.at); err != nil {
					t.Errorf("B's mark before A's read %d: %v", k, err)
				}
			}}
			code, a, out := c.delete(t)
			if !ran {
				if k < 4 {
					t.Fatalf("the command read the record only %d times: the interposition proves little", k-1)
				}
				break // B was interposed before every read A made
			}
			what := map[bool]string{false: "marks", true: "deletes"}[whole]
			if code != 0 {
				t.Fatalf("B %s before A's read %d: A failed: %s", what, k, out)
			}
			if a.ID != c.id || a.State != layout.StateDeleted || a.Gen != 3 {
				t.Errorf("B %s before A's read %d: A answered (%s, %d) %s; the record is (%s, 3) deleted", what, k, a.ID, a.Gen, a.State, c.id)
			}
			if m := tuple.FindString(a.Note); m != "" {
				t.Errorf("B %s before A's read %d: A's note names %q, a version it may not have acted on: %s", what, k, m, a.Note)
			}
			if a.Outcome == "DELETED" && a.Matched != "id and generation" || a.Outcome != "DELETED" && a.Matched != "id only" {
				t.Errorf("B %s before A's read %d: outcome %s with matched %q", what, k, a.Outcome, a.Matched)
			}
			if n := c.objects(t); n != 0 {
				t.Errorf("B %s before A's read %d: %d objects left", what, k, n)
			}
		}
	}
}
