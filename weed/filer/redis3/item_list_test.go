package redis3

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"
)

// itemListOp runs fn on the directory list of dir with a small batch size, so
// a few names already split it into several nodes, and saves what fn changed.
func itemListOp(t *testing.T, store *UniversalRedis3Store, key string, fn func(nl *ItemList) error) {
	t.Helper()
	ctx := context.Background()
	data, err := store.Client.Get(ctx, key).Result()
	if err != nil && err != redis.Nil {
		t.Fatalf("get %s: %v", key, err)
	}
	nl := LoadItemList([]byte(data), key, store.Client, newSkipListElementStore(key, store.Client), 2)
	if err := fn(nl); err != nil {
		t.Fatalf("item list %s: %v", key, err)
	}
	if nl.HasChanges() {
		if err := store.Client.Set(ctx, key, nl.ToBytes(), 0).Err(); err != nil {
			t.Fatalf("set %s: %v", key, err)
		}
	}
}

func itemListNames(t *testing.T, store *UniversalRedis3Store, key string, startFrom string) string {
	t.Helper()
	var names []string
	itemListOp(t, store, key, func(nl *ItemList) error {
		return nl.ListNames(startFrom, func(name string) bool {
			names = append(names, name)
			return true
		})
	})
	return fmt.Sprint(names)
}

// A full node [a c] splits on b into [a b] and [c]. The upper node has to be
// keyed by c: keyed by b, deleting b found it there and left b listed.
func TestItemListSplitKeysTheUpperNodeByItsSmallestName(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	for _, name := range []string{"a", "c", "b"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}
	itemListOp(t, store, key, func(nl *ItemList) error { return nl.DeleteName("b") })
	if got := itemListNames(t, store, key, ""); got != "[a c]" {
		t.Fatalf("after deleting b: %s, want [a c]", got)
	}
}

// With nodes [a b] and [c], a listing from b starts inside the first node. A
// paged listing resumes from the last name it returned, so it skipped what
// that node held after it.
func TestItemListListsFromInsideAnEarlierNode(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	for _, name := range []string{"a", "b", "c"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}
	if got := itemListNames(t, store, key, "b"); got != "[b c]" {
		t.Fatalf("list from b: %s, want [b c]", got)
	}
	if got := itemListNames(t, store, key, "a0"); got != "[b c]" {
		t.Fatalf("list from a0: %s, want [b c]", got)
	}
}

func TestItemListReportsRangeReadFailure(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	for _, name := range []string{"a", "b", "c"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}
	failing := &failingCommands{name: "zrangebylex"}
	store.Client.AddHook(failing)
	itemListOp(t, store, key, func(nl *ItemList) error {
		// The first scan starts at the head, the second inside a node.
		for _, start := range []string{"", "b"} {
			failing.left.Store(1)
			if err := nl.ListNames(start, func(string) bool { return true }); err == nil {
				t.Errorf("list from %q succeeded after a failed range read", start)
			}
		}
		visited := 0
		err := nl.ListNames("", func(string) bool {
			visited++
			return false
		})
		if err != nil || visited != 1 {
			t.Fatalf("early stop: visited %d, err %v", visited, err)
		}
		return nil
	})
}

func TestItemListContainsName(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	// nodes [b d] and [f]
	for _, name := range []string{"b", "d", "f"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}
	for name, want := range map[string]bool{"a": false, "b": true, "c": false, "d": true, "e": false, "f": true, "g": false} {
		itemListOp(t, store, key, func(nl *ItemList) error {
			got, err := nl.ContainsName(name)
			if err == nil && got != want {
				t.Errorf("ContainsName(%q) = %v, want %v", name, got, want)
			}
			return err
		})
	}
}

// A failed read of the node that would hold a name is an error, not a missing name.
func TestItemListContainsNameFailingARead(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	for _, name := range []string{"b", "d"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}

	failing := &failingCommands{name: "zscore"}
	store.Client.AddHook(failing)
	failing.left.Store(1)
	data, err := store.Client.Get(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	nl := LoadItemList([]byte(data), key, store.Client, newSkipListElementStore(key, store.Client), 2)
	if got, err := nl.ContainsName("d"); err == nil {
		t.Fatalf("ContainsName = %v, nil although reading the node failed", got)
	}
	failing.left.Store(1)
	if err := nl.DeleteName("d"); err == nil {
		t.Fatalf("DeleteName succeeded although reading the node failed")
	}
}

// failingCommands lets the next skip commands of one name through, then fails
// the next left of them before they reach redis.
type failingCommands struct {
	name string
	skip atomic.Int32
	left atomic.Int32
}

func (h *failingCommands) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *failingCommands) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *failingCommands) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == h.name && h.skip.Add(-1) < 0 && h.left.Add(-1) >= 0 {
			err := errors.New("connection reset by peer")
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}

// afterCommand runs fn once, right after the first command of one name on key
// has reached redis.
type afterCommand struct {
	name string
	key  string
	fn   func()
	ran  atomic.Bool
}

func (h *afterCommand) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *afterCommand) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (h *afterCommand) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if args := cmd.Args(); cmd.Name() == h.name && len(args) > 1 && args[1] == h.key && h.ran.CompareAndSwap(false, true) {
			h.fn()
		}
		return err
	}
}

// Deleting the name a node is keyed by reads the node's next smallest name to
// key it by. A failed read must not pass for an emptied node, which is dropped
// with the names it still holds.
func TestItemListDeleteKeepsANodeItFailedToRead(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	for _, name := range []string{"a", "b"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}

	failing := &failingCommands{name: "zrangebylex"}
	store.Client.AddHook(failing)
	failing.left.Store(1)
	data, err := store.Client.Get(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	nl := LoadItemList([]byte(data), key, store.Client, newSkipListElementStore(key, store.Client), 2)
	node := nl.skipList.GetLargestNodeReference()
	if err := nl.DeleteName("a"); err == nil {
		t.Fatalf("DeleteName succeeded although reading the node failed")
	}
	if n, err := store.Client.ZCard(context.Background(), fmt.Sprintf("%s%dm", key, node.ElementPointer)).Result(); err != nil || n != 1 {
		t.Fatalf("node holds %d names (err %v), want b kept", n, err)
	}
}

// A split that fails to read the node it splits returns before it changes the
// list, so the saved list still reaches every name.
func TestItemListSplitFailingAReadKeepsEveryName(t *testing.T) {
	for _, command := range []string{"zrangebylex", "zlexcount"} {
		t.Run(command, func(t *testing.T) {
			store, dir := newTestStore(t)
			key := store.getKey(genDirectoryListKey(string(dir)))
			for _, name := range []string{"a", "c"} {
				itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
			}

			failing := &failingCommands{name: command}
			store.Client.AddHook(failing)
			for skip := int32(0); ; skip++ {
				failing.skip.Store(skip)
				failing.left.Store(1)
				data, err := store.Client.Get(context.Background(), key).Result()
				if err != nil {
					t.Fatalf("get %s: %v", key, err)
				}
				nl := LoadItemList([]byte(data), key, store.Client, newSkipListElementStore(key, store.Client), 2)
				if err := nl.WriteName("b"); err == nil {
					if err := store.Client.Set(context.Background(), key, nl.ToBytes(), 0).Err(); err != nil {
						t.Fatalf("set %s: %v", key, err)
					}
					break
				}
				if got := itemListNames(t, store, key, ""); got != "[a c]" {
					t.Fatalf("after failing read %d of the split, listed %s, want [a c]", skip+1, got)
				}
			}
			failing.left.Store(0)
			if got := itemListNames(t, store, key, ""); got != "[a b c]" {
				t.Fatalf("listed %s, want [a b c]", got)
			}
		})
	}
}

// Deleting a name counts the names left in its node. A failed count must not
// pass for an emptied node, which is dropped with the names it still holds.
func TestItemListDeleteKeepsANodeItFailedToCount(t *testing.T) {
	store, dir := newTestStore(t)
	key := store.getKey(genDirectoryListKey(string(dir)))
	for _, name := range []string{"a", "b"} {
		itemListOp(t, store, key, func(nl *ItemList) error { return nl.WriteName(name) })
	}

	failing := &failingCommands{name: "zlexcount"}
	store.Client.AddHook(failing)
	failing.left.Store(1)
	data, err := store.Client.Get(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	nl := LoadItemList([]byte(data), key, store.Client, newSkipListElementStore(key, store.Client), 2)
	if err := nl.DeleteName("b"); err == nil {
		if err := store.Client.Set(context.Background(), key, nl.ToBytes(), 0).Err(); err != nil {
			t.Fatalf("set %s: %v", key, err)
		}
		t.Errorf("DeleteName succeeded although counting the node failed")
	}
	if got := itemListNames(t, store, key, ""); got != "[a]" {
		t.Fatalf("listed %s, want [a]", got)
	}
}
