//go:build tarantool

package tarantool

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestStore(t *testing.T) {
	// run "make test_tarantool" under docker folder.
	// to set up local env
	if os.Getenv("RUN_TARANTOOL_TESTS") != "1" {
		t.Skip("Tarantool tests are disabled. Set RUN_TARANTOOL_TESTS=1 to enable.")
	}
	store := &TarantoolStore{}
	addresses := []string{"127.0.0.1:3303"}
	store.initialize(addresses, "client", "client", 5*time.Second)
	store_test.TestFilerStore(t, store)
}

func TestListAndDeleteFolderChildren(t *testing.T) {
	if os.Getenv("RUN_TARANTOOL_TESTS") != "1" {
		t.Skip("Tarantool tests are disabled. Set RUN_TARANTOOL_TESTS=1 to enable.")
	}
	store := &TarantoolStore{}
	if err := store.initialize([]string{"127.0.0.1:3303"}, "client", "client", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	insert := func(dir, name string) {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.NewFullPath(dir, name)}); err != nil {
			t.Fatal(err)
		}
	}
	list := func(dir, startFileName string, includeStartFile bool, limit int64) (names []string) {
		if _, err := store.ListDirectoryEntries(ctx, util.FullPath(dir), startFileName, includeStartFile, limit, func(entry *filer.Entry) (bool, error) {
			names = append(names, entry.Name())
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		return names
	}

	const children = 2500
	for i := 0; i < children; i++ {
		insert("/list/b", fmt.Sprintf("f%05d", i))
	}
	for _, dir := range []string{"/list/a", "/list/b/c", "/list/bb"} {
		insert(dir, "other")
	}

	assert.Equal(t, []string{"f00001", "f00002"}, list("/list/b", "f00001", true, 2))
	assert.Equal(t, []string{"f00002", "f00003"}, list("/list/b", "f00001", false, 2))
	assert.Equal(t, []string{"f02499"}, list("/list/b", "f02498", false, 10))
	assert.Len(t, list("/list/b", "", false, children+10), children)

	assert.NoError(t, store.DeleteFolderChildren(ctx, "/list/b"))
	assert.Empty(t, list("/list/b", "", false, 10))
	for _, dir := range []string{"/list/a", "/list/b/c", "/list/bb"} {
		assert.Equal(t, []string{"other"}, list(dir, "", false, 10))
	}
}
