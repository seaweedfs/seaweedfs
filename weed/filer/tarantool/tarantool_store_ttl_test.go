//go:build tarantool

package tarantool

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/tarantool/go-option"
	"github.com/tarantool/go-tarantool/v3/crud"
	"github.com/tarantool/go-tarantool/v3/pool"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestOverwriteReplacesTtl(t *testing.T) {
	if os.Getenv("RUN_TARANTOOL_TESTS") != "1" {
		t.Skip("Tarantool tests are disabled. Set RUN_TARANTOOL_TESTS=1 to enable.")
	}
	store := &TarantoolStore{}
	if err := store.initialize([]string{"127.0.0.1:3303"}, "client", "client", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()

	put := func(name string, ttlSec int32) {
		entry := &filer.Entry{FullPath: util.NewFullPath("/ttl", name), Attr: filer.Attr{TtlSec: ttlSec}}
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}
	// FindEntry may read a lagging replica, so ask the leader
	exists := func(name string) bool {
		req := crud.NewGetRequest(tarantoolSpaceName).
			Key([]interface{}{"/ttl", name}).
			Opts(crud.GetOpts{Mode: option.SomeString("write")}).
			Context(ctx)
		resp := crud.Result{}
		if err := store.pool.Do(req, pool.ModeRW).GetTyped(&resp); err != nil {
			t.Fatal(err)
		}
		rows, ok := resp.Rows.([]interface{})
		if !ok {
			t.Fatalf("rows are %T, not a list", resp.Rows)
		}
		return len(rows) > 0
	}

	put("ttl removed", 1)
	put("ttl removed", 0)
	put("ttl extended", 1)
	put("ttl extended", 3600)
	put("ttl shortened", 3600)
	put("ttl shortened", 1)

	// rows expire in expire_at order, so this one goes last
	put("expires", 1)
	assert.Eventually(t, func() bool { return !exists("expires") }, 30*time.Second, 100*time.Millisecond)

	assert.True(t, exists("ttl removed"))
	assert.True(t, exists("ttl extended"))
	assert.False(t, exists("ttl shortened"))
}
