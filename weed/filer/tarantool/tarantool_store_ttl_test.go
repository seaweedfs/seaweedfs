//go:build tarantool

package tarantool

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
	exists := func(name string) bool {
		_, err := store.FindEntry(ctx, util.NewFullPath("/ttl", name))
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatal(err)
		}
		return err == nil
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
