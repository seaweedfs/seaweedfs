//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// A weed start whose filer cannot bind its gRPC port (another process on the
// host holds it, as an outgoing connection's source port can) is discarded
// as soon as the filer exits, and the cluster is started again on fresh
// ports; that start serves.
func TestIntegration_WeedStartsAgainOnFreshPortsWhenTheFilerCannotBind(t *testing.T) {
	pick := weedtest.PickPair
	t.Cleanup(func() { weedtest.PickPair = pick })
	held := 0
	weedtest.PickPair = func(t testing.TB, used map[int]bool, role string) int {
		p := pick(t, used, role)
		if role == "filer" && held == 0 {
			held = p + 10000
			weedtest.HoldWithoutListening(t, held)
		}
		return p
	}
	start := time.Now()
	c := startWeed(t)
	if held == 0 {
		t.Fatal("the first start did not pick a filer pair")
	}
	if len(c.Starts) < 2 {
		t.Fatalf("the cluster came up on its first start although its filer gRPC port %d was held", held)
	}
	// The held port went to the first start that picked a filer pair, which
	// need not be the first start (one can fail before its filer starts):
	// some discarded start's filer must have failed to bind it.
	bound := false
	for _, dir := range c.Starts[:len(c.Starts)-1] {
		b, err := os.ReadFile(filepath.Join(dir, "filer.log"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		bound = bound || strings.Contains(string(b), "address already in use")
	}
	if !bound {
		t.Fatalf("no discarded start's filer failed to bind the held port %d (starts %v)", held, c.Starts)
	}
	if c.filerGRPC == fmt.Sprintf("127.0.0.1:%d", held) {
		t.Fatalf("the cluster kept the held filer gRPC port %d", held)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.client(t, "/swblock/vols/fresh-ports").Put(ctx, []byte("after the second start")); err != nil {
		t.Fatalf("the cluster started again on fresh ports does not accept a write: %v", err)
	}
	t.Logf("filer gRPC port %d was held; start %d served after %v", held, len(c.Starts), time.Since(start).Round(time.Second))
}
