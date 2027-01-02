//go:build tikv

package tikv

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

// A commit TiKV refuses because another writer committed one of the
// transaction's keys after it began is a transaction conflict, however the
// client wrapped it; the message keeps TiKV's details.
func TestCommitErrorMarksWriteConflicts(t *testing.T) {
	conflict := tikverr.NewErrWriteConflictWithArgs(470569654678716421, 470569654678716448, 0, []byte("k"), 0)
	for _, err := range []error{conflict, fmt.Errorf("commit: %w", conflict)} {
		got := commitError(err)
		if !errors.Is(got, filer.ErrTransactionConflict) {
			t.Errorf("commitError(%v) = %v, want a transaction conflict", err, got)
		}
		if !strings.Contains(got.Error(), "write conflict") || !strings.Contains(got.Error(), "470569654678716448") {
			t.Errorf("commitError(%v) = %q, want TiKV's details kept", err, got)
		}
	}

	other := errors.New("region is unavailable")
	if got := commitError(other); got != other {
		t.Errorf("commitError(%v) = %v, want it unchanged", other, got)
	}
	if got := commitError(nil); got != nil {
		t.Errorf("commitError(nil) = %v, want nil", got)
	}
}

// prewriteNotingClient notes how each transaction asks to be committed.
type prewriteNotingClient struct {
	tikv.Client
	asked []string
}

func (c *prewriteNotingClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdPrewrite {
		c.asked = append(c.asked, fmt.Sprintf("1PC %v, async %v", req.Prewrite().TryOnePc, req.Prewrite().UseAsyncCommit))
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

// The settings are for every transaction: that of a single write, and that of a caller. A
// TiKV that knows neither, like the one of this test, commits in two steps.
func TestTransactionsAskForTheCommitThatIsSet(t *testing.T) {
	for _, onePC := range []bool{false, true} {
		for _, async := range []bool{false, true} {
			want := fmt.Sprintf("1PC %v, async %v", onePC, async)
			t.Run(want, func(t *testing.T) {
				client, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
				if err != nil {
					t.Fatalf("mock tikv: %v", err)
				}
				testutils.BootstrapWithSingleStore(cluster)
				noting := &prewriteNotingClient{}
				kvStore, err := tikv.NewTestTiKVStore(client, pdClient, func(c tikv.Client) tikv.Client {
					noting.Client = c
					return noting
				}, nil, 0)
				if err != nil {
					t.Fatalf("mock tikv store: %v", err)
				}
				store := &TikvStore{client: &txnkv.Client{KVStore: kvStore}, onePC: onePC, asyncCommit: async}
				t.Cleanup(store.Shutdown)
				ctx := context.Background()

				if err := store.InsertEntry(ctx, testFile("/d/alone", 1)); err != nil {
					t.Fatalf("insert: %v", err)
				}
				txCtx, err := store.BeginTransaction(ctx)
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				for _, path := range []string{"/d/one", "/d/two"} {
					if err := store.InsertEntry(txCtx, testFile(path, 2)); err != nil {
						t.Fatalf("insert %s: %v", path, err)
					}
				}
				if err := store.CommitTransaction(txCtx); err != nil {
					t.Fatalf("commit: %v", err)
				}

				if len(noting.asked) != 2 || noting.asked[0] != want || noting.asked[1] != want {
					t.Errorf("the two transactions asked for %q, want %q", noting.asked, want)
				}
				for path, size := range map[string]uint64{"/d/alone": 1, "/d/one": 2, "/d/two": 2} {
					if entry, err := store.FindEntry(ctx, testFile(path, 0).FullPath); err != nil || entry.FileSize != size {
						t.Errorf("%s: %+v, %v", path, entry, err)
					}
				}
			})
		}
	}
}
