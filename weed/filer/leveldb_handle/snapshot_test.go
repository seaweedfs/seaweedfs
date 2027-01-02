package leveldb_handle

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
)

// A rename writes to the databases of two directories. A snapshot between the two writes
// would have the file under both names, or under none.
func TestSnapshotHasACommitWholeOrNotAtAll(t *testing.T) {
	var s Transactions
	var dbs []*DB
	for range 4 {
		db, err := OpenFile(t.TempDir(), &opt.Options{})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		dbs = append(dbs, db)
	}
	ctx, key := context.Background(), []byte("file")
	if err := s.Write(ctx, dbs[0], [][]byte{key}, [][]byte{[]byte("0")}); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var moving sync.WaitGroup
	moving.Go(func() {
		for at := 0; ; at++ {
			select {
			case <-stop:
				return
			default:
			}
			txCtx, _ := s.BeginTransaction(ctx)
			if err := s.Write(txCtx, dbs[(at+1)%4], [][]byte{key}, [][]byte{[]byte(fmt.Sprint(at + 1))}); err != nil {
				t.Error(err)
			}
			if err := s.Write(txCtx, dbs[at%4], [][]byte{key}, [][]byte{nil}); err != nil {
				t.Error(err)
			}
			if err := s.CommitTransaction(txCtx); err != nil {
				t.Error(err)
			}
		}
	})
	values := map[string]bool{}
	// with one CPU, the moves can take a while to get their turn
	for n, began := 0, time.Now(); n < 500 || len(values) < 2 && time.Since(began) < 10*time.Second; n++ {
		snapshotCtx, release, err := s.WithSnapshot(ctx, dbs)
		if err != nil {
			t.Fatal(err)
		}
		found := 0
		for _, db := range dbs {
			switch value, err := s.Get(snapshotCtx, db, key); err {
			case nil:
				found++
				values[string(value)] = true
			case leveldb.ErrNotFound:
			default:
				t.Error(err)
			}
		}
		if found != 1 {
			t.Errorf("a snapshot has the file under %d names", found)
		}
		release()
	}
	close(stop)
	moving.Wait()
	if len(values) < 2 {
		t.Error("nothing was moved meanwhile")
	}
}
