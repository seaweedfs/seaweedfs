//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A real SeaweedFS that has run out of volumes answers a full store, not an
// outage: once a tiny store (-max 2 volumes of 1 MB) is filled, every round
// of concurrent uploads (one cut's batch) fails, and at least one upload of
// each round answers storage.ErrChunkRemoteFull, which the cut's batch
// reports over its other failures. A change of SeaweedFS's wording turns this
// red. Each upload is retried as a cut's is, keeping the full answer.
func TestIntegration_FullStoreAnswersRemoteFull(t *testing.T) {
	c := startWeedSized(t, "", 1, 2)
	cl := c.client(t, "/swblock/vols/full")
	obj := make([]byte, 256<<10)

	// Fill the store until it says it is full.
	deadline := time.Now().Add(2 * time.Minute)
	var filled error
	for i := 0; filled == nil; i++ {
		if time.Now().After(deadline) {
			t.Fatalf("the store never answered full after %d objects", i)
		}
		obj[0], obj[1] = byte(i), byte(i>>8)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := cl.Put(ctx, obj)
		cancel()
		if errors.Is(err, storage.ErrChunkRemoteFull) {
			filled = err
		}
	}
	t.Logf("full: %v", filled)

	// A full store still admits the metadata-only startup probe. Its first
	// subsequent data write must keep capacity distinct from a probe timeout.
	startup, cancelStartup := context.WithTimeout(context.Background(), 15*time.Second)
	cat, started, err := DialBCatalog(startup, SWFSConfig{FilerGRPC: c.filerGRPC, Collection: "swblock", AssignPath: "/swblock/vols"})
	cancelStartup()
	if err != nil || cat == nil {
		t.Fatalf("catalog startup on a full store: %v", err)
	}
	defer started.Close()
	// One write operation may retry a plain assign failure while another
	// assign owns volume growth; only its capacity answer counts as full.
	for attempt := 0; attempt < 3; attempt++ {
		firstWrite, cancelWrite := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = started.Put(firstWrite, obj)
		cancelWrite()
		if err == nil {
			t.Fatal("full store accepted the first write after startup")
		}
		if errors.Is(err, storage.ErrChunkRemoteFull) {
			break
		}
		if attempt < 2 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if !errors.Is(err, storage.ErrChunkRemoteFull) {
		t.Fatalf("first write after startup never observed remote_full within three attempts: %v", err)
	}

	const rounds, uploads = 4, 8
	for r := 0; r < rounds; r++ {
		var (
			mu         sync.Mutex
			full, done int
			others     []string
		)
		var wg sync.WaitGroup
		for u := 0; u < uploads; u++ {
			wg.Add(1)
			go func(u int) {
				defer wg.Done()
				data := make([]byte, 64<<10)
				copy(data, fmt.Sprintf("round %d upload %d", r, u))
				// Retried as a cut's upload is, keeping a full answer (only the
				// assign that tries to grow a volume says so).
				var err error
				for attempt := 0; attempt < 3; attempt++ {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					_, e := cl.Put(ctx, data)
					cancel()
					if e == nil || errors.Is(e, storage.ErrChunkRemoteFull) || err == nil {
						err = e
					}
					if e == nil {
						break
					}
					time.Sleep(100 * time.Millisecond)
				}
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					done++
				case errors.Is(err, storage.ErrChunkRemoteFull):
					full++
				default:
					others = append(others, err.Error())
				}
			}(u)
		}
		wg.Wait()
		if done > 0 {
			t.Fatalf("round %d: %d uploads succeeded on a full store", r, done)
		}
		if full == 0 {
			t.Fatalf("round %d: no upload answered a full store; the others: %q", r, others)
		}
		t.Logf("round %d: %d of %d uploads answered full", r, full, uploads)
	}
}
