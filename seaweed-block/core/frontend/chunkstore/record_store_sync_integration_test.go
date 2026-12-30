//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The question before a named volume's record, asked of a real SeaweedFS:
// with no rule, with the rule, with a narrower rule for one record, with the
// store full and with no master. SeaweedFS 4.58 and later answer the last two
// from their rules (CHUNKSTORE_WEED_PLACEMENT_ONLY=1); an earlier one cannot
// answer (=0), and then no record is made. Unset, the test does not run: which
// of the two holds is a statement about the binary, not something to find out.
func TestIntegration_ARecordIsMadeOnlyWhereTheStoreSyncsIt(t *testing.T) {
	want := os.Getenv("CHUNKSTORE_WEED_PLACEMENT_ONLY")
	if want != "0" && want != "1" {
		t.Skip("CHUNKSTORE_WEED_PLACEMENT_ONLY is not 0 or 1")
	}
	c := startWeedSized(t, "", 1, 2)
	ctx, cancel := waits.Deadline(t, context.Background(), 4*time.Minute)
	defer cancel()
	cat, cl, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: c.filerGRPC, Collection: "swblock", AssignPath: "/swblock/vols"})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	create := func(name string) (string, error) {
		_, err := cat.CreateNamed(ctx, name, syncGeo)
		return CodeOf(err), err
	}
	noRecord := func(name string, err error) {
		t.Helper()
		if !saysThisTry(err) {
			t.Fatalf("%s: the refusal does not say that this try sent nothing: %v", name, err)
		}
		// A read that fails shows nothing: the filer must say "absent".
		if _, _, e := cat.OpenNamed(ctx, name); !errors.Is(e, layout.ErrHeadAbsent) {
			t.Fatalf("%s: refused (%v); its record then reads %v, want absent", name, err, e)
		}
		t.Logf("%s: %v", name, err)
	}
	answers := func(name, code string) {
		t.Helper()
		ruleAnswers(t, cl, "/swblock/vols/names/"+name, code)
	}

	code, err := create("norule")
	if code != CodeStoreNotSynced {
		t.Fatalf("with no rule: %v; want %s", err, CodeStoreNotSynced)
	}
	noRecord("norule", err)

	c.fsConfigure(t, "-locationPrefix=/swblock/vols -fsync=true")
	c.fsConfigure(t, "-locationPrefix=/swblock/vols/names/narrow -fsync=false")
	answers("v1", "")
	if _, err := create("v1"); err != nil {
		t.Fatalf("with the rule: %v", err)
	}
	if err := syncClaim(cat, "srv-a", "k-a"); err != nil {
		t.Fatalf("a claim with the rule: %v", err)
	}
	answers("narrow", CodeStoreNotSynced)
	code, err = create("narrow")
	if code != CodeStoreNotSynced {
		t.Fatalf("with a narrower rule that does not sync: %v; want %s", err, CodeStoreNotSynced)
	}
	noRecord("narrow", err)

	// The master also counts what it has promised, and lets that go over the
	// next heartbeats: full is full on every upload of 12 s.
	obj := make([]byte, 256<<10)
	full := fullRun{want: 12 * time.Second}
	for i := 0; ; i++ {
		obj[0], obj[1] = byte(i), byte(i>>8)
		put, stop := context.WithTimeout(ctx, 10*time.Second)
		_, err := cl.Put(put, obj)
		stop()
		if full.see(err, time.Now()) {
			t.Logf("full, after %d uploads tried: %v", i, err)
			break
		}
		if err != nil {
			_ = waits.Absent(ctx, "room in the store", 250*time.Millisecond, func() bool { return false })
		}
		if ctx.Err() != nil {
			t.Fatalf("the store was never full for %v, after %d uploads tried: %v", full.want, i, err)
		}
	}
	without := func(name, state string) {
		t.Helper()
		code, err := create(name)
		if want == "1" {
			if err != nil {
				t.Fatalf("%s: %v; want the record made: the filer answers from its rules", state, err)
			}
			return
		}
		if code != CodeStoreSyncUnknown {
			t.Fatalf("%s: %v; want %s", state, err, CodeStoreSyncUnknown)
		}
		noRecord(name, err)
	}
	without("infull", "with the store full")
	if err := c.StopMaster(); err != nil {
		t.Fatal(err)
	}
	without("nomaster", "with no master")
}
