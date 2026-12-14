package main

import (
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func TestOpsChunk_VerifyProductionLayoutNameAndDirectory(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "verify-prod", "s")
	for i, args := range [][]string{
		cliArgs("verify", volArgs("volume", v), []string{"--depth", "data", "--timeout", "5s", "--orphans"}),
		{"verify", "--volume", v.Dir(), "--chunk-filer", "filer:18888", "--depth", "data", "--timeout", "5s", "--orphans"},
	} {
		code, out, errs := runChunk(args...)
		res := decodeVerify(t, out)
		if res.MasterIdentityChecked != (i == 0) {
			t.Fatalf("master identity disclosure: %s", out)
		}
		if code != 0 || !res.Complete || !res.OrphansChecked || len(res.Findings) != 0 || res.Chunks != 1 {
			t.Fatalf("%v: exit%d out=%s err=%s", args, code, out, errs)
		}
	}
}

func TestOpsChunk_VerifyBindsMasterFullIDDespiteDirectoryPrefixCollision(t *testing.T) {
	store := newMemChunkStore()
	useMemChunkStore(t, store)
	v := cliVolume(t, store, "verify-collision", "s")
	want := v.ID
	want[15] ^= 1
	if layout.VolumeDir(v.Name, want) != v.Dir() {
		t.Fatal("test ids do not collide on id8")
	}
	resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) { return want, nil }
	code, out, errs := runChunk(cliArgs("verify", volArgs("volume", v))...)
	res := decodeVerify(t, out)
	if code != 1 || res.Complete || len(res.Findings) != 1 || res.Findings[0].Class != layout.FindIdentity {
		t.Fatalf("wrong full identity: %d %s %s", code, out, errs)
	}
}

func TestOpsChunk_VerifyLegacyNameNeedsResolution(t *testing.T) {
	verifyCLIFixture(t)
	code, out, errs := runChunk("verify", "--volume", "v1", "--chunk-filer", "filer:18888")
	if code != 2 || strings.Contains(out, "MISSING") || !strings.Contains(out+errs, "--master") || !strings.Contains(out+errs, "<name>-<id8>") {
		t.Fatalf("legacy name: %d %s %s", code, out, errs)
	}
}
