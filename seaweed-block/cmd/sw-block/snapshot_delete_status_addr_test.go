package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// snapshot-delete's route is decided by the parsed --status-addr flag, never
// by its spelling: the two spellings Go's flag package accepts for it, one
// dash and two, with the value apart or after '=', all send the request to
// the holder at that address.
func TestSnapshotDeleteRouteFollowsTheParsedStatusAddr(t *testing.T) {
	var asked atomic.Int64
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"volume":"v","name":"s","state":"absent"}`))
	}))
	defer holder.Close()
	for _, spelling := range [][]string{
		{"--status-addr", holder.URL},
		{"-status-addr", holder.URL},
		{"--status-addr=" + holder.URL},
		{"-status-addr=" + holder.URL},
	} {
		before := asked.Load()
		args := append([]string{"snapshot-delete", "--volume", "v", "--name", "s", "--gen", "1", "--timeout", "5s"}, spelling...)
		code, out, errOut := runChunkWithin(t, 30*time.Second, args...)
		if asked.Load() == before {
			t.Errorf("%v: the holder was not asked (exit %d: %s %s); want the request sent to it", spelling, code, out, errOut)
		}
	}
}

// snapshot-delete with arguments left over after its flags is refused before
// any resolution or dial: Go's flag parsing stops at the first word that is
// not a flag (or at --), so the flags after it are never read and the request
// they describe is not the one that would run. A stray word or a -- before
// either spelling of --status-addr, and after a valid catalog prefix, is a
// bad request with no master, filer or holder call.
func TestSnapshotDeleteRefusesLeftoverArguments(t *testing.T) {
	var asked atomic.Int64
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { asked.Add(1) }))
	defer holder.Close()
	master, masterCalls := countMaster(t)
	var dials atomic.Int64
	prev := dialChunkFiler
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		dials.Add(1)
		return nil, nil, errors.New("no filer in this test")
	}
	t.Cleanup(func() { dialChunkFiler = prev })
	prefix := []string{"snapshot-delete", "--master", master, "--chunk-filer", "filer:18888", "--volume", "v", "--name", "s"}
	for _, tail := range [][]string{
		{"stray", "--status-addr", holder.URL, "--at", "00112233445566778899aabbccddeeff,1", "--gen", "7"},
		{"stray", "-status-addr", holder.URL, "--gen", "7"},
		{"--", "--status-addr", holder.URL, "--gen", "7"},
		{"--", "-status-addr=" + holder.URL, "--gen", "7"},
		{"stray"},
	} {
		code, out, errOut := runChunkWithin(t, 30*time.Second, append(append([]string{}, prefix...), tail...)...)
		if code == 0 || !strings.Contains(out+errOut, "bad_request") || asked.Load() != 0 || masterCalls.Load() != 0 || dials.Load() != 0 {
			t.Errorf("%v: exit %d %s %s; holder %d, master %d, filer dials %d; want a bad request and no call", tail, code, out, errOut, asked.Load(), masterCalls.Load(), dials.Load())
		}
	}
}
