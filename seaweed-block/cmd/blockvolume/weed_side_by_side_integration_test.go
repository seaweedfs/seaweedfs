//go:build subprocess && chunkstore_integration

package main_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// filerGroupOf is the filer group a cluster's filer was started with ("" when
// its arguments name none).
func filerGroupOf(c *w4WeedCluster) string {
	for _, a := range c.procs["filer"].args {
		if g, ok := strings.CutPrefix(a, "-filerGroup="); ok {
			return g
		}
	}
	return ""
}

// strayFiler starts, under from's procs as name, a filer with from's filer
// arguments but registering with master on fresh ports and its own store, as
// from's filer does when a port pair two concurrent starts picked alike
// sends it to another cluster's master. group replaces its filer group when
// set. It returns the stray's HTTP port.
func strayFiler(t *testing.T, from *w4WeedCluster, name, master, group string) int {
	t.Helper()
	used := map[int]bool{}
	fp := w4FreePortPair(t, used)
	var args []string
	for _, a := range from.procs["filer"].args {
		switch {
		case strings.HasPrefix(a, "-master="):
			a = "-master=" + master
		case strings.HasPrefix(a, "-port="):
			a = fmt.Sprintf("-port=%d", fp)
		case strings.HasPrefix(a, "-defaultStoreDir="):
			a = "-defaultStoreDir=" + filepath.Join(t.TempDir(), name)
		case strings.HasPrefix(a, "-filerGroup=") && group != "":
			a = "-filerGroup=" + group
		}
		args = append(args, a)
	}
	if group != "" && !strings.Contains(strings.Join(args, " "), "-filerGroup=") {
		args = append(args, "-filerGroup="+group)
	}
	from.startProc(t, name, args...)
	t.Cleanup(func() {
		if !from.stopProcWithin(name, 5*time.Second) {
			t.Errorf("weed %s did not exit after kill", name)
		}
		from.procs[name].log.Close()
	})
	if err := w4ListeningWithin(net.JoinHostPort(testListenHost(), strconv.Itoa(fp+10000)), 30*time.Second); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return fp
}

// listedBy waits until master lists a filer on port in group (a filer
// registers some seconds after it serves).
func listedBy(t *testing.T, master, group string, port int) {
	t.Helper()
	host, p, err := net.SplitHostPort(master)
	if err != nil {
		t.Fatal(err)
	}
	mp, _ := strconv.Atoi(p)
	conn, err := link.Dial(net.JoinHostPort(host, strconv.Itoa(mp+10000)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	want := ":" + strconv.Itoa(port) + "."
	deadline := time.Now().Add(60 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := masterpb.NewSeaweedClient(conn).ListClusterNodes(ctx, &masterpb.ListClusterNodesRequest{ClientType: "filer", FilerGroup: group})
		cancel()
		if err == nil {
			for _, n := range resp.GetClusterNodes() {
				if strings.Contains(n.GetAddress(), want) {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("master %s never listed the filer on port %d in group %q (last error %v)", master, port, group, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// Two weed clusters side by side on one host: when a filer started for
// cluster B registers with cluster A's master (a port pair two concurrent
// starts picked alike), A's single-filer census still passes, because each
// cluster's filer has its own filer group. Control: a stray filer in A's own
// group is counted, and the census refuses it.
func TestWeedClustersSideBySideKeepTheirOwnFilerCensus(t *testing.T) {
	a := startWorkspaceWeed(t)
	b := startWorkspaceWeed(t)

	port := strayFiler(t, b, "stray-b-filer", a.master, "")
	listedBy(t, a.master, filerGroupOf(b), port)
	requireLive(t, a, b)
	if err := census(t, a, "/swblock/vols/census-a"); err != nil {
		t.Fatalf("A's census with B's filer registered at A's master: %v", err)
	}

	own := filerGroupOf(a)
	if own == "" {
		t.Fatal("A's filer has no filer group of its own: a stray filer of another cluster lands in A's census")
	}
	port = strayFiler(t, b, "stray-a-filer", a.master, own)
	listedBy(t, a.master, own, port)
	requireLive(t, a, b)
	err := census(t, a, "/swblock/vols/census-a2")
	if !errors.Is(err, chunkstore.ErrNotSingleFiler) || !strings.Contains(err.Error(), fmt.Sprintf("filer group %q has 2 filers", own)) {
		t.Fatalf("A's census with a second filer in A's own group: %v; want the refusal naming 2 filers in group %q", err, own)
	}
}

// census runs A's single-filer census with its own bounded context, so one
// census never inherits another's waits; a cancellation is reported as such,
// never as a census verdict.
func census(t *testing.T, c *w4WeedCluster, assignPath string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	err := c.client(t, assignPath).CheckSingleFiler(ctx)
	if ctx.Err() != nil {
		t.Fatalf("the census ran out of its own time: %v", err)
	}
	return err
}

// requireLive fails unless every weed server of the clusters still runs.
func requireLive(t *testing.T, clusters ...*w4WeedCluster) {
	t.Helper()
	for _, c := range clusters {
		for name := range c.procs {
			if err := c.exitedEarly(name); err != nil {
				t.Fatalf("cluster at %s: %v", c.master, err)
			}
		}
	}
}
