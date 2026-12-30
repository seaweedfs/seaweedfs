//go:build chunkstore_integration

// Real SeaweedFS processes (weed master, volume, filer) started as the
// current user, for the integration tests of this package. Run with:
//
//	CHUNKSTORE_WEED=/path/to/weed go test -tags chunkstore_integration -run Integration -v ./core/frontend/chunkstore/
package chunkstore

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

type weedCluster struct {
	*weedtest.Cluster
	filerGRPC string
}

func startWeed(t *testing.T) *weedCluster {
	t.Helper()
	return startWeedWith(t, "")
}

// startWeedWith starts the cluster with security (the contents of a
// security.toml in its working directory; "" for none).
func startWeedWith(t *testing.T, security string) *weedCluster {
	t.Helper()
	return startWeedSized(t, security, 256, 32)
}

// startWeedSized starts the cluster with the master's volume size limit
// (MB) and the volume server's volume count (-max): the store holds at most
// max x sizeMB. A start that fails (a server cannot bind a port another
// process took) is started again on fresh ports.
func startWeedSized(t *testing.T, security string, sizeMB, max int) *weedCluster {
	t.Helper()
	return startWeedOptions(t, "", weedtest.Options{SizeMB: sizeMB, Max: max, Security: security})
}

// startWeedOptions starts the cluster o shapes, ready once an assign with
// replication (empty: the master's default) succeeds. o.Ready is set here.
func startWeedOptions(t *testing.T, replication string, o weedtest.Options) *weedCluster {
	t.Helper()
	weed := os.Getenv("CHUNKSTORE_WEED")
	if weed == "" {
		t.Skip("CHUNKSTORE_WEED not set")
	}
	c := weedtest.Start(t, weed, t.TempDir(), weedtest.Options{
		SizeMB: o.SizeMB, Max: o.Max, Security: o.Security, Volumes: o.Volumes, MasterMetrics: o.MasterMetrics,
		// Ready once an assign succeeds (volume registered, volumes growable).
		Ready: func(filerGRPC string) error {
			cl, err := DialSWFS(SWFSConfig{FilerGRPC: filerGRPC, Collection: "swblock", Replication: replication, AssignPath: "/swblock/vols/probe"})
			if err != nil {
				return err
			}
			defer cl.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = cl.Put(ctx, []byte("probe"))
			return err
		},
	})
	return &weedCluster{Cluster: c, filerGRPC: c.FilerGRPC}
}

func (c *weedCluster) client(t *testing.T, assignPath string) *SWFS {
	t.Helper()
	cl, err := DialSWFS(SWFSConfig{FilerGRPC: c.filerGRPC, Collection: "swblock", AssignPath: assignPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	return cl
}

// fsConfigure sets one of the filer's storage rules through weed shell.
func (c *weedCluster) fsConfigure(t *testing.T, args string) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv("CHUNKSTORE_WEED"), "shell", "-master="+c.Master, "-filer="+c.FilerHTTP)
	cmd.Stdin = strings.NewReader("fs.configure " + args + " -apply\nexit\n")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("fs.configure %s: %v: %s", args, err, out)
	}
}

// ruleAnswers waits until the filer's answer about the record at p is code
// ("": its rule syncs): it reads a changed rule a moment after weed shell
// wrote it.
func ruleAnswers(t *testing.T, cl *SWFS, p, code string) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "the filer's rule for "+p, 100*time.Millisecond, func(ctx context.Context) (bool, error) {
		if got := CodeOf(cl.RecordSync(ctx, p)); got != code {
			return false, fmt.Errorf("it answers %q, want %q", got, code)
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
}
