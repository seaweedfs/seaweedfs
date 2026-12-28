//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// TestIntegration_FilerContract_Weed runs the filer contract suite
// (contract_suite_test.go) on a real filer: one cluster for the suite, each
// cell in its own directory, reached through a deadline proxy (below) so the
// apply-after-deadline cells run too; a separate tiny store (-max 2 volumes
// of 1 MB) for the capacity cell; and separate three-server, three-rack stores
// for the topology cells. The weed binary is CHUNKSTORE_WEED; without it the
// suite skips.
//
// CHUNKSTORE_WEED_DEGRADED_GROWTH=1 states that the binary's source contains
// SeaweedFS #13178 (degraded volume growth; decided by git ancestry of the
// commit the binary was built from, not by a version string). No release up
// to 4.56 contains it: leave it unset for such a release. The release the CI
// pins, 4.58, contains it, and the workflows set it beside the pin.
func TestIntegration_FilerContract_Weed(t *testing.T) {
	c := startWeed(t) // skips without CHUNKSTORE_WEED
	proxy := startDeadlineProxy(t, c.filerGRPC)
	cl, err := DialSWFS(SWFSConfig{FilerGRPC: proxy.addr, Collection: "swblock", AssignPath: "/swblock/vols/contract"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	degraded := os.Getenv("CHUNKSTORE_WEED_DEGRADED_GROWTH") == "1"
	runContractSuite(t, func(*testing.T) contractTarget {
		return contractTarget{
			name:               "weed",
			filer:              cl,
			cond:               cl,
			blobs:              cl,
			applyAfterDeadline: proxy.arm,
			appliedAt:          proxy.lastApplied,
			capped: func(t *testing.T) cappedStore {
				full := startWeedSized(t, "", 1, 2)
				c := full.client(t, "/swblock/vols/contract-full")
				return cappedStore{filer: c, blobs: c}
			},
			topology: func(t *testing.T, kind topologyKind) contractTopology {
				return weedTopology(t, kind, degraded)
			},
		}
	})
}

// weedRacks is the topology of the E9 stores: one volume server in each of
// rackA, rackB and rackC, all in one data center. rackC's server is the
// last.
var weedRacks = []string{"rackA", "rackB", "rackC"}

// weedTopology starts a store on weedRacks whose puts ask for 020 (one copy
// in each of the three racks). For topologyRackLoss every server holds up
// to 8 volumes of 64 MB. For topologySlotFull every server holds one volume
// of 1 MB: a 020 volume takes one slot on each of the three servers, so the
// first volume (grown by the readiness probe) takes all 3 x 1 slots, and
// once its 1 MB is filled no slot is left to grow another.
func weedTopology(t *testing.T, kind topologyKind, degradedGrowth bool) contractTopology {
	t.Helper()
	o := weedtest.Options{SizeMB: 64, MasterMetrics: kind == topologyRackLoss}
	maxes := []int{8, 8, 8}
	if kind == topologySlotFull {
		o.SizeMB, maxes = 1, []int{1, 1, 1}
	}
	for i, r := range weedRacks {
		o.Volumes = append(o.Volumes, weedtest.Volume{DataCenter: "dc1", Rack: r, Max: maxes[i]})
	}
	c := startWeedOptions(t, "020", o)
	cl, err := DialSWFS(SWFSConfig{FilerGRPC: c.filerGRPC, Collection: "swblock", Replication: "020", AssignPath: "/swblock/vols/contract-topology"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	rackOf := map[string]string{}
	for i, u := range c.VolumeURLs {
		rackOf[u] = weedRacks[i]
	}
	return contractTopology{
		blobs: cl,
		// The put's assign step alone (SWFS.Put's AssignVolume request): the
		// filer relays the master's refusal in the response's error with a
		// nil gRPC error, so a gRPC error is a call with no answer.
		assign: func(t *testing.T) (error, error) {
			t.Helper()
			// Past the filer's 30 s assign retry budget, so the filer's
			// last refusal reaches the caller before its deadline.
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			ar, err := cl.fc.AssignVolume(ctx, &filerpb.AssignVolumeRequest{
				Count:            1,
				Collection:       cl.cfg.Collection,
				Replication:      cl.cfg.Replication,
				Path:             cl.cfg.AssignPath,
				ExpectedDataSize: 8,
			})
			if err != nil {
				return nil, err
			}
			if e := ar.GetError(); e != "" {
				return filerAssignAnswer(e)
			}
			if ar.GetFileId() == "" {
				return nil, errors.New("assign answered neither a fid nor an error")
			}
			return nil, nil
		},
		// A fresh lookup of the fid's volume, polled until it names want
		// copies (a replica registers with the master by heartbeat) or 10 s.
		copyRacks: func(t *testing.T, fid string, want int) []string {
			t.Helper()
			vid, _, _ := strings.Cut(fid, ",")
			var racks []string
			deadline := time.Now().Add(10 * time.Second)
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				resp, err := cl.fc.LookupVolume(ctx, &filerpb.LookupVolumeRequest{VolumeIds: []string{vid}})
				cancel()
				if err != nil {
					t.Fatalf("lookup volume %s: %v", vid, err)
				}
				racks = nil
				for _, l := range resp.GetLocationsMap()[vid].GetLocations() {
					r, ok := rackOf[l.GetUrl()]
					if !ok {
						r = "unknown:" + l.GetUrl()
					}
					racks = append(racks, r)
				}
				if len(racks) >= want || time.Now().After(deadline) {
					t.Logf("volume %s copies: %v", vid, racks)
					return racks
				}
				time.Sleep(500 * time.Millisecond)
			}
		},
		// The master may still be growing: it allocates a volume on three
		// servers, may then register it on a server that was dropped in
		// between, and was seen to go on assigning such a volume. This test
		// does not cover that race, so before the stop it waits until the
		// three volumes of the one expected growth (started by the readiness
		// probe) are registered.
		stopRackC: func(t *testing.T) {
			t.Helper()
			ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
			defer cancel()
			created, err := waitVolumesCreated(ctx, c.MasterMetrics, 3)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("before rackC stops the master counts %s volumes created", created)
			if err := c.StopVolume(len(weedRacks) - 1); err != nil {
				t.Fatal(err)
			}
		},
		degradedGrowth: degradedGrowth,
	}
}

// waitVolumesCreated waits until the master at the metrics page url counts at
// least want successful volume creations, and returns the count; the master
// counts one after it registered the volume on its servers. A page that cannot be read or lacks
// the counter is never enough: the error at ctx's end carries the last
// success and failure values read. A refused allocation counts as a failure
// and is retried, so failures alone are no error.
func waitVolumesCreated(ctx context.Context, url string, want float64) (string, error) {
	success, failure := "absent", "absent"
	err := waits.Poll(ctx, "the master's volume creations", 100*time.Millisecond, func(ctx context.Context) (bool, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return false, err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false, err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return false, err
		}
		if resp.StatusCode != http.StatusOK {
			return false, fmt.Errorf("%s answered %s", url, resp.Status)
		}
		success, failure = "absent", "absent"
		for _, line := range strings.Split(string(body), "\n") {
			if v, ok := strings.CutPrefix(line, `SeaweedFS_master_volume_creation_total{result="success"} `); ok {
				success = v
			}
			if v, ok := strings.CutPrefix(line, `SeaweedFS_master_volume_creation_total{result="failure"} `); ok {
				failure = v
			}
		}
		n, err := strconv.ParseFloat(success, 64)
		return err == nil && n >= want, nil
	})
	if err != nil {
		return "", fmt.Errorf("want at least %v volumes created; last read success=%s failure=%s: %w", want, success, failure, err)
	}
	return success, nil
}

// The wait passes on the success count alone, and never on a page that is
// unreadable, lacks the counter or stays below the count.
func TestWaitVolumesCreated(t *testing.T) {
	const success = `SeaweedFS_master_volume_creation_total{result="success"} `
	const failure = `SeaweedFS_master_volume_creation_total{result="failure"} `
	for _, c := range []struct {
		name, body string
		status     int
		pass       bool
		says       string
	}{
		{"three", success + "3\n", 200, true, ""},
		{"three after a refusal", failure + "1\n" + success + "3\n", 200, true, ""},
		{"two", failure + "4\n" + success + "2\n", 200, false, "success=2 failure=4"},
		{"absent", "other 3\n", 200, false, "success=absent failure=absent"},
		{"error page", success + "3\n", 500, false, "success=absent failure=absent"},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.body)
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			_, err := waitVolumesCreated(ctx, srv.URL, 3)
			if (err == nil) != c.pass {
				t.Fatalf("got %v, want pass=%v", err, c.pass)
			}
			if err != nil && !strings.Contains(err.Error(), c.says) {
				t.Fatalf("error %q does not say %q", err, c.says)
			}
		})
	}
}

// deadlineProxy is a filer gRPC front that forwards every call. An armed
// mutation (create, update, delete) is forwarded under its own context, so
// the filer applies it, and its reply is held until the caller's deadline
// has passed: the caller sees DeadlineExceeded for a write that landed.
// Calls are forwarded one at a time, so a read issued after the caller gave
// up waits until the held write has landed.
type deadlineProxy struct {
	filerpb.UnimplementedSeaweedFilerServer
	addr string
	up   filerpb.SeaweedFilerClient

	order   sync.Mutex // one forwarded call at a time
	armMu   sync.Mutex
	armed   int
	applied time.Time // when the last armed mutation's upstream call returned
}

func startDeadlineProxy(t *testing.T, filerGRPC string) *deadlineProxy {
	t.Helper()
	conn, err := link.Dial(filerGRPC, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &deadlineProxy{addr: lis.Addr().String(), up: filerpb.NewSeaweedFilerClient(conn)}
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(64<<20), grpc.MaxSendMsgSize(64<<20))
	filerpb.RegisterSeaweedFilerServer(srv, p)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return p
}

// arm makes the next n mutations apply with their reply held.
func (p *deadlineProxy) arm(n int) {
	p.armMu.Lock()
	defer p.armMu.Unlock()
	p.armed = n
}

// lastApplied is when the filer's answer to the last armed mutation came
// back to the proxy: the filer had applied it by then.
func (p *deadlineProxy) lastApplied() time.Time {
	p.armMu.Lock()
	defer p.armMu.Unlock()
	return p.applied
}

func (p *deadlineProxy) take() bool {
	p.armMu.Lock()
	defer p.armMu.Unlock()
	if p.armed > 0 {
		p.armed--
		return true
	}
	return false
}

// mutate forwards one mutation; held, it is applied under a context the
// caller cannot cancel and answered only after the caller's context ends.
// It takes its turn before it consumes an arm, so the call that consumes it
// is the one being applied, and no call issued later can overtake it.
func mutate[R any](p *deadlineProxy, ctx context.Context, call func(context.Context) (R, error)) (R, error) {
	p.order.Lock()
	if !p.take() {
		defer p.order.Unlock()
		return call(ctx)
	}
	applyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	r, err := call(applyCtx)
	done := time.Now()
	cancel()
	p.armMu.Lock()
	p.applied = done
	p.armMu.Unlock()
	p.order.Unlock()
	<-ctx.Done()
	return r, err
}

func forward[R any](p *deadlineProxy, ctx context.Context, call func(context.Context) (R, error)) (R, error) {
	p.order.Lock()
	defer p.order.Unlock()
	return call(ctx)
}

func (p *deadlineProxy) CreateEntry(ctx context.Context, r *filerpb.CreateEntryRequest) (*filerpb.CreateEntryResponse, error) {
	return mutate(p, ctx, func(c context.Context) (*filerpb.CreateEntryResponse, error) { return p.up.CreateEntry(c, r) })
}

func (p *deadlineProxy) UpdateEntry(ctx context.Context, r *filerpb.UpdateEntryRequest) (*filerpb.UpdateEntryResponse, error) {
	return mutate(p, ctx, func(c context.Context) (*filerpb.UpdateEntryResponse, error) { return p.up.UpdateEntry(c, r) })
}

func (p *deadlineProxy) DeleteEntry(ctx context.Context, r *filerpb.DeleteEntryRequest) (*filerpb.DeleteEntryResponse, error) {
	return mutate(p, ctx, func(c context.Context) (*filerpb.DeleteEntryResponse, error) { return p.up.DeleteEntry(c, r) })
}

func (p *deadlineProxy) LookupDirectoryEntry(ctx context.Context, r *filerpb.LookupDirectoryEntryRequest) (*filerpb.LookupDirectoryEntryResponse, error) {
	return forward(p, ctx, func(c context.Context) (*filerpb.LookupDirectoryEntryResponse, error) {
		return p.up.LookupDirectoryEntry(c, r)
	})
}

func (p *deadlineProxy) AssignVolume(ctx context.Context, r *filerpb.AssignVolumeRequest) (*filerpb.AssignVolumeResponse, error) {
	return forward(p, ctx, func(c context.Context) (*filerpb.AssignVolumeResponse, error) { return p.up.AssignVolume(c, r) })
}

func (p *deadlineProxy) LookupVolume(ctx context.Context, r *filerpb.LookupVolumeRequest) (*filerpb.LookupVolumeResponse, error) {
	return forward(p, ctx, func(c context.Context) (*filerpb.LookupVolumeResponse, error) { return p.up.LookupVolume(c, r) })
}

func (p *deadlineProxy) GetFilerConfiguration(ctx context.Context, r *filerpb.GetFilerConfigurationRequest) (*filerpb.GetFilerConfigurationResponse, error) {
	return forward(p, ctx, func(c context.Context) (*filerpb.GetFilerConfigurationResponse, error) {
		return p.up.GetFilerConfiguration(c, r)
	})
}

func (p *deadlineProxy) ListEntries(r *filerpb.ListEntriesRequest, ss grpc.ServerStreamingServer[filerpb.ListEntriesResponse]) error {
	p.order.Lock()
	defer p.order.Unlock()
	stream, err := p.up.ListEntries(ss.Context(), r)
	if err != nil {
		return err
	}
	for {
		resp, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := ss.Send(resp); err != nil {
			return err
		}
	}
}
