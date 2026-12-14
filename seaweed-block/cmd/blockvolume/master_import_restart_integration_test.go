//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

// A master restart must not replace live holders while rebuilding its
// heartbeat view. Registration time is deliberately older than the window;
// only the new process's received heartbeats make its node evidence fresh.
func TestMasterImportRestartKeepsLiveHoldersAcrossFreshnessWindow(t *testing.T) {
	const window = 6 * time.Second
	env := startHandoffEnvVolumes(t, 1, []string{"v2"}, "--freshness-window", window.String(), "--lifecycle-product-loop-interval", "100ms")
	env.volExtra = append(env.volExtra, "--heartbeat-interval", "250ms")
	for id, volume := range map[string]string{"s1": "v1", "n-v2": "v2"} {
		host := env.hosts[id]
		host.volume, host.replica = volume, "r1"
		env.hosts[id] = host
	}
	first, second := f1Up(t, env, "s1"), f1Up(t, env, "n-v2")
	epochs := map[string]uint64{}
	for volume, holder := range map[string]*daemon{"v1": first, "v2": second} {
		epoch, err := adoptedEpochOf(volume, holder.line("blockvolume: volume "+volume+" adopted as PRIMARY at r1@"))
		if err != nil {
			t.Fatal(err)
		}
		epochs[volume] = epoch
	}
	// Both durable registrations now age beyond freshness while holders keep
	// reporting; a restart must not renew these durable observation times.
	time.Sleep(window + 100*time.Millisecond)
	env.masterProcess.term(t, 10*time.Second)
	started := time.Now()
	env.masterProcess = env.h.start(t, "blockmaster-import-restarted", env.h.master, env.masterArgs...)
	conn, err := grpc.NewClient(env.h.masterAddr, env.masterDialOption(t, "admin"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := control.NewClusterEvidenceServiceClient(conn)
	fresh := map[string]bool{}
	verified := map[string]bool{}
	observed := map[string]bool{}
	samples := 0
	for time.Since(started) < window {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		status, err := client.GetClusterStatus(ctx, &control.GetClusterStatusRequest{})
		cancel()
		if err == nil {
			samples++
			for _, node := range status.Nodes {
				if at := node.GetLastHeartbeatAt(); at != nil && at.AsTime().After(started) {
					fresh[node.GetNodeName()] = true
				}
			}
			for _, volume := range status.Volumes {
				if epoch, ok := epochs[volume.VolumeId]; ok && volume.Epoch != 0 {
					observed[volume.VolumeId] = true
					if volume.Epoch != epoch {
						t.Fatalf("%s changed epoch after restart: %d -> %d", volume.VolumeId, epoch, volume.Epoch)
					}
				}
			}
			for _, event := range status.Events {
				if event.EventType == "placement_verified" {
					verified[event.VolumeId] = true
				}
			}
		}
		for _, bad := range []string{"primary lost:", "decision=replace("} {
			if env.masterProcess.has(bad) {
				t.Fatalf("live-holder restart made a loss/replacement decision: %s", bad)
			}
		}
		for id, d := range map[string]*daemon{"s1": first, "n-v2": second} {
			select {
			case <-d.done:
				t.Fatalf("live holder %s exited during master restart: %v", id, d.err)
			default:
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if samples == 0 {
		t.Fatal("no successful status sample in the freshness window")
	}
	for _, id := range []string{"s1", "n-v2"} {
		if !fresh[id] {
			t.Fatalf("live node %s never became fresh after restart", id)
		}
	}
	for id := range epochs {
		if !observed[id] {
			t.Fatalf("volume %s never showed its authoritative epoch again", id)
		}
		if !verified[id] {
			t.Fatalf("placement %s did not verify again within one window", id)
		}
	}
	for _, id := range []string{"s1", "n-v2"} {
		block := pattern("restart-live-io!")
		env.writeBlock(t, id, 0, block)
	}
	t.Logf("master restart: %d status samples, both nodes fresh, both placements verified, no loss/replacement or holder exit within %s", samples, window)
}
