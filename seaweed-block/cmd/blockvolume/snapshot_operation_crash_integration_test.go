//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"path"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type snapshotOperationAnswer struct {
	Handle string          `json:"handle"`
	ID     string          `json:"operation_id"`
	State  string          `json:"state"`
	Result json.RawMessage `json:"result"`
}

type snapshotOperationAdmission struct {
	answer   snapshotOperationAnswer
	location string
	err      error
}

func snapshotOperationPost(ctx context.Context, addr, id string) snapshotOperationAdmission {
	body, err := json.Marshal(map[string]any{"volumeID": "v1", "name": "daily", "requestID": id, "timeoutMs": 30000})
	if err != nil {
		return snapshotOperationAdmission{err: err}
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://"+addr+"/chunk/snapshot", bytes.NewReader(body))
	if err != nil {
		return snapshotOperationAdmission{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Prefer", "respond-async")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return snapshotOperationAdmission{err: err}
	}
	defer resp.Body.Close()
	var a snapshotOperationAnswer
	err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&a)
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("admission status=%d, want 202: %w", resp.StatusCode, err)
	}
	return snapshotOperationAdmission{a, resp.Header.Get("Location"), err}
}

func snapshotOperationWasKilled(err error) bool {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return false
	}
	ws, ok := exit.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

// Hold an applied Begin (before publication), or the applied snapshot Commit
// (before its reply can allow receipt settlement), and kill the actual holder.
// Admission must already have returned a durable operation handle. A missed
// admission/boundary is a failure, never credited as a crash campaign.
func TestSnapshotOperationIntentAndPublicationCrashBoundaries(t *testing.T) {
	for _, kind := range []string{"BEGIN", "COMMIT"} {
		t.Run(kind, func(t *testing.T) {
			if testListenHost() != "127.0.0.1" {
				t.Fatal("causal filer fixture requires loopback")
			}
			var boundary *snapshotFilerBoundary
			cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, VolumeMax: 32, FilerBind: "127.0.0.2", FilerFront: func(c *w4WeedCluster) { boundary = newSnapshotFilerBoundary(t, c) }})
			env := startHandoffEnvOnCluster(t, 1, nil, procedureTLSConfig(), false, cluster)
			id, err := layout.ParseVolumeID(env.layoutID("v1"))
			if err != nil {
				t.Fatal(err)
			}
			boundary.id = id
			boundary.dir = path.Join(env.chunkPath, layout.VolumeDir("v1", id))
			env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off"}
			holder := env.start(t, "snapshot-operation-holder", "s1")
			epoch := env.adopt(t, holder, "s1")
			env.writeBlock(t, "s1", 0, pattern("op-image-A!!!!!!"))
			requestID := "crash-original-operation"
			reached := boundary.arm(kind, "daily")
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			done := make(chan snapshotOperationAdmission, 1)
			go func() { done <- snapshotOperationPost(ctx, env.hosts["s1"].status, requestID) }()
			// Cleanup always releases the remote boundary, cancels and joins the
			// request before the fixture closes its filer and holder processes.
			joined := false
			defer func() {
				boundary.unblock()
				cancel()
				if !joined {
					<-done
				}
			}()
			var admitted snapshotOperationAdmission
			select {
			case <-reached:
			case admitted = <-done:
				joined = true
				if admitted.err != nil {
					t.Fatalf("admission failed before crash boundary %s: %+v", kind, admitted)
				}
				// Asynchronous admission may return before the worker reaches
				// its filer write. Still require that actual held boundary before
				// killing; an accepted answer alone is never a crash witness.
				select {
				case <-reached:
				case <-time.After(30 * time.Second):
					t.Fatal("accepted operation did not reach the actual filer boundary")
				}
			case <-time.After(30 * time.Second):
				t.Fatal("snapshot did not reach the actual filer boundary")
			}
			if !joined {
				select {
				case admitted = <-done:
					joined = true
				case <-time.After(2 * time.Second):
					t.Fatal("no asynchronous durable-intent admission before the held write; no kill credited")
				}
			}
			if admitted.err != nil || admitted.answer.ID != requestID || admitted.location == "" || (admitted.answer.State != "accepted" && admitted.answer.State != "running") {
				t.Fatalf("durable intent admission required before kill: %+v", admitted)
			}
			issued, err := url.Parse(admitted.location)
			if err != nil || admitted.answer.Handle != admitted.location || issued.Query().Get("instance") == "" || issued.Query().Get("sequence") == "" || issued.Query().Get("volume_id") != id.String() {
				t.Fatalf("kill requires a volume-bound issued incarnation, not only a display ID: %+v err=%v", admitted, err)
			}
			if held, why := boundary.stillHeld(); !held {
				t.Fatalf("boundary escaped before kill: %s", why)
			}
			holder.kill(t)
			if !snapshotOperationWasKilled(holder.err) {
				t.Fatalf("not a SIGKILL receipt: %v", holder.err)
			}
			crashed := boundary.head(t)
			_, published := crashed.Snapshots["daily"]
			if published != (kind == "COMMIT") {
				t.Fatalf("publication boundary mismatch: %+v", crashed)
			}
			boundary.unblock()
			holder = env.start(t, "snapshot-operation-restarted", "s1")
			if got := env.adopt(t, holder, "s1"); got != epoch {
				t.Fatalf("restart changed epoch %d -> %d", epoch, got)
			}
			poll(t, 60*time.Second, "restarted holder did not become ready", func() bool { return env.frontendReadyAt("s1") })
			if got := env.readBlock(t, "s1", 0); !bytes.Equal(got, pattern("op-image-A!!!!!!")) {
				t.Fatal("restart lost acknowledged image A")
			}
			before := boundary.head(t)
			base, err := url.Parse("http://" + env.hosts["s1"].status)
			if err != nil {
				t.Fatal(err)
			}
			loc, err := url.Parse(admitted.location)
			if err != nil {
				t.Fatal(err)
			}
			statusURL := base.ResolveReference(loc).String()
			// Read the original handle BEFORE a retry can admit another intent.
			client := &http.Client{Timeout: 2 * time.Second}
			resp, err := client.Get(statusURL)
			if err != nil {
				t.Fatal(err)
			}
			var recovered snapshotOperationAnswer
			decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&recovered)
			_ = resp.Body.Close()
			if resp.StatusCode != 200 || decodeErr != nil || recovered.ID != requestID || recovered.Handle != admitted.location ||
				(recovered.State != "accepted" && recovered.State != "running" && recovered.State != "stalled" && recovered.State != "succeeded") {
				t.Fatalf("original durable intent missing after kill, before retry: status=%d answer=%+v err=%v", resp.StatusCode, recovered, decodeErr)
			}
			retryCtx, retryCancel := context.WithTimeout(context.Background(), 10*time.Second)
			retry := snapshotOperationPost(retryCtx, env.hosts["s1"].status, requestID)
			retryCancel()
			if retry.err != nil || retry.answer.ID != requestID || retry.location != admitted.location || retry.answer.Handle != admitted.location {
				t.Fatalf("same-id restart admission: %+v", retry)
			}
			var terminal snapshotOperationAnswer
			poll(t, 30*time.Second, "restarted operation did not settle", func() bool {
				resp, err := client.Get(statusURL)
				if err != nil {
					return false
				}
				defer resp.Body.Close()
				if err = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&terminal); err != nil {
					return false
				}
				return resp.StatusCode == 200 && terminal.ID == requestID && terminal.Handle == admitted.location && terminal.State == "succeeded"
			})
			after := boundary.head(t)
			snap, ok := after.Snapshots["daily"]
			if !ok {
				t.Fatal("restart lost the operation's snapshot")
			}
			if published {
				if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(crashed.Snapshots["daily"], snap) {
					t.Fatalf("published operation cut again during settlement: before=%+v after=%+v", before, after)
				}
			} else if after.Current == nil || snap.Position == 0 || len(after.Snapshots) != 1 {
				t.Fatalf("intent-before-publish must complete exactly one snapshot publication: before=%+v after=%+v", before, after)
			}
			var outcome struct {
				Gen      uint64 `json:"headGen"`
				Position uint64 `json:"cutLSN"`
				Created  int64  `json:"createdNs"`
			}
			if err := json.Unmarshal(terminal.Result, &outcome); err != nil || outcome.Position != snap.Position || outcome.Created != snap.Meta.CreatedNs || outcome.Gen == 0 || published && outcome.Gen != crashed.Gen {
				t.Fatalf("settled receipt lost its original outcome: result=%s snapshot=%+v err=%v", terminal.Result, snap, err)
			}
			statusResp, err := client.Get("http://" + env.hosts["s1"].status + "/status/durable?volume=v1")
			if err != nil {
				t.Fatal(err)
			}
			var counters struct {
				ProcessID string
				Volumes   []struct {
					VolumeID   string
					HeadWrites map[string]uint64
				}
			}
			decodeErr = json.NewDecoder(io.LimitReader(statusResp.Body, 1<<20)).Decode(&counters)
			_ = statusResp.Body.Close()
			if statusResp.StatusCode != 200 || decodeErr != nil || counters.ProcessID == "" || len(counters.Volumes) != 1 || counters.Volumes[0].VolumeID != "v1" || counters.Volumes[0].HeadWrites == nil {
				t.Fatalf("missing typed restarted-process counters: %+v err=%v", counters, decodeErr)
			}
			wantCommits := uint64(1)
			if published {
				wantCommits = 0
			}
			if got := counters.Volumes[0].HeadWrites["commit"]; got != wantCommits {
				t.Fatalf("restart published %d cuts, want %d", got, wantCommits)
			}
			// Different live bytes make an erroneous second cut observable. The
			// original handle must still return its first result without HEAD writes.
			env.writeBlock(t, "s1", 0, pattern("op-image-B!!!!!!"))
			out, _ := env.h.command(t, "ops", "chunk", "snapshot", "--volume", "v1", "--status-addr", env.hosts["s1"].status, "--name", "daily", "--request-id", requestID)
			if !reflect.DeepEqual(after, boundary.head(t)) {
				t.Fatalf("retained operation performed a second cut: %s", out)
			}
		})
	}
}

func TestSnapshotOperationKillReceiptRejectsOrdinaryExit(t *testing.T) {
	if snapshotOperationWasKilled(nil) || snapshotOperationWasKilled(errors.New("timeout")) {
		t.Fatal("non-kill credited")
	}
	err := exec.Command("/bin/false").Run()
	if err == nil {
		t.Fatal("negative-control process did not fail")
	}
	if snapshotOperationWasKilled(err) {
		t.Fatalf("ordinary failing exit credited as SIGKILL: %v", err)
	}
}
