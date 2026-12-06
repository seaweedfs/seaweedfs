//go:build subprocess && chunkstore_integration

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
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

// A rack outage under a released SeaweedFS (no degraded volume growth): the
// chunk store asks for replication 020 (one copy in each of three racks) on
// three volume servers in rackA, rackB and rackC, and rackC's server is
// stopped. No 020 volume stays writable and none can be grown, so every
// chunk upload is refused while the guest keeps writing to its local WAL.
//
// Every outcome is the product's typed answer: guest I/O over NVMe/TCP, the
// holder's /chunk/cut and /chunk/detach HTTP status and answer code, HEAD as
// "ops chunk show" reads it, and orphans as "ops chunk verify --orphans"
// reports them. Asserted (the model's hard claims): the cut asked for during
// the outage does not succeed; the plain detach during the outage does not
// succeed and answers a typed detach answer; HEAD's committed image (current
// root and position) is unchanged from the last successful cut. Recorded,
// one grep-able "E9-OUTAGE step N" line per step: guest write and flush
// latency before and during the outage, the cut's and the detach's answer
// and time to it, HEAD, and the orphan count.
//
// The cut and the detach run with a 90 s no-progress window (timeoutMs on
// the request, as "ops chunk cut --timeout 90s" sends it), not the 5 min
// default. Per-attempt upload timing (the 30 s CutRequestTimeout of each
// chunk upload) has no typed surface; only the final answer is observed.
//
// About 6-9 minutes: go test -timeout 30m.
const (
	e9Window      = 90 * time.Second
	e9IOBound     = 20 * time.Second // one guest command's answer bound
	e9AnswerBound = 8 * time.Minute  // a cut or detach must answer within this
)

func TestE9RackOutageOnAReleasedStore(t *testing.T) {
	racks := []string{"rackA", "rackB", "rackC"}
	var vols []weedtest.Volume
	for _, r := range racks {
		vols = append(vols, weedtest.Volume{DataCenter: "dc1", Rack: r, Max: 16})
	}
	cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, Volumes: vols})
	// The harness's readiness probe asks for the default placement; wait
	// until a 020 placement is writable too (every server registered).
	probe, err := chunkstore.DialSWFS(chunkstore.SWFSConfig{FilerGRPC: cluster.filerGRPC, Collection: "swblock", Replication: "020", AssignPath: "/swblock/vols/probe"})
	if err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(60 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := probe.Put(ctx, []byte("probe-020"))
		cancel()
		if err == nil {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("no 020 placement writable within 60s of the cluster start: %v", err)
		}
	}
	_ = probe.Close()
	// No mutual TLS: the test speaks to the holder's chunk control over HTTP.
	env := startHandoffEnvOnCluster(t, 1, nil, nil, false, cluster)
	env.volExtra = []string{"--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off", "--chunk-replication", "020"}
	holder := env.start(t, "blockvolume-e9", "s1")
	env.adopt(t, holder, "s1")
	status := env.hosts["s1"].status

	head := func() layoutHeadRecord {
		out, _ := env.h.command(t, env.chunkShow()...)
		hd, err := parseLayoutHead(out)
		if err != nil {
			t.Fatal(err)
		}
		return hd
	}
	image := func(h layoutHeadRecord) string { return fmt.Sprintf("%s@%d", h.Current, h.Position) }

	// 1. A volume with a committed image: baseline written, one cut.
	env.writeCutCrashImage(t, 'A')
	baseCut := e9Handle(t, status, "/chunk/cut", map[string]any{"volumeID": "v1", "timeoutMs": e9Window.Milliseconds()})
	if baseCut.status != http.StatusOK {
		t.Fatalf("baseline cut with every rack up: HTTP %d %s: %s", baseCut.status, baseCut.code, baseCut.message)
	}
	h1 := head()
	if h1.State != "" || len(h1.Current) == 0 || string(h1.Current) == "null" {
		t.Fatalf("baseline HEAD %+v: want a live HEAD with a committed image", h1)
	}
	orphans1 := e9Orphans(t, env)
	t.Logf("E9-OUTAGE step 1 baseline cut HTTP %d in %s; HEAD gen=%d epoch=%d position=%d state=%q image=%s; orphans=%s",
		baseCut.status, baseCut.at.Round(time.Millisecond), h1.Gen, h1.Epoch, h1.Position, h1.State, image(h1), orphans1)

	// 2. Guest write latency with every rack up.
	before := e9GuestLoad(t, env, 20*time.Second, 'B')
	t.Logf("E9-OUTAGE step 2 racks up %s", before)

	// 3. rackC's server stops; guest write latency during the outage.
	cluster.stopProc(t, w4VolumeProc(len(racks)-1))
	downAt := time.Now()
	during := e9GuestLoad(t, env, 60*time.Second, 'C')
	t.Logf("E9-OUTAGE step 3 rackC down %s", during)

	// 4. A cut during the outage.
	cut := e9Handle(t, status, "/chunk/cut", map[string]any{"volumeID": "v1", "timeoutMs": e9Window.Milliseconds()})
	t.Logf("E9-OUTAGE step 4 cut window=%s: HTTP %d code=%q retryable=%v after %s (outage age %s): %s",
		e9Window, cut.status, cut.code, cut.retryable, cut.at.Round(time.Millisecond), time.Since(downAt).Round(time.Second), firstLine(cut.message))
	if cut.status == http.StatusOK {
		t.Fatalf("step 4: a cut succeeded while no 020 placement can be written (HEAD gen %v)", cut.headGen)
	}
	if cut.status == 0 {
		t.Fatalf("step 4: the cut gave no typed answer within %s", e9AnswerBound)
	}

	// 5. A plain detach during the outage.
	detach := e9Handle(t, status, "/chunk/detach", map[string]any{"volumeID": "v1", "plain": true, "timeoutMs": e9Window.Milliseconds()})
	t.Logf("E9-OUTAGE step 5 plain detach window=%s: HTTP %d code=%q retryable=%v after %s: %s",
		e9Window, detach.status, detach.code, detach.retryable, detach.at.Round(time.Millisecond), firstLine(detach.message))
	switch {
	case detach.status == http.StatusOK:
		t.Fatalf("step 5: a plain detach succeeded while no 020 placement can be written (HEAD gen %v)", detach.headGen)
	case detach.status == 0:
		t.Fatalf("step 5: the plain detach gave no typed answer within %s", e9AnswerBound)
	case detach.code != "detach_aborted" && detach.code != "outcome_unknown" && detach.code != "plain_detach_busy":
		t.Fatalf("step 5: the plain detach answered HTTP %d %q, not a typed detach answer (detach_aborted, outcome_unknown, plain_detach_busy)", detach.status, detach.code)
	}

	// 6. HEAD's committed image is the baseline's; orphans recorded.
	h6 := head()
	orphans6 := e9Orphans(t, env)
	t.Logf("E9-OUTAGE step 6 HEAD gen=%d epoch=%d position=%d state=%q image=%s (baseline gen=%d image=%s); orphans=%s (baseline %s)",
		h6.Gen, h6.Epoch, h6.Position, h6.State, image(h6), h1.Gen, image(h1), orphans6, orphans1)
	if image(h6) != image(h1) {
		t.Fatalf("step 6: HEAD's committed image moved during the outage: %s -> %s", image(h1), image(h6))
	}
}

// e9Answer is the holder's final answer to one handle (a cut or a plain
// detach): its HTTP status (0: none within e9AnswerBound) and answer code
// ("ok" for a 200).
type e9Answer struct {
	status    int
	code      string
	message   string
	retryable bool
	headGen   *uint64
	at        time.Duration
}

// e9Handle starts a handle at route on the holder's status address and
// reads it by its id on /chunk/cut until it answers other than in_progress,
// as "ops chunk cut" and "ops chunk detach --plain" do, keeping the HTTP
// status the CLI does not print.
func e9Handle(t *testing.T, addr, route string, body map[string]any) e9Answer {
	t.Helper()
	start := time.Now()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	// The admission holds its reply up to the handle's window.
	client := &http.Client{Timeout: e9Window + time.Minute}
	type reply struct {
		Code      string  `json:"code"`
		Message   string  `json:"message"`
		CutID     string  `json:"cutID"`
		Retryable bool    `json:"retryable"`
		HeadGen   *uint64 `json:"headGen"`
	}
	read := func(resp *http.Response) (reply, error) {
		defer resp.Body.Close()
		var r reply
		b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return r, err
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return r, fmt.Errorf("HTTP %d answer is not JSON: %q", resp.StatusCode, b)
		}
		return r, nil
	}
	resp, err := client.Post("http://"+addr+route, "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("%s admission: %v", route, err)
	}
	httpStatus := resp.StatusCode
	r, err := read(resp)
	if err != nil {
		t.Fatalf("%s admission: %v", route, err)
	}
	id := r.CutID
	for httpStatus == http.StatusAccepted && r.Code == "in_progress" {
		if id == "" {
			t.Fatalf("%s: in_progress without a handle id", route)
		}
		if time.Since(start) > e9AnswerBound {
			return e9Answer{code: "no_answer", message: "still in_progress", at: time.Since(start)}
		}
		time.Sleep(time.Second)
		q := url.Values{"volumeID": {"v1"}, "cutID": {id}}
		resp, err := client.Get("http://" + addr + "/chunk/cut?" + q.Encode())
		if err != nil {
			t.Fatalf("%s: read handle %s: %v", route, id, err)
		}
		httpStatus = resp.StatusCode
		if r, err = read(resp); err != nil {
			t.Fatalf("%s: read handle %s: %v", route, id, err)
		}
	}
	a := e9Answer{status: httpStatus, code: r.Code, message: r.Message, retryable: r.Retryable, headGen: r.HeadGen, at: time.Since(start)}
	if httpStatus == http.StatusOK {
		a.code = "ok"
	}
	return a
}

// e9GuestLoad writes 4 KiB blocks over NVMe/TCP for d, a flush after every
// 8 writes, and summarises each command's latency. A command that does not
// answer within e9IOBound ends the load (its connection is unusable).
func e9GuestLoad(t *testing.T, env *handoffEnv, d time.Duration, img byte) string {
	t.Helper()
	c := dialNVMe(t, env.hosts["s1"].nvme, plannedHandoffNQN)
	defer c.close()
	var writes, flushes []time.Duration
	var errs, timeouts int
	var firstErr error
	op := func(f func() error) (time.Duration, error) {
		start := time.Now()
		_ = c.io.SetDeadline(start.Add(e9IOBound))
		err := f()
		return time.Since(start), err
	}
	end := time.Now().Add(d)
	for n := 0; time.Now().Before(end); n++ {
		ch, i := (n/cutCrashPer)%cutCrashChunks, n%cutCrashPer
		lba := uint64(ch*ladderChunkBlocks + i)
		took, err := op(func() error { return c.tryWrite(lba, cutCrashBlock(img, lba)) })
		if err == nil {
			writes = append(writes, took)
		}
		if err == nil && n%8 == 7 {
			took, err = op(c.tryFlush)
			if err == nil {
				flushes = append(flushes, took)
			}
		}
		if err != nil {
			errs++
			if firstErr == nil {
				firstErr = err
			}
			var ne interface{ Timeout() bool }
			if errors.As(err, &ne) && ne.Timeout() {
				timeouts++
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return fmt.Sprintf("guest load %s: writes %s; flushes %s; errors %d (timeouts %d) first error %v",
		d, e9Latency(writes), e9Latency(flushes), errs, timeouts, firstErr)
}

func e9Latency(ds []time.Duration) string {
	if len(ds) == 0 {
		return "n=0"
	}
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	p := func(q int) time.Duration { return s[min(len(s)-1, len(s)*q/100)] }
	return fmt.Sprintf("n=%d p50=%s p99=%s max=%s", len(s), p(50).Round(time.Microsecond), p(99).Round(time.Microsecond), s[len(s)-1].Round(time.Microsecond))
}

// e9Orphans is "ops chunk verify --orphans" for v1: the count of the
// volume's own names no reachable root names, or why the pass did not
// complete.
func e9Orphans(t *testing.T, env *handoffEnv) string {
	t.Helper()
	args := []string{"ops", "chunk", "verify", "--master", env.h.masterAddr, "--volume", "v1", "--chunk-filer", env.cluster.filerGRPC,
		"--chunk-path", env.chunkPath, "--depth", "bindings", "--orphans", "--timeout", "2m"}
	out, errOut, rc := env.h.run(t, args...)
	var res struct {
		Complete       bool
		Incomplete     string
		OrphansChecked bool
		Findings       []struct{ Class, Path string }
		Code           string `json:"code"`
	}
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		return fmt.Sprintf("unreadable (exit %d: %s)", rc, firstLine(strings.TrimSpace(errOut)))
	}
	if res.Code != "" || !res.Complete || !res.OrphansChecked {
		return fmt.Sprintf("incomplete (exit %d code %q: %s)", rc, res.Code, res.Incomplete)
	}
	orphans, other := 0, 0
	for _, f := range res.Findings {
		if f.Class == "ORPHAN" {
			orphans++
		} else {
			other++
		}
	}
	return fmt.Sprintf("%d (other findings %d, exit %d)", orphans, other, rc)
}
