package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"time"
)

type snapshotCLIAnswer struct {
	ID      string          `json:"operation_id"`
	State   string          `json:"state"`
	Result  json.RawMessage `json:"result,omitempty"`
	Message string          `json:"message,omitempty"`
	Code    string          `json:"code,omitempty"`
}

type snapshotCLIAdmission struct {
	Answer   snapshotCLIAnswer
	Raw      []byte
	Location string
	Accepted bool
}

// The admission retry uses the existing request loop and the same body. Once
// admitted, observation only GETs the returned handle; interrupt ends the
// observer, never the server operation. A synchronous answer (a holder
// older than this release) is an unknown outcome.
func chunkObserveSnapshot(addr string, timeout time.Duration, body map[string]any, noWait bool, stdout, stderr io.Writer) int {
	var a snapshotCLIAdmission
	code := chunkPostLoop("snapshot", addr, "/chunk/snapshot", timeout, body, stdout, stderr, &a)
	if code != 0 || !a.Accepted {
		return code
	}
	if noWait {
		if err := writeAll(stdout, a.Raw); err != nil {
			return chunkExitFailed
		}
		return 0
	}
	if a.Answer.State == "succeeded" {
		if len(a.Answer.Result) == 0 || !json.Valid(a.Answer.Result) {
			return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, "operation has no result", false)
		}
		if err := writeAll(stdout, a.Answer.Result); err != nil {
			return chunkExitFailed
		}
		return 0
	}
	base := addr
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	origin, err := url.Parse(base)
	if err != nil {
		return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeBadRequestCLI, err.Error(), false)
	}
	loc, err := url.Parse(a.Location)
	if err != nil {
		return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, "invalid operation handle URI", false)
	}
	handle := origin.ResolveReference(loc)
	if handle.Scheme != origin.Scheme || handle.Host != origin.Host || handle.User != nil {
		return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, "operation handle changed origin", false)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	for {
		callCtx, cancel := context.WithTimeout(ctx, min(timeout, 2*time.Second))
		req, err := http.NewRequestWithContext(callCtx, http.MethodGet, handle.String(), nil)
		if err != nil {
			cancel()
			return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, err.Error(), false)
		}
		resp, err := answer.DoHTTP(chunkHTTPClient, req, answer.PossiblyAdmitted)
		var current snapshotCLIAnswer
		if err == nil {
			err = json.NewDecoder(io.LimitReader(resp.Body, chunkResponseLimit+1)).Decode(&current)
			_ = resp.Body.Close()
			if resp.StatusCode != 200 {
				err = answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("operation status HTTP %d", resp.StatusCode))
			}
		}
		cancel()
		if ctx.Err() != nil {
			fmt.Fprintf(stderr, "snapshot observation interrupted; resume with --request-id %s\n", a.Answer.ID)
			return chunkExitFailed
		}
		if err != nil {
			return chunkResult("snapshot", nil, err, stdout, stderr)
		}
		if current.ID != a.Answer.ID {
			return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, "operation status changed identity", false)
		}
		switch current.State {
		case "succeeded":
			if len(current.Result) == 0 || !json.Valid(current.Result) {
				return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, "operation has no result", false)
			}
			if err := writeAll(stdout, current.Result); err != nil {
				return chunkExitFailed
			}
			return 0
		case "refused":
			message := current.Message
			if message == "" {
				message = "snapshot operation refused"
			}
			return chunkFail("snapshot", stdout, stderr, chunkExitFailed, current.Code, message, false)
		case "stalled":
			return chunkFail("snapshot", stdout, stderr, chunkExitFailed, "no_progress", "snapshot stalled; repeat with --request-id "+a.Answer.ID, true)
		case "accepted", "running":
		default:
			return chunkFail("snapshot", stdout, stderr, chunkExitFailed, codeInternalCLI, "unknown operation state", false)
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return chunkExitFailed
		case <-timer.C:
		}
	}
}
