package main

import (
	"bytes"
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
//
// replay, when set (a relative --expires), reads the expiry the original
// request recorded within the time it is given: an operation_conflict answer
// is then resent once with it, inside the same admission deadline, or
// answers outcome_unknown when it cannot be read or no time is left to send
// it. Progress goes to stderr as it happens; only the machine answer on
// stdout is held until a conflict is ruled out.
func chunkObserveSnapshot(addr string, timeout time.Duration, body map[string]any, noWait bool, stdout, stderr io.Writer, replay ...func(time.Duration) (int64, error)) int {
	deadline := time.Now().Add(timeout)
	var a snapshotCLIAdmission
	var admOut bytes.Buffer
	code := chunkPostLoop("snapshot", addr, "/chunk/snapshot", timeout, body, &admOut, stderr, &a)
	if code != 0 && len(replay) > 0 && replay[0] != nil {
		var e chunkErrBody
		if json.Unmarshal(admOut.Bytes(), &e) == nil && e.Code == "operation_conflict" {
			requestID, _ := body["requestID"].(string)
			expiry, err := replay[0](time.Until(deadline))
			if err != nil {
				return snapshotReplayUnknown(requestID, err, stdout, stderr)
			}
			left := time.Until(deadline)
			if left < chunkMinRequest() {
				return snapshotReplayUnknown(requestID, fmt.Errorf("--timeout %s passed before the resend", timeout), stdout, stderr)
			}
			fmt.Fprintf(stderr, "sw-block ops chunk snapshot: request %s was sent before; resending it with its recorded expiry %d\n", requestID, expiry)
			body["expiresAtNs"] = expiry
			return chunkObserveSnapshot(addr, left, body, noWait, stdout, stderr)
		}
	}
	if code != 0 {
		snapshotExistsHint(addr, body, admOut.Bytes(), stderr)
	}
	if err := writeAll(stdout, admOut.Bytes()); err != nil {
		fmt.Fprintf(stderr, "sw-block ops chunk snapshot: write the result: %v\n", err)
		if code != 0 {
			return code // the admission's own answer (outcome_unknown included) stands
		}
		return chunkExitFailed
	}
	if code != 0 || !a.Accepted {
		return code
	}
	if noWait {
		if err := writeAll(stdout, a.Raw); err != nil {
			return chunkExitFailed
		}
		return 0
	}
	// Until a handle is validated, retain only the original admission identity.
	// An unsafe Location is never a recovery address and must not be followed.
	recovery := "retry with --request-id " + a.Answer.ID + " against the original status address"
	unobserved := func(err error) int {
		err = fmt.Errorf("snapshot operation %s: %s: %w", a.Answer.ID, recovery, err)
		return chunkResult("snapshot", nil, answer.Rekind(answer.Record(answer.PossiblyAdmitted, err), answer.Connection), stdout, stderr)
	}
	if a.Answer.State == "succeeded" {
		if len(a.Answer.Result) == 0 || !json.Valid(a.Answer.Result) {
			return unobserved(fmt.Errorf("operation has no result"))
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
		return unobserved(fmt.Errorf("invalid original operation origin"))
	}
	loc, err := url.Parse(a.Location)
	if err != nil {
		return unobserved(fmt.Errorf("invalid operation handle URI"))
	}
	handle := origin.ResolveReference(loc)
	if handle.Scheme != origin.Scheme || handle.Host != origin.Host || handle.User != nil {
		return unobserved(fmt.Errorf("operation handle changed origin"))
	}
	recovery = "status at " + handle.String() + "; " + recovery
	// A failed handle read says nothing definite about the admitted POST.
	// Keep its identity and recovery contract even for a definite GET refusal.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	for {
		callCtx, cancel := context.WithTimeout(ctx, min(timeout, 2*time.Second))
		req, err := http.NewRequestWithContext(callCtx, http.MethodGet, handle.String(), nil)
		if err != nil {
			cancel()
			return unobserved(fmt.Errorf("invalid operation status request"))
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
		if err != nil {
			return unobserved(err)
		}
		if current.ID != a.Answer.ID {
			return unobserved(fmt.Errorf("operation status changed identity"))
		}
		switch current.State {
		case "succeeded":
			if len(current.Result) == 0 || !json.Valid(current.Result) {
				return unobserved(fmt.Errorf("operation has no result"))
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
			return unobserved(fmt.Errorf("unknown operation state"))
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return unobserved(ctx.Err())
		case <-timer.C:
		}
	}
}
