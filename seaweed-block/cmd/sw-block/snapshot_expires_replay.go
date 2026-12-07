package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// A relative --expires is turned into an absolute expiry once, when the
// command starts; every idempotency-key input is fixed at the first send. A
// later run of the same request id with the same relative --expires computes
// a different absolute value, so the holder refuses it as a changed request
// (operation_conflict). Such a run then reads the expiry the original
// request recorded, from the holder's snapshot list (the published entry
// whose operationID is this request id), and resends once with it. When that
// cannot be read (not published yet, published by another request, or a
// holder that does not report operation ids), the answer is outcome_unknown
// with the recovery line: never a new expiry.

// snapshotRecordedExpiry is the expiry the snapshot name recorded for the
// operation with requestID, as the holder at statusAddr lists it.
func snapshotRecordedExpiry(statusAddr, volumeID, name, requestID string, timeout time.Duration) (int64, error) {
	base := statusAddr
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	q := url.Values{"volume": {volumeID}, "prefix": {name}}
	ctx, cancel := context.WithTimeout(context.Background(), min(timeout, chunkReadBound()))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/chunk/snapshots?"+q.Encode(), nil)
	if err != nil {
		return 0, err
	}
	resp, err := answer.DoHTTP(chunkHTTPClient, req, answer.PossiblyAdmitted)
	if err != nil {
		return 0, fmt.Errorf("read the snapshot list: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil || resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("read the snapshot list: HTTP %d %v", resp.StatusCode, err)
	}
	var list chunkstore.SnapshotListBody
	if err := json.Unmarshal(raw, &list); err != nil {
		return 0, fmt.Errorf("read the snapshot list: %w", err)
	}
	for _, s := range list.Snapshots {
		if s.Name != name {
			continue
		}
		switch {
		case s.OperationID == "":
			return 0, errors.New("the holder does not report which request published this snapshot (an older holder, or a snapshot named without an operation)")
		case s.OperationID != requestID:
			return 0, fmt.Errorf("snapshot %q was published by another request", name)
		case s.ExpiresAtNs == 0:
			return 0, fmt.Errorf("snapshot %q records no expiry", name)
		}
		return s.ExpiresAtNs, nil
	}
	return 0, fmt.Errorf("snapshot %q is not published yet", name)
}

// snapshotReplayUnknown is the outcome_unknown answer of a replay whose
// original expiry cannot be read, with the recovery line.
func snapshotReplayUnknown(requestID string, why error, stdout, stderr io.Writer) int {
	err := fmt.Errorf("request %s was sent before with another expiry and its recorded expiry cannot be read (%v); "+
		"rerun with --request-id %s --expires-at-ns <the original absolute expiry> (the one printed by the first run, "+
		"or Meta.ExpiresNs of the snapshot whose Meta.Operation.id is %s in `sw-block ops chunk show`); never with a new --expires; "+
		"the holder recognises a replay only while its original receipt is still retained: receipts live in a bounded %d-slot index, "+
		"and when a new request needs room the oldest finished receipt is evicted, after which the same id is a new request",
		requestID, why, requestID, requestID, chunkstore.SnapshotOperationsRetained)
	return chunkResult("snapshot", nil, answer.Rekind(answer.Record(answer.PossiblyAdmitted, err), answer.Connection), stdout, stderr)
}

// snapshotExistsHint follows a snapshot_exists answer to a request with an id
// with how to tell whether the snapshot is that request's own: a replay
// after the original's receipt retired is a new request, which the kept
// snapshot refuses.
func snapshotExistsHint(statusAddr string, body map[string]any, answerBody []byte, stderr io.Writer) {
	var e chunkErrBody
	requestID, _ := body["requestID"].(string)
	if requestID == "" || json.Unmarshal(answerBody, &e) != nil || e.Code != chunkstore.CodeSnapshotExists {
		return
	}
	volumeID, _ := body["volumeID"].(string)
	name, _ := body["name"].(string)
	fmt.Fprintf(stderr, "sw-block ops chunk snapshot: snapshot %q exists; it is request %s's own when the holder's list "+
		"(GET %s/chunk/snapshots?volume=%s&prefix=%s) gives it operationID %q: its receipt was evicted from the holder's bounded %d-slot index "+
		"(when a new request needs room, the oldest finished receipt goes), so the same id was a new request\n",
		name, requestID, strings.TrimRight(statusAddr, "/"), url.QueryEscape(volumeID), url.QueryEscape(name), requestID, chunkstore.SnapshotOperationsRetained)
}
