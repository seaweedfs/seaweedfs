package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
)

// A relative --expires is turned into an absolute expiry once, when the
// command starts, and printed with the request id. A replay passes that value
// as --expires-at-ns, so its body is byte-identical and the holder's
// fingerprint check alone decides. A replay with a relative --expires computes
// another value, which the holder refuses as a changed request
// (operation_conflict); the command then names the flag, the printed value to
// replay with and where to read it if that print is lost. It never resends.

// snapshotRelativeConflictLine follows an operation_conflict answer to a
// command with a relative --expires with the replay that matches the
// original.
func snapshotRelativeConflictLine(code int, answer []byte, statusAddr, volumeID, name, requestID string, stderr io.Writer) {
	var e chunkErrorReply
	if code == 0 || json.Unmarshal(answer, &e) != nil || e.Code != "operation_conflict" {
		return
	}
	base := statusAddr
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	list := strings.TrimRight(base, "/") + "/chunk/snapshots?" + url.Values{"volume": {volumeID}, "prefix": {name}}.Encode()
	fmt.Fprintf(stderr, "sw-block ops chunk snapshot: request %s may have been sent before with another expiry: a relative --expires "+
		"computes a new one on every run, so the absolute expiry this run printed is this attempt's, not the original's; replay with "+
		"--request-id %s --expires-at-ns N, where N is the absolute expiry the first run printed ('request id %s: this attempt's "+
		"absolute expiry is N'), and the other original flags; if that print is lost, N is the expiresAtNs of the entry "+
		"named %s whose operationID is %s in the holder's snapshot list (GET %s)\n", requestID, requestID, requestID, name, requestID, list)
}
