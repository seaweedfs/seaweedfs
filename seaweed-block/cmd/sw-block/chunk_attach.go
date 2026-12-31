package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// chunkAttach gives a named volume to one host. Its answer on stdout has the
// name and the identifier that this host logs in with, and with --nvme-login the
// secret; nothing else shows them.
func chunkAttach(args []string, stdout, stderr io.Writer) int {
	fs := chunkFlagSet("attach", stderr)
	volumeID := fs.String("volume", "", "the named volume")
	statusAddr := fs.String("status-addr", "", "blockvolume status address or URL (with --chunk-control-endpoint and --attach-rights)")
	at := fs.String("at", "", "the incarnation the request is aimed at, <id>,<epoch> as the volume's process prints it at its start")
	expect := fs.String("expect", "", "the current right as attach-show prints it, or none; any other is refused and nothing is done")
	host := fs.String("host", "", "a label for the host, 1 to 64 characters; for people only")
	timeout := fs.Duration("timeout", 30*time.Second, "how long to wait for the answer; the attach itself waits at most 5s for the last write of the host before")
	if err := parseChunkFlags(fs, args); err != nil {
		return chunkFail("attach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	if *volumeID == "" || *statusAddr == "" || *at == "" || *expect == "" || *host == "" || *timeout <= 0 {
		return chunkFail("attach", stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume, --status-addr, --at, --expect, --host and a positive --timeout are required", false)
	}
	body := namedTarget(map[string]any{"volumeID": *volumeID, "expect": *expect, "host": *host}, *at)
	return chunkPost("attach", *statusAddr, "/chunk/attach", *timeout, body, stdout, stderr)
}

// chunkAttachShow prints who has the volume now, without the host's name.
func chunkAttachShow(args []string, stdout, stderr io.Writer) int {
	const name = "attach-show"
	fs := chunkFlagSet(name, stderr)
	volumeID := fs.String("volume", "", "the named volume")
	statusAddr := fs.String("status-addr", "", "blockvolume status address or URL")
	timeout := fs.Duration("timeout", 30*time.Second, "how long to wait for the answer")
	if err := parseChunkFlags(fs, args); err != nil {
		return chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	if *volumeID == "" || *statusAddr == "" || *timeout <= 0 {
		return chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, "--volume, --status-addr and a positive --timeout are required", false)
	}
	base := *statusAddr
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/chunk/attach?"+url.Values{"volume": {*volumeID}}.Encode(), nil)
	if err != nil {
		return chunkFail(name, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI, err.Error(), false)
	}
	resp, err := answer.DoHTTP(chunkHTTPClient, req, answer.Unsent)
	if err != nil {
		return chunkResult(name, nil, err, stdout, stderr)
	}
	defer resp.Body.Close()
	var got struct {
		VolumeID  string `json:"volumeID,omitempty"`
		Right     string `json:"right"`
		Label     string `json:"label"`
		Door      string `json:"door"`
		Connected bool   `json:"connected"`
		Code      string `json:"code,omitempty"`
		Message   string `json:"message,omitempty"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, chunkResponseLimit)).Decode(&got); err != nil {
		return chunkFail(name, stdout, stderr, chunkExitFailed, codeInternalCLI, fmt.Sprintf("HTTP %d: %v", resp.StatusCode, err), false)
	}
	if resp.StatusCode != http.StatusOK {
		return chunkResult(name, nil, &chunkstore.CatalogError{Code: got.Code, Message: got.Message}, stdout, stderr)
	}
	return chunkResult(name, got, nil, stdout, stderr)
}
