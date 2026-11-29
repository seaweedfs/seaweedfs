package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
)

// A bounded writer is also used for existing command encoders and subprocesses.
type bundleBuffer struct{ buf bytes.Buffer }

func (b *bundleBuffer) Len() int                          { return b.buf.Len() }
func (b *bundleBuffer) Bytes() []byte                     { return b.buf.Bytes() }
func (b *bundleBuffer) String() string                    { return b.buf.String() }
func (b *bundleBuffer) WriteString(s string) (int, error) { return b.Write([]byte(s)) }

func (b *bundleBuffer) Write(p []byte) (int, error) {
	left := bundleSourceLimit - b.Len()
	if len(p) > left {
		n, _ := b.buf.Write(p[:left])
		return n, errors.New("source exceeds collection bound")
	}
	return b.buf.Write(p)
}
func (b *logBundle) addJSON(name string, v any, err error) {
	raw, e := json.Marshal(v)
	if err == nil {
		err = e
	}
	b.add(name, raw, err)
}
func (b *logBundle) collectStatus(ctx context.Context, s inspectionShell) {
	started := time.Now()
	cluster, err := readMasterClusterEvidence(ctx, s.master)
	ended := time.Now()
	b.addJSON("versions.json", map[string]string{"client": buildinfo.Version("sw-block"), "master": cluster.ProductRevision}, nil)
	b.addJSON("cluster.json", cluster, err)
	var check, diagnostic bundleBuffer
	code := s.checkObservation(ctx, &inspectionObservation{shell: s, cluster: cluster, masterErr: err, started: started, ended: ended}, "json", &check, &diagnostic, 32)
	var rows []inspectionResult
	checkErr := json.Unmarshal(check.Bytes(), &rows)
	if len(cluster.Volumes) > 32 {
		checkErr = errors.New("cluster checks limited to the first 32 volumes")
	}
	if code == 2 {
		checkErr = errors.New("cluster checks could not run")
	}
	for _, r := range rows {
		if r.Status == "not checked here" {
			checkErr = errors.New("some cluster checks were not checked here")
		}
	}
	b.add("cluster-check.json", check.Bytes(), checkErr)
	if err != nil {
		return
	}
	for i, v := range cluster.Volumes {
		if i >= 32 {
			b.add("remaining-volumes.json", nil, errors.New("volume inventory exceeds collection bound"))
			break
		}
		prefix := fmt.Sprintf("volume-%03d-", i+1)
		for _, route := range []struct{ suffix, path string }{{"status", "/status"}, {"durable", "/status/durable"}, {"nvme", "/status/nvme"}} {
			var raw json.RawMessage
			var e error
			if primaryInspectionHost(v) == "" || primaryInspectionHost(v) != s.serverID {
				e = fmt.Errorf("not checked here: run on %s", primaryInspectionHost(v))
			} else {
				e = s.readHolder(ctx, route.path, v.VolumeID, &raw)
			}
			b.add(prefix+route.suffix+".json", raw, e)
		}
		if s.filer == "" {
			b.add(prefix+"head.json", nil, errors.New("filer not configured for HEAD summary"))
			continue
		}
		if ctx.Err() != nil {
			b.add(prefix+"head.json", nil, ctx.Err())
			continue
		}
		// Reuse the admitted name resolution and read-only HEAD summary command.
		// The same caller context also bounds name resolution and store reads.
		remaining := s.timeout
		if end, ok := ctx.Deadline(); ok {
			remaining = time.Until(end)
		}
		var out, errout bundleBuffer
		code := chunkShowContext(ctx, []string{"--master", s.master, "--chunk-filer", s.filer, "--chunk-path", s.chunkPath, "--volume", v.VolumeID, "--timeout", remaining.String()}, &out, &errout)
		var e error
		if code != 0 {
			e = errors.New("HEAD summary unavailable")
			if errout.Len() > 0 {
				b.add(prefix+"head-diagnostic.txt", errout.Bytes(), nil)
			}
		}
		if !json.Valid(out.Bytes()) {
			b.add(prefix+"head.json", nil, errors.New("HEAD summary did not return JSON"))
		} else {
			b.add(prefix+"head.json", out.Bytes(), e)
		}
	}
}

var _ io.Writer = (*bundleBuffer)(nil)
