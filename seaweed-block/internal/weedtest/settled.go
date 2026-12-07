package weedtest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// MasterSettled reports why the weed master at masterHTTP (host:port) is
// not settled, or "" when it is: it reports a leader and its topology
// lists a data node in every rack of racks. A witness that judges the
// store's answers starts only on a settled master: a call that waits out
// its deadline before then is setup, not evidence. Each request ends by
// ctx's deadline, and by 5 s.
func MasterSettled(ctx context.Context, masterHTTP string, racks []string) string {
	get := func(path string) ([]byte, string) {
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(rctx, http.MethodGet, "http://"+masterHTTP+path, nil)
		if err != nil {
			return nil, fmt.Sprintf("%s: %v", path, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, fmt.Sprintf("%s: %v", path, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return nil, fmt.Sprintf("%s: %v", path, err)
		}
		return b, ""
	}
	cs, why := get("/cluster/status")
	if why != "" {
		return "cluster status " + why
	}
	ds, why := get("/dir/status")
	if why != "" {
		return "dir status " + why
	}
	return settledFrom(cs, ds, racks)
}

// settledFrom is MasterSettled's decision from the master's /cluster/status
// and /dir/status bodies.
func settledFrom(clusterStatus, dirStatus []byte, racks []string) string {
	var cs struct{ Leader string }
	if err := json.Unmarshal(clusterStatus, &cs); err != nil {
		return fmt.Sprintf("cluster status unreadable: %v", err)
	}
	if cs.Leader == "" {
		return "the master reports no leader yet"
	}
	var ds struct {
		Topology *struct {
			DataCenters []struct {
				Racks []struct {
					ID        string            `json:"Id"`
					DataNodes []json.RawMessage `json:"DataNodes"`
				}
			}
		}
	}
	if err := json.Unmarshal(dirStatus, &ds); err != nil || ds.Topology == nil {
		return fmt.Sprintf("dir status unreadable: %v", err)
	}
	listed := map[string]bool{}
	for _, dc := range ds.Topology.DataCenters {
		for _, r := range dc.Racks {
			if len(r.DataNodes) > 0 {
				listed[r.ID] = true
			}
		}
	}
	var missing []string
	for _, r := range racks {
		if !listed[r] {
			missing = append(missing, r)
		}
	}
	if len(missing) > 0 {
		return "the topology lists no data node in " + strings.Join(missing, ", ")
	}
	return ""
}

// AwaitMasterSettled polls MasterSettled every 500 ms under one bound
// (BoundedPoll): "" when a check observed by the bound found the master
// settled, otherwise the named timeout and the last reason.
func AwaitMasterSettled(masterHTTP string, racks []string, bound time.Duration) string {
	last := "no check finished"
	p := BoundedPoll(time.Now().Add(bound), time.Now, time.Sleep, func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		why := MasterSettled(ctx, masterHTTP, racks)
		cancel()
		return time.Time{}, func() (bool, time.Duration) {
			last = why
			return why == "", 500 * time.Millisecond
		}
	})
	if p.OK {
		return ""
	}
	return p.Why + "; last: " + last
}
