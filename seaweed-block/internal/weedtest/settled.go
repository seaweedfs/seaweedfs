package weedtest

import (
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
// its deadline before then is setup, not evidence.
func MasterSettled(masterHTTP string, racks []string) string {
	get := func(path string) ([]byte, string) {
		cl := http.Client{Timeout: 5 * time.Second}
		resp, err := cl.Get("http://" + masterHTTP + path)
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

// AwaitMasterSettled polls MasterSettled every 500 ms until it is settled
// or bound passes: "" when settled, otherwise the last reason.
func AwaitMasterSettled(masterHTTP string, racks []string, bound time.Duration) string {
	end := time.Now().Add(bound)
	for {
		why := MasterSettled(masterHTTP, racks)
		if why == "" || !time.Now().Before(end) {
			return why
		}
		time.Sleep(500 * time.Millisecond)
	}
}
