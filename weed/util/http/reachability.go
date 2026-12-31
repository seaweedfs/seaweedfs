package http

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
)

// unreachableRetryInterval is how long a server that failed to answer is tried
// last before it is probed again.
const unreachableRetryInterval = 30 * time.Second

// reachabilityProbeTimeout bounds the background request that checks whether
// an unanswering server is back.
const reachabilityProbeTimeout = 5 * time.Second

type unanswered struct {
	at   time.Time
	addr string
}

// unreachable maps a host, and a machine whose dial got no answer, to its last
// failure. A dead replica sits in the location list of every volume it held,
// so this is kept per host rather than per volume.
var unreachable sync.Map

// machineKey keys a machine apart from a host without an explicit port.
type machineKey string

var probes sync.WaitGroup

// recordUnreachable keys a failure by machine when the dial never reached it,
// so every server on a powered-off node is tried last after one failure.
func recordUnreachable(host string, err error) {
	failure := unanswered{at: time.Now(), addr: host}
	machine := machineOf(host)
	unreachable.Store(host, failure)
	if hostDown(err) {
		unreachable.Store(machine, failure)
	} else if connRefused(err) {
		unreachable.Delete(machine)
	}
}

// recordReachable clears the machine verdict too, but a sibling port that
// failed on its own stays last until it answers.
func recordReachable(host string) {
	unreachable.Delete(host)
	unreachable.Delete(machineOf(host))
}

type httpClientKey struct{}

// WithHttpClient makes the reads under ctx use client instead of the global
// one. A nil client leaves ctx as it is.
func WithHttpClient(ctx context.Context, client *util_http_client.HTTPClient) context.Context {
	if client == nil {
		return ctx
	}
	return context.WithValue(ctx, httpClientKey{}, client)
}

// DoRecordingReachability sends a read and records whether its host answered,
// for ReachableFirst. A read cut by its own context says nothing about the host.
func DoRecordingReachability(req *http.Request) (*http.Response, error) {
	client, ok := req.Context().Value(httpClientKey{}).(*util_http_client.HTTPClient)
	if !ok {
		client = GetGlobalHttpClient()
	}
	resp, err := client.Do(req)
	if err != nil {
		if req.Context().Err() == nil {
			recordUnreachable(req.URL.Host, err)
		}
		return nil, err
	}
	recordReachable(req.URL.Host)
	return resp, nil
}

// hostDown reports whether a dial got no answer from the machine at all, unlike
// a refused connection, which shows the machine is up.
func hostDown(err error) bool {
	var opErr *net.OpError
	if !errors.As(err, &opErr) || opErr.Op != "dial" {
		return false
	}
	return opErr.Timeout() || noRoute(err)
}

// damagedRetryInterval is how long a copy of a chunk that seems damaged is asked
// last.
const damagedRetryInterval = 10 * time.Minute

// damaged maps the url of such a copy to when it was found.
var damaged sync.Map

func recordDamaged(url string) {
	damaged.Range(func(url, at any) bool {
		if time.Since(at.(time.Time)) >= damagedRetryInterval {
			damaged.CompareAndDelete(url, at) // it may have been found again
		}
		return true
	})
	damaged.Store(url, time.Now())
}

// clearDamaged takes the url off the list, unless it was found damaged after since.
func clearDamaged(url string, since time.Time) {
	if at, found := damaged.Load(url); found && at.(time.Time).Before(since) {
		damaged.CompareAndDelete(url, at)
	}
}

func isDamaged(url string) bool {
	at, found := damaged.Load(url)
	return found && time.Since(at.(time.Time)) < damagedRetryInterval
}

// ReachableFirst orders urls so that hosts which recently failed to answer, and
// copies that seem damaged, come last, keeping the order within each group. Once
// the retry interval has passed, such a host is probed in the background rather
// than by a read, so a dead replica never costs a read the dial timeout again.
func ReachableFirst(urls []string) []string {
	var reachable, failed []string
	for _, u := range urls {
		if isUnanswering(hostOf(u)) || isDamaged(u) {
			failed = append(failed, u)
		} else {
			reachable = append(reachable, u)
		}
	}
	if failed == nil {
		return urls
	}
	return append(reachable, failed...)
}

// leavesUnanswering reports whether the servers that a read waits for did not
// answer other reads either, unlike the one at url. A read that starts now asks
// url first (see ReachableFirst), so this one may as well, on no budget: all the
// reads that wait for a server when it hangs are more than a budget holds, and no
// other reads fill it once every reader waits.
func leavesUnanswering(waitsFor []string, url string) bool {
	for _, u := range waitsFor {
		if !isUnanswering(hostOf(u)) {
			return false
		}
	}
	// last, as other reads may just have found out about both
	return !isUnanswering(hostOf(url))
}

func isUnanswering(host string) bool {
	for _, key := range [2]any{host, machineOf(host)} {
		v, found := unreachable.Load(key)
		if !found {
			continue
		}
		failure := v.(unanswered)
		if time.Since(failure.at) >= unreachableRetryInterval &&
			unreachable.CompareAndSwap(key, failure, unanswered{at: time.Now(), addr: failure.addr}) {
			probes.Go(func() { probeReachability(failure.addr) })
		}
		return true
	}
	return false
}

// probeReachability asks for response headers, not just a connection, so a
// server that accepts but never answers stays last.
func probeReachability(addr string) {
	ctx, cancel := context.WithTimeout(context.Background(), reachabilityProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "http://"+addr+"/status", nil)
	if err == nil {
		var resp *http.Response
		if resp, err = GetGlobalHttpClient().Do(req); err == nil {
			resp.Body.Close()
			recordReachable(addr)
			return
		}
	}
	recordUnreachable(addr, err)
}

func hostOf(rawUrl string) string {
	parsed, err := url.Parse(rawUrl)
	if err != nil {
		return ""
	}
	return parsed.Host
}

func machineOf(host string) machineKey {
	if machine, _, err := net.SplitHostPort(host); err == nil {
		return machineKey(machine)
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	return machineKey(host)
}
