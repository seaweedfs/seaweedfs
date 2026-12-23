package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/masterpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// ErrNotSingleFiler: block metadata needs one place that decides a
// compare-and-swap. Filers with a store of their own each serve the namespace
// from it and catch up on each other's changes asynchronously, and a filer's
// own locks do not hold on another, so a compare-and-swap on one filer does
// not exclude a concurrent writer on another. One filer is such a place, and
// so is a store that several filers share and that decides their conditional
// writes itself (storeChecksConditions). This is a startup census, not an
// ongoing fence: a filer added to the group later is not detected.
var ErrNotSingleFiler = errors.New("chunkstore: block metadata needs exactly one filer, or several on one store that checks conditional writes")

// storeChecksConditions is SeaweedFS's
// filer_pb.CapabilityStoreChecksConditions: the filer checks a conditional
// create, update or delete and applies it in one transaction of its store,
// which refuses it once another filer has changed the entry.
const storeChecksConditions = "store-checks-conditions"

// ErrSingleFilerWindowExpired labels an internal startup/progress budget.
// Callers must not use it for their own cancellation or absolute deadline.
var ErrSingleFilerWindowExpired = errors.New("chunkstore: single-filer internal window elapsed")

// singleFilerWait bounds the whole check; singleFilerRetry spaces the
// rounds and the filer's configuration reads; singleFilerAttempt bounds one
// call of a round, to a master or a listed filer, within the remaining time
// (vars for tests). A filer registers with the master only some
// seconds after it serves (14 s measured with a fresh filer), so "the
// target is not listed yet" is retried until the bound.
var (
	singleFilerWait    = 60 * time.Second
	singleFilerRetry   = time.Second
	singleFilerAttempt = 5 * time.Second
)

// CheckSingleFiler asks the filer for its masters and filer group, then
// requires every master to report the same leader. Only that leader's
// ListClusterNodes answer decides the census. The leader listing another
// filer refuses immediately, unless that one shares the target's store
// (sharedStore). Missing answers, leader disagreement and a leader listing
// without the target retry within the startup bound.
func (c *SWFS) CheckSingleFiler(ctx context.Context) error {
	ctx, cancel := context.WithTimeoutCause(ctx, singleFilerWait, ErrSingleFilerWindowExpired)
	defer cancel()
	// Every failure phase uses the same owned-context winner, including
	// retry pauses, master RPCs and a canceled target-address lookup.
	err := c.checkSingleFiler(ctx)
	if err == nil {
		return nil
	}
	err = singleFilerContextError(ctx, err)
	if !errors.Is(err, ErrNotSingleFiler) {
		return fmt.Errorf("%w: %w", ErrNotSingleFiler, err)
	}
	return err
}

func (c *SWFS) checkSingleFiler(ctx context.Context) error {
	cfg, err := c.filerConfiguration(ctx)
	if err != nil {
		return err
	}
	if len(cfg.GetMasters()) == 0 {
		return fmt.Errorf("%w: filer %s reports no master, cannot list its group", ErrNotSingleFiler, c.cfg.FilerGRPC)
	}
	// Validate the whole configured set before waiting for any master. A
	// malformed address cannot recover by retrying a census round.
	for _, master := range cfg.GetMasters() {
		if _, err := grpcAddress(master); err != nil {
			return fmt.Errorf("%w: master %s: %v; every master must answer, these did not: %s (rerun when they answer)", ErrNotSingleFiler, master, err, master)
		}
	}
	var tried, unanswered []string
	var observationErr error
	for {
		ok, err := c.singleFilerRound(ctx, cfg, &tried, &unanswered, &observationErr)
		if ok || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			missing := ""
			if len(unanswered) > 0 {
				missing = "; every master must answer, these did not: " + strings.Join(unanswered, ", ") + " (rerun when they answer)"
			}
			failure := fmt.Errorf("%w: could not confirm filer %s within %s: %s%s", ErrNotSingleFiler, c.cfg.FilerGRPC, singleFilerWait, strings.Join(tried, "; "), missing)
			if observationErr != nil {
				return fmt.Errorf("%w: %w", failure, observationErr)
			}
			return failure
		case <-time.After(singleFilerRetry):
		}
	}
}

// filerConfiguration reads the filer's masters and filer group. The filer
// may still be starting, so a read that never reached it is sent again
// within the bound; any other failure ends the census. Each read fails fast
// on a connection of its own, as the master calls do, so a refused
// certificate (the filer's or ours) is this read's own handshake failure and
// ends the census at once. A connection kept across reads would report an
// earlier handshake's failure instead, which says nothing about the
// certificate the filer serves now.
func (c *SWFS) filerConfiguration(ctx context.Context) (*filerpb.GetFilerConfigurationResponse, error) {
	for {
		cfg, err := readFilerConfiguration(ctx, c.cfg.FilerGRPC, c.tls)
		if err == nil {
			return cfg, nil
		}
		err = fmt.Errorf("%w: filer %s configuration: %w", ErrNotSingleFiler, c.cfg.FilerGRPC, err)
		if policy, check := answer.PolicyOf(err); check != nil || policy.Retry != answer.Resend || ctx.Err() != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(singleFilerRetry):
		}
	}
}

// readFilerConfiguration is one fail-fast read on a new connection.
func readFilerConfiguration(ctx context.Context, addr string, tls grpc.DialOption) (*filerpb.GetFilerConfigurationResponse, error) {
	conn, err := link.DialSeaweedFS(addr, tls)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return filerpb.NewSeaweedFilerClient(conn).GetFilerConfiguration(ctx, &filerpb.GetFilerConfigurationRequest{})
}

// singleFilerRound requires all configured masters to answer and agree.
// A follower's list cannot confirm or refuse the census: only the leader
// owns the registered filer list. Unknown views retry, never admit.
func (c *SWFS) singleFilerRound(ctx context.Context, cfg *filerpb.GetFilerConfigurationResponse, tried, unanswered *[]string, observationErr *error) (bool, error) {
	*observationErr = nil
	*tried, *unanswered = (*tried)[:0], (*unanswered)[:0]
	leader := ""
	reports := make(map[string]string)
	complete := true
	for _, m := range cfg.GetMasters() {
		addr, err := grpcAddress(m)
		if err != nil {
			*tried = append(*tried, fmt.Sprintf("%s: %v", m, err))
			*unanswered = append(*unanswered, m)
			complete = false
			continue
		}
		actx, cancel := context.WithTimeout(ctx, singleFilerAttempt)
		reported, err := masterLeader(actx, addr, c.tls)
		cancel()
		if certificateFailure(err) {
			return false, fmt.Errorf("%w: master %s: %w", ErrNotSingleFiler, addr, err)
		}
		if err != nil {
			*observationErr = err
			*tried = append(*tried, fmt.Sprintf("%s: leader report: %v", addr, err))
			*unanswered = append(*unanswered, addr)
			complete = false
			continue
		}
		reports[addr] = reported
		*tried = append(*tried, fmt.Sprintf("%s: leader %s", addr, reported))
		if leader == "" {
			leader = reported
		} else if leader != reported {
			complete = false
		}
	}
	if !complete || leader == "" || ctx.Err() != nil {
		return false, nil
	}
	// A seed list can omit the elected leader. It must answer for itself too.
	if _, ok := reports[leader]; !ok {
		actx, cancel := context.WithTimeout(ctx, singleFilerAttempt)
		own, err := masterLeader(actx, leader, c.tls)
		cancel()
		if certificateFailure(err) {
			return false, fmt.Errorf("%w: leader %s: %w", ErrNotSingleFiler, leader, err)
		}
		if err != nil || own != leader {
			if err != nil {
				*observationErr = err
			}
			*tried = append(*tried, fmt.Sprintf("leader %s self-report %q: %v", leader, own, err))
			return false, nil
		}
	}
	actx, cancel := context.WithTimeout(ctx, singleFilerAttempt)
	nodes, err := listFilers(actx, leader, cfg.GetFilerGroup(), c.tls)
	cancel()
	if certificateFailure(err) {
		return false, fmt.Errorf("%w: leader %s list: %w", ErrNotSingleFiler, leader, err)
	}
	if err != nil || ctx.Err() != nil {
		if err != nil {
			*observationErr = err
		}
		*tried = append(*tried, fmt.Sprintf("leader %s list: %v", leader, err))
		return false, nil
	}
	// The list is not authoritative if this master lost leadership while
	// answering. Confirm after the observation; a changed or unknown report
	// can only make us retry, never admit from a stale list.
	actx, cancel = context.WithTimeout(ctx, singleFilerAttempt)
	confirmed, err := masterLeader(actx, leader, c.tls)
	cancel()
	if certificateFailure(err) {
		return false, fmt.Errorf("%w: leader %s: %w", ErrNotSingleFiler, leader, err)
	}
	if err != nil || confirmed != leader || ctx.Err() != nil {
		if err != nil {
			*observationErr = err
		}
		*tried = append(*tried, fmt.Sprintf("leader %s after list reports %q: %v", leader, confirmed, err))
		return false, nil
	}
	switch {
	case len(nodes) == 1 && c.isTarget(ctx, nodes[0]):
		return ctx.Err() == nil, nil
	case len(nodes) == 1 && !slices.Contains(cfg.GetCapabilities(), storeChecksConditions):
		return false, fmt.Errorf("%w: leader %s lists filer %s in group %q, not the configured %s", ErrNotSingleFiler, leader, nodes[0], cfg.GetFilerGroup(), c.cfg.FilerGRPC)
	case len(nodes) > 0:
		return c.sharedStore(ctx, cfg, leader, nodes, tried, observationErr)
	default:
		*tried = append(*tried, leader+": lists no filer in group "+strconv.Quote(cfg.GetFilerGroup())+" yet")
		return false, nil
	}
}

// sharedStore decides a group with other filers than the target. They can
// stand in for one when they all keep their entries in one store, which each
// names by its id (signature), and that store decides their conditional
// writes. Every listed filer answers for itself. One that has another store or
// leaves the decision to its own locks refuses at once; one that does not
// answer leaves the round unconfirmed, as a master does. So does a list
// without the target, which registers again some seconds after a restart.
func (c *SWFS) sharedStore(ctx context.Context, cfg *filerpb.GetFilerConfigurationResponse, leader string, nodes []string, tried *[]string, observationErr *error) (bool, error) {
	refuse := func(format string, args ...any) error {
		return fmt.Errorf("%w: filer group %q has %d filers %v (leader %s), and %w", ErrNotSingleFiler, cfg.GetFilerGroup(), len(nodes), nodes, leader, fmt.Errorf(format, args...))
	}
	if !slices.Contains(cfg.GetCapabilities(), storeChecksConditions) {
		return false, refuse("%s does not report such a store", c.cfg.FilerGRPC)
	}
	complete := true
	for _, node := range nodes {
		addr, err := grpcAddress(node)
		if err != nil {
			return false, refuse("one cannot be asked: %w", err)
		}
		actx, cancel := context.WithTimeout(ctx, singleFilerAttempt)
		own, err := readFilerConfiguration(actx, addr, c.tls)
		cancel()
		switch {
		case certificateFailure(err):
			return false, refuse("%s cannot be asked: %w", addr, err)
		case err != nil:
			*observationErr = err
			*tried = append(*tried, fmt.Sprintf("filer %s: %v", addr, err))
			complete = false
		case !slices.Contains(own.GetCapabilities(), storeChecksConditions):
			return false, refuse("%s does not report such a store", addr)
		case own.GetSignature() != cfg.GetSignature():
			return false, refuse("%s is on another store (id %d) than %s (id %d)", addr, own.GetSignature(), c.cfg.FilerGRPC, cfg.GetSignature())
		}
	}
	if !complete {
		return false, nil
	}
	if !slices.ContainsFunc(nodes, func(node string) bool { return c.isTarget(ctx, node) }) {
		*tried = append(*tried, fmt.Sprintf("leader %s lists %v in group %q, not %s yet", leader, nodes, cfg.GetFilerGroup(), c.cfg.FilerGRPC))
		return false, nil
	}
	return ctx.Err() == nil, nil
}

// certificateFailure reports a TLS refusal (the master's certificate, or
// ours) or a local credential failure: retrying the census cannot change it.
func certificateFailure(err error) bool {
	kind, _ := answer.ErrorKind(err)
	switch kind.Name {
	case answer.Certificate.Name, answer.Trust.Name, answer.Name.Name, answer.Credential.Name:
		return true
	}
	return false
}

// masterLeader reads SeaweedFS GetMasterConfigurationResponse.leader (field 5).
// The master derives this from its own Raft topology, not from filer lists.
// tls is the cluster's transport (nil: plaintext), as for the filer.
func masterLeader(ctx context.Context, addr string, tls grpc.DialOption) (string, error) {
	conn, err := link.DialSeaweedFS(addr, tls)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	resp, err := masterpb.NewSeaweedClient(conn).GetMasterConfiguration(ctx, &masterpb.GetMasterConfigurationRequest{})
	if err != nil {
		return "", err
	}
	leader, err := grpcAddress(resp.GetLeader())
	if err != nil {
		return "", fmt.Errorf("invalid leader %q: %w", resp.GetLeader(), err)
	}
	return leader, nil
}

// isTarget reports whether a filer address listed by a master is the
// configured filer: the same gRPC port, and the same host or hosts that
// resolve to a common address. Addresses compare with their IPv6 zone; an
// address that does not parse never matches (fail closed).
func (c *SWFS) isTarget(ctx context.Context, listed string) bool {
	got, err := grpcAddress(listed)
	if err != nil {
		return false
	}
	gh, gp, err1 := net.SplitHostPort(got)
	wh, wp, err2 := net.SplitHostPort(c.cfg.FilerGRPC)
	if err1 != nil || err2 != nil || gp != wp {
		return false
	}
	if gh == wh {
		return true
	}
	ga, err1 := net.DefaultResolver.LookupHost(ctx, gh)
	wa, err2 := net.DefaultResolver.LookupHost(ctx, wh)
	if err1 != nil || err2 != nil {
		return false
	}
	for _, a := range ga {
		pa, err := netip.ParseAddr(a)
		if err != nil {
			continue
		}
		for _, b := range wa {
			if pb, err := netip.ParseAddr(b); err == nil && pa.Unmap() == pb.Unmap() {
				return true
			}
		}
	}
	return false
}

func listFilers(ctx context.Context, addr, group string, tls grpc.DialOption) ([]string, error) {
	conn, err := link.DialSeaweedFS(addr, tls)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	resp, err := masterpb.NewSeaweedClient(conn).ListClusterNodes(ctx, &masterpb.ListClusterNodesRequest{ClientType: "filer", FilerGroup: group})
	if err != nil {
		return nil, err
	}
	var out []string
	for _, n := range resp.GetClusterNodes() {
		out = append(out, n.GetAddress())
	}
	return out, nil
}

// grpcAddress turns a SeaweedFS server address into its gRPC address:
// "host:port.grpcPort" names the gRPC port; "host:port" uses port+10000
// (SeaweedFS's convention).
func grpcAddress(a string) (string, error) {
	host, port, err := net.SplitHostPort(a)
	if err != nil {
		// "host:port.grpcPort" does not parse as host:port; split it first.
		i := strings.LastIndex(a, ":")
		if i < 0 {
			return "", fmt.Errorf("bad server address %q", a)
		}
		host, port = a[:i], a[i+1:]
	}
	if http, grpcPort, ok := strings.Cut(port, "."); ok {
		if _, err := strconv.Atoi(http); err != nil {
			return "", fmt.Errorf("bad server address %q", a)
		}
		if _, err := strconv.Atoi(grpcPort); err != nil {
			return "", fmt.Errorf("bad server address %q", a)
		}
		return net.JoinHostPort(host, grpcPort), nil
	}
	p, err := strconv.Atoi(port)
	if err != nil || p <= 0 || p+10000 > 65535 {
		return "", fmt.Errorf("bad server address %q", a)
	}
	return net.JoinHostPort(host, strconv.Itoa(p+10000)), nil
}

// Inspect one owned context's completion before its immutable winning cause.
// Do not mix the parent's pre-expiry cause with the child's later Err.
func singleFilerContextError(ctx context.Context, err error) error {
	if answer.DefiniteAnswer(err) {
		return err
	}
	done := ctx.Err()
	if done == nil {
		return err
	}
	cause := context.Cause(ctx)
	if errors.Is(cause, ErrSingleFilerWindowExpired) {
		return answer.Rekind(fmt.Errorf("%w: %w: %w", status.Error(codes.Unavailable, "filer transport unavailable"), cause, err), answer.Connection)
	}
	kind := answer.Canceled
	if done == context.DeadlineExceeded {
		kind = answer.CallerDeadline
	}
	return answer.Rekind(fmt.Errorf("%w: %w: %w", done, cause, err), kind)
}
