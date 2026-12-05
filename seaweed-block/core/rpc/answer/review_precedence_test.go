package answer

import (
	"context"
	"crypto/x509"
	"errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestReviewContextAndDefiniteAnswerPrecedence(t *testing.T) {
	for _, code := range []codes.Code{codes.Canceled, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			e := &rpcEvidence{}
			e.dial.Store(&dialObservation{kind: Trust, cause: errors.New("earlier picker trust failure")})
			got := e.record(ctx, status.Error(code, "caller ended the WaitForReady call"))
			p, check := PolicyOf(got)
			if check != nil || p.Code != "canceled" || !errors.Is(got, context.Canceled) {
				t.Fatalf("caller lost to picker: %+v %v %v", p, check, got)
			}
		})
	}
	e := &rpcEvidence{}
	e.writeStarted.Store(true)
	info := &connectionTLSInfo{}
	info.late.Store(&observedTLSFailure{kind: Certificate})
	e.tls.Store(info)
	ctx := context.WithValue(context.Background(), rpcEvidenceKey{}, e)
	got := (&HandshakeEvidence{}).record(ctx, status.Error(codes.FailedPrecondition, "definite refusal"))
	if status.Code(got) != codes.FailedPrecondition {
		t.Fatalf("status changed: %v", got)
	}
	p, err := PolicyOf(EnsureEvidence(PossiblyAdmitted, got))
	if err != nil || p.Code != "not_admitted" {
		t.Fatalf("late TLS replaced definite answer: %+v %v", p, err)
	}
}

type capturedPickerConn struct {
	balancer.ClientConn
	state balancer.State
}

func (c *capturedPickerConn) UpdateState(s balancer.State) { c.state = s }

type fixedErrorPicker struct{ err error }

func (p fixedErrorPicker) Pick(balancer.PickInfo) (balancer.PickResult, error) {
	return balancer.PickResult{}, p.err
}
func TestReviewOldPickerCannotBorrowNewPeerGeneration(t *testing.T) {
	pool := &peerPool{generation: 1, peers: map[string]*peerAttempt{}}
	cc := &capturedPickerConn{}
	wrapped := &evidenceClientConn{ClientConn: cc, pool: pool}
	wrapped.UpdateState(balancer.State{Picker: fixedErrorPicker{status.Error(codes.Unavailable, "old peer network failure")}})
	old := cc.state.Picker
	pool.generation = 2
	pool.peers["new"] = &peerAttempt{peer: "new", attempt: 3, completed: 4, state: connectivity.TransientFailure, kind: Trust, cause: errors.New("new peer trust"), singleAddress: true}
	e := &rpcEvidence{started: 2}
	ctx := context.WithValue(context.Background(), rpcEvidenceKey{}, e)
	_, _ = old.Pick(balancer.PickInfo{Ctx: ctx})
	if got := e.dial.Load(); got == nil || got.kind != Connection {
		t.Fatalf("old picker borrowed new proof: %+v", got)
	}
}

func TestReviewContractProjectionAndReadOnlyRecovery(t *testing.T) {
	for _, status := range []int{http.StatusConflict, http.StatusPreconditionFailed, http.StatusPreconditionRequired} {
		p, err := PolicyOf(HTTPStatusFailure(status, nil), Cluster)
		if err != nil || p.Exit != 2 {
			t.Errorf("HTTP %d cluster precondition: %+v %v", status, p, err)
		}
	}
	p, err := Lookup(PossiblyAdmitted, ForContract(Chunk, Domain("forbidden", false, "access refused")))
	if err != nil || p.Exit != 5 || p.Code != "forbidden" {
		t.Errorf("typed authorization: %+v %v", p, err)
	}
	p, err = Lookup(PossiblyAdmitted, ForContract(ChunkVerify, Connection))
	if err != nil || p.Exit != 1 || p.Retry != Resend || !strings.Contains(p.Cure, "verification") || strings.Contains(p.Cure, "replay key") {
		t.Errorf("read-only recovery: %+v %v", p, err)
	}
}

type certFailTransport struct{}

func (certFailTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, x509.UnknownAuthorityError{Cert: &x509.Certificate{}}
}
func TestReviewAdmittedPollTLSFailureKeepsOperationRecoverable(t *testing.T) {
	for _, phase := range []Phase{Unsent, PossiblyAdmitted} {
		req, _ := http.NewRequest(http.MethodGet, "https://poll.example/operation", nil)
		_, err := DoHTTP(&http.Client{Transport: certFailTransport{}}, req, phase)
		p, check := PolicyOf(err, Chunk)
		want := "not_authorized"
		if phase == PossiblyAdmitted {
			want = "outcome_unknown"
		}
		if check != nil || p.Code != want {
			t.Errorf("phase %s: %+v %v", phase, p, check)
		}
	}
}

func TestReviewPickerCannotReplaceCustomCallerDeadline(t *testing.T) {
	custom := errors.New("caller deadline cause")
	ctx, cancel := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), custom)
	defer cancel()
	e := &rpcEvidence{}
	e.dial.Store(&dialObservation{kind: Trust, cause: errors.New("earlier trust rejection")})
	err := e.record(ctx, status.Error(codes.DeadlineExceeded, "caller ended pending RPC"))
	p, check := PolicyOf(err)
	if check != nil || p.Code != "deadline_exceeded" || !errors.Is(err, custom) {
		t.Fatalf("caller deadline lost: %+v %v %v", p, check, err)
	}
}

// The selected connection can report an alert after the RPC's caller has
// already won. Exercise both interceptors in their production order.
func TestReviewSelectedTLSCannotReplaceCallerCompletion(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "custom-deadline"}[deadline], func(t *testing.T) {
			custom := errors.New("caller chose this deadline")
			ctx, cancel := context.WithCancel(context.Background())
			if deadline {
				cancel()
				ctx, cancel = context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), custom)
			} else {
				cancel()
			}
			defer cancel()
			e := &rpcEvidence{}
			e.writeStarted.Store(true)
			info := &connectionTLSInfo{}
			info.late.Store(&observedTLSFailure{kind: Certificate})
			e.tls.Store(info)
			ctx = context.WithValue(ctx, rpcEvidenceKey{}, e)
			code := codes.Canceled
			wantCause := error(context.Canceled)
			if deadline {
				code = codes.DeadlineExceeded
				wantCause = custom
			}
			inner := (&HandshakeEvidence{}).UnaryInterceptor(ctx, "/control", nil, nil, nil,
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					return status.Error(code, "caller completed selected RPC")
				})
			got := e.record(ctx, inner)
			p, check := PolicyOf(got)
			if check != nil || p.Code != "outcome_unknown" || p.Retry != Recover || !errors.Is(got, wantCause) {
				t.Fatalf("selected TLS replaced caller: policy=%+v check=%v error=%v", p, check, got)
			}
		})
	}
}
