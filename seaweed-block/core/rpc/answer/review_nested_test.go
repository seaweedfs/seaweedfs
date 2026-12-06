package answer

import (
	"errors"
	"io"
	"net/http"
	"testing"
)

func TestReviewHTTPStatusOverridesNestedTransport(t *testing.T) {
	body := Record(PossiblyAdmitted, io.ErrUnexpectedEOF)
	err := HTTPStatusFailure(http.StatusForbidden, body)
	kind, ok := ErrorKind(err)
	p, check := PolicyOf(err, Chunk)
	if !ok || kind != httpStatusKind(http.StatusForbidden) || check != nil || p.Exit != 5 || p.Retryable || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("HTTP response lost to body: kind=%+v policy=%+v check=%v err=%v", kind, p, check, err)
	}
	// A failed status poll still cannot settle its previously admitted operation.
	p, check = PolicyOf(Rekind(err, Connection), Chunk)
	if check != nil || p.Code != "outcome_unknown" || p.Exit != 3 {
		t.Fatalf("explicit outer operation evidence lost: %+v %v", p, check)
	}
}

func TestReviewVerifyPreservesServerRetryRefusal(t *testing.T) {
	for _, retryable := range []bool{false, true} {
		p, err := Lookup(PossiblyAdmitted, ForContract(ChunkVerify, Domain("outcome_unknown", retryable, "inspect the original answer")))
		want := Recover
		if retryable {
			want = Resend
		}
		if err != nil || p.Retry != want || p.Retryable != retryable || p.Exit != 1 || (!retryable && p.Cure != "inspect the original answer") {
			t.Errorf("retryable=%v: %+v %v", retryable, p, err)
		}
	}
}
