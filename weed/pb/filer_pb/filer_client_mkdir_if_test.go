package filer_pb

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"
)

// mkdirIfFiler answers CreateEntry with resp and keeps what the failover
// callback returned: an error there would have another filer asked to retry.
type mkdirIfFiler struct {
	SeaweedFilerClient
	resp        *CreateEntryResponse
	req         *CreateEntryRequest
	callbackErr error
}

func (f *mkdirIfFiler) CreateEntry(_ context.Context, req *CreateEntryRequest, _ ...grpc.CallOption) (*CreateEntryResponse, error) {
	f.req = req
	return f.resp, nil
}

func (f *mkdirIfFiler) WithFilerClient(_ bool, fn func(SeaweedFilerClient) error) error {
	f.callbackErr = fn(f)
	return f.callbackErr
}

func (f *mkdirIfFiler) AdjustedUrl(*Location) string { return "" }

func (f *mkdirIfFiler) GetDataCenter() string { return "" }

// A failed condition is the filer's answer, not a fault of the filer: MkdirIf
// returns it as ErrPreconditionFailed without failing the filer call, so
// failover does not send the create to another filer.
func TestMkdirIfAnswersAFailedCondition(t *testing.T) {
	cond := &WriteCondition{Clauses: []*WriteCondition_Clause{{Kind: WriteCondition_IF_CHUNKS_EQUAL}}}
	for _, tc := range []struct {
		name string
		resp *CreateEntryResponse
		want error
	}{
		{"created", &CreateEntryResponse{}, nil},
		{"condition failed", &CreateEntryResponse{Error: "precondition failed", ErrorCode: FilerError_PRECONDITION_FAILED}, ErrPreconditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &mkdirIfFiler{resp: tc.resp}
			err := MkdirIf(context.Background(), f, "/buckets/b", "p", cond, nil)
			if tc.want == nil && err != nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("MkdirIf = %v, want %v", err, tc.want)
			}
			if f.callbackErr != nil {
				t.Fatalf("the filer call failed with %v, so failover would retry the create elsewhere", f.callbackErr)
			}
			if f.req.GetCondition() != cond || !f.req.GetEntry().GetIsDirectory() || f.req.GetDirectory() != "/buckets/b" || f.req.GetEntry().GetName() != "p" {
				t.Fatalf("request sent: %v", f.req)
			}
		})
	}
}
