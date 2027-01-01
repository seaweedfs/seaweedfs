package credential

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The clock of these tests is that of synctest: it goes on when every goroutine waits.

// A change is not read and sent while an earlier one is on its way to the same S3 server.
func TestAnS3ServerIsToldOfOneChangeAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(s3ServerTurns.Clear) // its channels are of no use outside
		var order []string
		arrived := make(chan struct{})
		tell := func(server, change string, fn func()) {
			go func() {
				assert.NoError(t, inTurn(server, func() error {
					fn()
					order = append(order, change)
					return nil
				}))
			}()
			synctest.Wait()
		}
		tell("one:1", "first", func() { <-arrived })
		tell("one:1", "second", func() {})
		tell("two:1", "other server", func() {})
		close(arrived)
		synctest.Wait()
		assert.Equal(t, []string{"other server", "first", "second"}, order)
	})
}

// Changes wait for a slow S3 server, however many there are, and not for one that does not answer.
func TestChangesAreGivenUpOnlyWithoutAnAnswer(t *testing.T) {
	for name, test := range map[string]struct {
		answer error
		told   int
	}{"slow": {nil, 8}, "no answer": {errNoAnswer, 2}, "slow store": {context.DeadlineExceeded, 8}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Cleanup(s3ServerTurns.Clear)
				told, failed := 0, 0
				done := make(chan error)
				for range 8 {
					go func() {
						done <- inTurn("one:1", func() error {
							told++
							time.Sleep(propagateTimeout)
							return test.answer
						})
					}()
				}
				for range 8 {
					if err := <-done; err != nil {
						failed++
					}
				}
				assert.Equal(t, test.told, told)
				assert.Equal(t, test.answer != nil, failed == 8)
				// One that did not have to wait tries whether the server is back.
				assert.NoError(t, inTurn("one:1", func() error { return nil }))
			})
		})
	}
}

// hangingStore does not answer a read.
type hangingStore struct{ CredentialStore }

func (hangingStore) GetUser(ctx context.Context, _ string) (*iam_pb.Identity, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hangingStore) GetGroup(ctx context.Context, _ string) (*iam_pb.Group, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hangingStore) GetPolicy(ctx context.Context, _ string) (*policy_engine.PolicyDocument, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// removals is an S3 server that hears of removed users, groups and policies.
type removals struct {
	s3_pb.SeaweedS3IamCacheClient
	names []string
}

func (r *removals) heard(ctx context.Context, name string) error {
	if ctx.Err() == nil {
		r.names = append(r.names, name)
	}
	return ctx.Err()
}

func (r *removals) RemoveIdentity(ctx context.Context, req *iam_pb.RemoveIdentityRequest, _ ...grpc.CallOption) (*iam_pb.RemoveIdentityResponse, error) {
	return nil, r.heard(ctx, req.Username)
}

func (r *removals) RemoveGroup(ctx context.Context, req *iam_pb.RemoveGroupRequest, _ ...grpc.CallOption) (*iam_pb.RemoveGroupResponse, error) {
	return nil, r.heard(ctx, req.GroupName)
}

func (r *removals) DeletePolicy(ctx context.Context, req *iam_pb.DeletePolicyRequest, _ ...grpc.CallOption) (*iam_pb.DeletePolicyResponse, error) {
	return nil, r.heard(ctx, req.Name)
}

func TestADeleteIsToldWhenTheStoreDoesNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, server := &PropagatingCredentialStore{CredentialStore: hangingStore{}}, &removals{}
		for name, tell := range map[string]func(context.Context, s3_pb.SeaweedS3IamCacheClient, bool, string) error{
			"user": s.tellUser, "group": s.tellGroup, "policy": s.tellPolicy,
		} {
			ctx, cancel := context.WithTimeout(t.Context(), propagateTimeout)
			assert.NoError(t, tell(ctx, server, true, name))
			assert.Error(t, tell(ctx, server, false, name), "nobody knows whether it is gone")
			cancel()
		}
		assert.ElementsMatch(t, []string{"user", "group", "policy"}, server.names)
	})
}

// Only a server that has not answered lets the changes after this one be given up.
func TestASlowStoreIsNotTakenForASilentServer(t *testing.T) {
	store := &PropagatingCredentialStore{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}
	tell := func(ctx context.Context) error {
		return store.tellServer(ctx, "127.0.0.1:1", func(context.Context, s3_pb.SeaweedS3IamCacheClient) error {
			return fmt.Errorf("read alice: %w", context.DeadlineExceeded)
		})
	}
	err := tell(context.Background())
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotErrorIs(t, err, errNoAnswer)

	over, cancel := context.WithDeadline(context.Background(), time.Now())
	defer cancel()
	assert.ErrorIs(t, tell(over), errNoAnswer)
}
