package dash

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	_ "github.com/seaweedfs/seaweedfs/weed/credential/filer_etc" // Import to register filer_etc store
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// An edit changes what it names and nothing else of the user.
func TestUpdateObjectStoreUserKeepsTheRest(t *testing.T) {
	ctx := context.Background()
	stored := &iam_pb.Identity{
		Name:              "alice",
		Disabled:          true,
		Tags:              []*iam_pb.UserTag{{Key: "team", Value: "data"}},
		ServiceAccountIds: []string{"sa:alice:1"},
		Credentials:       []*iam_pb.Credential{{AccessKey: "AK", SecretKey: "SK", Status: "Inactive"}},
		Actions:           []string{"Read"},
		PolicyNames:       []string{"p1"},
		Certificates:      []*iam_pb.CertificateMatch{{SubjectCn: "alice"}},
		Account:           &iam_pb.Account{Id: "1", DisplayName: "alice", EmailAddress: "a@example.com"},
	}
	for name, tt := range map[string]struct {
		edit   func(t *testing.T, s *AdminServer) error
		change func(want *iam_pb.Identity)
	}{
		"email": {
			func(t *testing.T, s *AdminServer) error {
				_, err := s.UpdateObjectStoreUser("alice", UpdateUserRequest{Email: "b@example.com"})
				return err
			},
			func(want *iam_pb.Identity) { want.Account.EmailAddress = "b@example.com" },
		},
		"actions and policies": {
			func(t *testing.T, s *AdminServer) error {
				user, err := s.UpdateObjectStoreUser("alice", UpdateUserRequest{Actions: []string{"List"}, PolicyNames: []string{"p2"}})
				if err == nil {
					require.Equal(t, "a@example.com", user.Email, "the answer has what is stored")
				}
				return err
			},
			func(want *iam_pb.Identity) { want.Actions, want.PolicyNames = []string{"List"}, []string{"p2"} },
		},
		"permissions page": {
			func(t *testing.T, s *AdminServer) error {
				_, err := s.UpdateUserPolicies("alice", []string{"Write"})
				return err
			},
			func(want *iam_pb.Identity) { want.Actions = []string{"Write"} },
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := &memory.MemoryStore{}
			require.NoError(t, store.Initialize(nil, ""))
			cm := &credential.CredentialManager{Store: store}
			require.NoError(t, cm.CreateUser(ctx, stored))
			require.NoError(t, tt.edit(t, &AdminServer{credentialManager: cm}))

			got, err := cm.GetUser(ctx, "alice")
			require.NoError(t, err)
			want := proto.Clone(stored).(*iam_pb.Identity)
			tt.change(want)
			require.True(t, proto.Equal(want, got), "want %v\ngot  %v", want, got)
		})
	}
}

// TestFilerAddressFunctionInterface tests that the filer_etc store
// implements the correct SetFilerAddressFunc interface (issue #7575)
func TestFilerAddressFunctionInterface(t *testing.T) {
	// Create credential manager with filer_etc store
	credentialManager, err := credential.NewCredentialManagerWithDefaults("")
	if err != nil {
		t.Fatalf("Failed to initialize credential manager: %v", err)
	}

	store := credentialManager.GetStore()
	if store == nil {
		t.Fatal("Credential store is nil")
	}

	// Check if store is filer_etc type
	if store.GetName() != credential.StoreTypeFilerEtc {
		t.Skipf("Skipping test - store is not filer_etc (got: %s)", store.GetName())
	}

	// Check if store implements SetFilerAddressFunc interface
	// This is the critical check for bug #7575
	filerFuncSetter, ok := store.(interface {
		SetFilerAddressFunc(func() pb.ServerAddress, grpc.DialOption)
	})
	if !ok {
		t.Fatal("FilerEtcStore does not implement SetFilerAddressFunc interface - bug #7575")
	}

	// Verify we can call the method without panic
	mockFilerAddress := pb.ServerAddress("localhost:8888")
	filerFuncSetter.SetFilerAddressFunc(func() pb.ServerAddress {
		return mockFilerAddress
	}, grpc.WithInsecure())

	t.Log("FilerEtcStore correctly implements SetFilerAddressFunc interface")
}

// TestGenerateAccessKey tests the access key generation function
func TestGenerateAccessKey(t *testing.T) {
	key1 := generateAccessKey()
	key2 := generateAccessKey()

	// Check length
	if len(key1) != 20 {
		t.Errorf("Expected access key length 20, got %d", len(key1))
	}

	// Check uniqueness
	if key1 == key2 {
		t.Error("Generated access keys should be unique")
	}

	// Check character set
	for _, c := range key1 {
		if !((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
			t.Errorf("Access key contains invalid character: %c", c)
		}
	}
}

// TestGenerateSecretKey tests the secret key generation function
func TestGenerateSecretKey(t *testing.T) {
	key1 := generateSecretKey()
	key2 := generateSecretKey()

	// Check length (IAM standard secret key length)
	if len(key1) != 42 {
		t.Errorf("Expected secret key length 42, got %d", len(key1))
	}

	// Check that key contains only URL-safe characters (no +, /)
	for _, c := range key1 {
		if c == '+' || c == '/' || c == '=' {
			t.Errorf("Secret key contains non-URL-safe character: %c", c)
		}
	}

	// Check uniqueness
	if key1 == key2 {
		t.Error("Generated secret keys should be unique")
	}
}

// TestGenerateAccountId tests the account ID generation function
func TestGenerateAccountId(t *testing.T) {
	id1 := generateAccountId()
	id2 := generateAccountId()

	// Check length
	if len(id1) != 12 {
		t.Errorf("Expected account ID length 12, got %d", len(id1))
	}

	// Check that it's a number
	for _, c := range id1 {
		if c < '0' || c > '9' {
			t.Errorf("Account ID contains non-digit character: %c", c)
		}
	}

	// Check uniqueness (they should usually be different)
	if id1 == id2 {
		t.Log("Warning: Generated account IDs are the same (rare but possible)")
	}
}
