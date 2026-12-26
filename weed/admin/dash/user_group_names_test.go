package dash

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnusableUserAndGroupNamesAreRefused(t *testing.T) {
	store := &memory.MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	admin := &AdminServer{credentialManager: &credential.CredentialManager{Store: store}}

	_, err := admin.CreateObjectStoreUser(CreateUserRequest{Username: "bad/name"})
	assert.ErrorIs(t, err, credential.ErrInvalidName)
	_, err = admin.CreateGroup(t.Context(), "g/1")
	assert.ErrorIs(t, err, credential.ErrInvalidName)
}
