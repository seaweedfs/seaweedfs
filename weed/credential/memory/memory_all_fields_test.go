package memory

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential/store_test"
	"github.com/stretchr/testify/require"
)

func TestKeepsAllFields(t *testing.T) {
	store := &MemoryStore{}
	require.NoError(t, store.Initialize(nil, ""))
	store_test.TestKeepsAllFields(t, store)
}
