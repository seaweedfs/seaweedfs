package filer_etc

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential/store_test"
)

func TestKeepsAllFields(t *testing.T) {
	store_test.TestKeepsAllFields(t, newPolicyTestStore(t))
}
