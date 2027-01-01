package s3api

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
)

const storedPublicReadGrant = `{"Grantee":{"DisplayName":null,"EmailAddress":null,"ID":null,"Type":"Group","URI":"http://acs.amazonaws.com/groups/global/AllUsers"},"Permission":"READ"}`

func storedAcl(grants int) []byte {
	return []byte("[" + strings.TrimSuffix(strings.Repeat(storedPublicReadGrant+",", grants), ",") + "]")
}

func TestStoredAclOverTheGrantLimitGrantsNothing(t *testing.T) {
	assert.Len(t, parseAclGrants(storedAcl(maxAclGrants)), maxAclGrants)
	assert.Nil(t, parseAclGrants(storedAcl(maxAclGrants+1)))

	for _, tc := range []struct {
		grants int
		public bool
	}{{maxAclGrants, true}, {maxAclGrants + 1, false}} {
		assert.Equal(t, tc.public, isPublicReadGrants(parseAclGrants(storedAcl(tc.grants))))
		bucket := buildBucketMetadata(&IdentityAccessManagement{}, &filer_pb.Entry{
			Name:     "b",
			Extended: map[string][]byte{s3_constants.ExtAmzAclKey: storedAcl(tc.grants)},
		})
		assert.Equal(t, tc.public, isPublicReadGrants(bucket.Acl))
	}
}

// Reading it costs no more than reading one at the limit, whatever its size.
func TestStoredAclOverTheGrantLimitIsNotExpanded(t *testing.T) {
	allocations := func(acl []byte) float64 {
		return testing.AllocsPerRun(10, func() { parseAclGrants(acl) })
	}
	assert.LessOrEqual(t, allocations(storedAcl(50*maxAclGrants)), allocations(storedAcl(maxAclGrants))+20)
}

func TestParseAclGrants(t *testing.T) {
	for stored, want := range map[string]int{
		"[]":                                   0,
		"[null," + storedPublicReadGrant + "]": 1,
		"[" + storedPublicReadGrant:            -1,
		"[" + storedPublicReadGrant + "]]":     -1,
		"{}":                                   -1,
		"null":                                 -1,
		"":                                     -1,
		"[1]":                                  -1,
	} {
		grants := parseAclGrants([]byte(stored))
		if want < 0 {
			assert.Nil(t, grants, stored)
			continue
		}
		assert.NotNil(t, grants, stored)
		assert.Len(t, grants, want, stored)
	}
}
