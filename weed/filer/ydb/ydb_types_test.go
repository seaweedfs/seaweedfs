//go:build ydb

package ydb

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/types"
)

// YDB deletes a row once the time in expire_at is past.
func TestRowExpiresItsTtlAfterTheWrite(t *testing.T) {
	expireAt := func(ttlSec int32) (expireAt *uint32) {
		(&FileMeta{}).queryParameters(ttlSec).Each(func(name string, v types.Value) {
			if name == "$expire_at" {
				require.NoError(t, types.CastTo(v, &expireAt))
			}
		})
		return expireAt
	}

	const month = 30 * 24 * 3600
	before := time.Now().Unix()
	got := expireAt(month)
	require.NotNil(t, got)
	require.GreaterOrEqual(t, int64(*got), before+month)
	require.LessOrEqual(t, int64(*got), time.Now().Unix()+month)
	require.Nil(t, expireAt(0), "a row without a TTL stays")
}
