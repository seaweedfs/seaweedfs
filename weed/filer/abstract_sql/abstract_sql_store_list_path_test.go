package abstract_sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrefixEnd(t *testing.T) {
	for p, want := range map[string]string{
		"/a/":          "/a0",
		"/a":           "/b",
		"/日本":          "/日\u672D",
		"/a\U0010FFFF": "/b",
		"/a퟿":          "/a",
	} {
		end, ok := prefixEnd(p)
		require.True(t, ok, p)
		require.Equal(t, want, end, p)
		require.Less(t, p, end)
		require.Less(t, p+"\U0010FFFF\U0010FFFF", end)
	}
	_, ok := prefixEnd("\U0010FFFF")
	require.False(t, ok)
}
