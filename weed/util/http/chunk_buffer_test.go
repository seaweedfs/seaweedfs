package http

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadChunkInSteps(t *testing.T) {
	content := []byte("the nineteen bytes.")
	read := func(stored []byte, largest *int) func([]byte, int) error {
		return func(part []byte, at int) error {
			*largest = max(*largest, at+len(part))
			if at+len(part) > len(stored) {
				return errors.New("past the end")
			}
			copy(part, stored[at:])
			return nil
		}
	}
	for _, first := range []int{0, 1, 4, len(content)} {
		largest := 0
		data, err := ReadChunkInSteps(make([]byte, first), len(content), read(content, &largest))
		require.NoError(t, err)
		require.True(t, bytes.Equal(content, data), "first buffer %d: %q", first, data)
	}

	largest := 0
	_, err := ReadChunkInSteps(make([]byte, 4), MaxChunkBuffer, read(content, &largest))
	require.Error(t, err)
	require.LessOrEqual(t, largest, 2*len(content), "the buffer follows what has arrived, not the size")
}
