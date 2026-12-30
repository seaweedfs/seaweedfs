package util

import (
	"bytes"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewGzipReaderAfterOthers(t *testing.T) {
	zip := func(text string) []byte {
		zipped, err := GzipData([]byte(text))
		require.NoError(t, err)
		return zipped
	}
	first, second := strings.Repeat("first ", 10000), strings.Repeat("second", 20000)

	r, err := NewGzipReader(bytes.NewReader(zip(first)))
	require.NoError(t, err)
	head := make([]byte, 100)
	_, err = io.ReadFull(r, head)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.NoError(t, r.Close(), "closed twice, given back once")

	_, err = NewGzipReader(strings.NewReader("this is not compressed"))
	require.Error(t, err)

	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			want := first
			if i%2 == 0 {
				want = second
			}
			for range 20 {
				r, err := NewGzipReader(bytes.NewReader(zip(want)))
				if err != nil {
					t.Error(err)
					return
				}
				got, err := io.ReadAll(r)
				if err != nil || string(got) != want {
					t.Errorf("got %d bytes, %v, want %d", len(got), err, len(want))
				}
				r.Close()
			}
		}()
	}
	wg.Wait()
}
