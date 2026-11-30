package storage

import (
	"errors"
	"os"
	"strconv"
	"testing"
)

func TestChunkMapValidationKeepsTheCloseFailure(t *testing.T) {
	for _, failClose := range []bool{false, true} {
		t.Run(strconv.FormatBool(failClose), func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			d := s.v3.pub.current()
			crashStore(t, s)
			other := d
			other.UUID[0] ^= 1 // definite validation refusal, independent of I/O
			var owner *os.File
			calls := 0
			closeMap := func(m *chunkLSNMapV3) error {
				calls++
				owner = m.fd
				if failClose {
					// Release through the actual owner. Its second Close safely
					// returns os.ErrClosed without touching a reused fd number.
					if err := owner.Close(); err != nil {
						return err
					}
				}
				return m.Close()
			}
			m, _, err := openDescriptorMapV3WithClose(path+".chunkmap", d, &other, nil, closeMap)
			if m != nil {
				m.Close()
				t.Fatal("invalid fallback identity returned an open map")
			}
			if !errors.Is(err, ErrMapInvalid) || errors.Is(err, os.ErrClosed) != failClose || calls != 1 {
				t.Fatalf("close fault=%v calls=%d: error=%v", failClose, calls, err)
			}
			if err := owner.Close(); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("cleanup did not release its owner: %v", err)
			}
			if mapIntegrityFailureOnly(err) == failClose {
				t.Fatalf("close fault=%v: wrong integrity-only classification: %v", failClose, err)
			}
		})
	}
}
