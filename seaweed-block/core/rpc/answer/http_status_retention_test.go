package answer

import (
	"errors"
	"fmt"
	"testing"
)

func TestHTTPStatusFailureRetainsStatusAndCause(t *testing.T) {
	for _, code := range []int{401, 408, 501, 520, 524, 599} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			cause := errors.New("proxy body was unreadable")
			original := HTTPStatusFailure(code, cause)
			for _, row := range []struct {
				name string
				err  error
			}{
				{"direct", original},
				{"wrapped", fmt.Errorf("snapshot observation: %w", original)},
				{"chunk", Present(original, Chunk)},
				{"failover", Present(original, Failover)},
				{"ops", Present(original, Ops)},
			} {
				t.Run(row.name, func(t *testing.T) {
					var received *httpStatusFailure
					if !errors.As(row.err, &received) {
						t.Fatalf("HTTP response record missing from error chain: %v", row.err)
					}
					if received.status != code {
						t.Fatalf("stored status=%d want=%d", received.status, code)
					}
					if !errors.Is(row.err, cause) {
						t.Fatalf("original cause missing from error chain: %v", row.err)
					}
				})
			}
		})
	}
}
