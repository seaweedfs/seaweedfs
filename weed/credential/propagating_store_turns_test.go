package credential

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
)

// A change is not read and sent while an earlier one is on its way to the same S3 server.
func TestAnS3ServerIsToldOfOneChangeAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(s3ServerTurns.Clear) // its channels are of no use outside
		var order []string
		arrived := make(chan struct{})
		tell := func(server, change string, fn func()) {
			go func() {
				assert.NoError(t, inTurn(t.Context(), server, func() error {
					fn()
					order = append(order, change)
					return nil
				}))
			}()
			synctest.Wait()
		}
		tell("one:1", "first", func() { <-arrived })
		tell("one:1", "second", func() {})
		tell("two:1", "other server", func() {})
		close(arrived)
		synctest.Wait()
		assert.Equal(t, []string{"other server", "first", "second"}, order)

		// A server that does not answer does not hold up a request for ever.
		go inTurn(t.Context(), "one:1", func() error { <-t.Context().Done(); return nil })
		synctest.Wait()
		assert.ErrorIs(t, inTurn(t.Context(), "one:1", func() error { return nil }), context.DeadlineExceeded)
	})
}
