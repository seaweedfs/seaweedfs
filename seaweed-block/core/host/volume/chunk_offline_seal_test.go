package volume

import (
	"fmt"
	"net/http"
	"testing"
)

func TestChunkPlainDetachRequiresExplicitBound(t *testing.T) {
	for _, suffix := range []string{"", `,"timeoutMs":0`, `,"timeoutMs":-1`} {
		c := &plainDetachControl{fakeChunkControl: &fakeChunkControl{}}
		s := chunkServer(t, c, true)
		w := serve(t, s, http.MethodPost, "/chunk/detach", fmt.Sprintf(`{"volumeID":"v1","plain":true%s}`, suffix), "")
		if w.Code != http.StatusBadRequest || c.calls != 0 || c.plainCalls != 0 {
			t.Errorf("unbounded plain request reached provider: status=%d calls=%d plain=%d", w.Code, c.calls, c.plainCalls)
		}
	}
}
