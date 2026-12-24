package operation

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestUploadWaitsForContinueOnlyForLargeBodies(t *testing.T) {
	for _, c := range []struct {
		size int
		want string
	}{
		{size: 64 << 10, want: ""},
		{size: uploadExpectContinueMinBytes, want: "100-continue"},
	} {
		data := make([]byte, c.size)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		var got string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got = r.Header.Get("Expect")
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{}`)
		}))
		option := UploadOption{Filename: "a.bin", UploadUrl: server.URL + "/3,01637037d6", MaxAttempts: 1}
		_, err := newUploader(server.Client()).UploadData(context.Background(), data, &option)
		server.Close()
		if err != nil {
			t.Fatalf("UploadData(%d bytes): %v", c.size, err)
		}
		if got != c.want {
			t.Errorf("%d-byte upload sent Expect %q, want %q", c.size, got, c.want)
		}
	}
}
