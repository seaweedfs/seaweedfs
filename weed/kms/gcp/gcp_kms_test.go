package gcp

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	seaweedkms "github.com/seaweedfs/seaweedfs/weed/kms"
)

func TestServiceErrorIsAnInternalFailure(t *testing.T) {
	p := &GCPKMSProvider{}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{status.Error(codes.Unavailable, "The service is currently unavailable."), seaweedkms.ErrCodeKMSInternalFailure},
		{status.Error(codes.DeadlineExceeded, "Deadline Exceeded"), seaweedkms.ErrCodeKMSInternalFailure},
		{status.Error(codes.NotFound, "CryptoKey projects/p/locations/l/keyRings/r/cryptoKeys/k not found."), seaweedkms.ErrCodeNotFoundException},
	} {
		got := p.convertGCPError(tc.err, "k").(*seaweedkms.KMSError).Code
		if got != tc.want {
			t.Errorf("%v: got %s, want %s", tc.err, got, tc.want)
		}
	}
}
