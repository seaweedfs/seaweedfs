package aws

import (
	"testing"

	"github.com/aws/aws-sdk-go/aws/awserr"

	seaweedkms "github.com/seaweedfs/seaweedfs/weed/kms"
)

func TestRetryableErrorIsAnInternalFailure(t *testing.T) {
	p := &AWSKMSProvider{}
	for _, tc := range []struct {
		code string
		want string
	}{
		{"KeyUnavailableException", seaweedkms.ErrCodeKMSInternalFailure},
		{"DisabledException", seaweedkms.ErrCodeKeyUnavailable},
		{"NotFoundException", seaweedkms.ErrCodeNotFoundException},
	} {
		got := p.convertAWSError(awserr.New(tc.code, "", nil), "k").(*seaweedkms.KMSError).Code
		if got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.code, got, tc.want)
		}
	}
}
