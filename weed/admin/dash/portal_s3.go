package dash

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

const (
	portalLoginTimeout  = 15 * time.Second
	defaultPortalRegion = "us-east-1"

	// portalCheckAccessKey belongs to nobody. It shows up in the audit log of the gateway.
	portalCheckAccessKey = "admin-portal-check"
)

var (
	errS3LoginRefused = errors.New("the S3 gateway refused the access key")
	errS3AuthDisabled = errors.New("the S3 gateway does not check signatures")
	errNoS3Endpoint   = errors.New("no S3 gateway address is known")
	errS3NotHTTPS     = errors.New("[https.client] is enabled, but the S3 gateway address does not use https")
)

// signInWithS3Key lets the S3 gateway decide whether the key pair is valid.
// The gateway knows every user it serves, static config files included.
func (s *AdminServer) signInWithS3Key(r *http.Request, accessKey, secretKey string) (*PortalSession, error) {
	unprintable := func(c rune) bool { return c <= ' ' || c > '~' }
	if accessKey == "" || secretKey == "" || strings.ContainsFunc(accessKey, unprintable) {
		return nil, errS3LoginRefused
	}
	ctx, cancel := context.WithTimeout(r.Context(), portalLoginTimeout)
	defer cancel()

	endpoint, err := s.portalS3Endpoint(ctx)
	if err != nil {
		return nil, err
	}
	region, err := checkS3Gateway(ctx, r, endpoint)
	if err != nil {
		return nil, err
	}
	session := &PortalSession{AccessKey: accessKey, filerGroup: s.filerGroup, secretKey: secretKey}
	if err := probeS3Key(ctx, r, endpoint, region, session); err != nil {
		return nil, err
	}
	return session, nil
}

// checkS3Gateway returns the region the gateway wants requests signed for, once
// it has refused a made-up key. A gateway without any identity accepts every
// signature, and the portal must not open it to whoever can reach the admin port.
func checkS3Gateway(ctx context.Context, r *http.Request, endpoint string) (string, error) {
	wrongSecret, err := generateCSRFToken()
	if err != nil {
		return "", err
	}
	region, forged := defaultPortalRegion, &PortalSession{AccessKey: portalCheckAccessKey, secretKey: wrongSecret}
	err = probeS3Key(ctx, r, endpoint, region, forged)
	if expected := expectedRegion(err); expected != "" {
		region = expected
		err = probeS3Key(ctx, r, endpoint, region, forged)
	}
	if err == nil {
		return "", errS3AuthDisabled
	}
	// The region is checked without any identity too, so that refusal proves nothing.
	if !errors.Is(err, errS3LoginRefused) || expectedRegion(err) != "" {
		return "", err
	}
	return region, nil
}

func probeS3Key(ctx context.Context, r *http.Request, endpoint, region string, session *PortalSession) error {
	_, err := newPortalS3Client(endpoint, region, session, r).ListBuckets(ctx, &s3.ListBucketsInput{MaxBuckets: aws.Int32(1)})
	if status := S3ErrorStatus(err); status >= 400 && status < 500 && status != http.StatusTooManyRequests {
		return errors.Join(errS3LoginRefused, err)
	}
	return err
}

// PortalS3Client returns an S3 client signing with the key of the request's
// portal session, so the gateway applies that user's permissions.
func (s *AdminServer) PortalS3Client(r *http.Request) (*s3.Client, error) {
	session := PortalSessionFromContext(r.Context())
	if session == nil {
		return nil, errors.New("no portal session")
	}
	ctx, cancel := context.WithTimeout(r.Context(), portalLoginTimeout)
	defer cancel()
	endpoint, err := s.portalS3Endpoint(ctx)
	if err != nil {
		return nil, err
	}
	region, err := checkS3Gateway(ctx, r, endpoint)
	if err != nil {
		return nil, err
	}
	return newPortalS3Client(endpoint, region, session, r), nil
}

// portalS3Endpoint is the configured S3 address, or else one that a running
// gateway reported to the master.
func (s *AdminServer) portalS3Endpoint(ctx context.Context) (string, error) {
	httpsOnly := util_http.GetGlobalHttpClient().GetHttpScheme() == "https"
	if s.s3PublicEndpoint != "" {
		return pickS3Endpoint([]string{s.s3PublicEndpoint}, httpsOnly)
	}
	if s.masterClient == nil {
		return "", errNoS3Endpoint
	}
	var endpoints []string
	err := s.masterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		endpoints = nil
		resp, err := client.ListClusterNodes(ctx, s.listClusterNodesRequest(cluster.S3Type))
		if err != nil {
			return err
		}
		for _, node := range resp.ClusterNodes {
			if node.S3Endpoint != "" {
				endpoints = append(endpoints, node.S3Endpoint)
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return pickS3Endpoint(endpoints, httpsOnly)
}

func pickS3Endpoint(endpoints []string, httpsOnly bool) (string, error) {
	if len(endpoints) == 0 {
		return "", errNoS3Endpoint
	}
	if httpsOnly {
		endpoints = slices.DeleteFunc(endpoints, func(endpoint string) bool {
			return !strings.HasPrefix(strings.ToLower(endpoint), "https://")
		})
		if len(endpoints) == 0 {
			return "", errS3NotHTTPS
		}
	}
	return endpoints[rand.IntN(len(endpoints))], nil
}

func newPortalS3Client(endpoint, region string, session *PortalSession, r *http.Request) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint:                aws.String(endpoint),
		UsePathStyle:                true,
		DisableS3ExpressSessionAuth: aws.Bool(true),
		Region:                      region,
		Credentials:                 credentials.NewStaticCredentialsProvider(session.AccessKey, session.secretKey, ""),
		ResponseChecksumValidation:  aws.ResponseChecksumValidationWhenRequired,
		HTTPClient: &http.Client{
			Transport: &forwardedForTransport{
				forwardedFor: forwardedFor(r),
				base:         util_http.GetGlobalHttpClient().GetClientTransport(),
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	})
}

// forwardedForTransport names the browser to the gateway, which uses it for
// aws:SourceIp when the admin server is one of its trusted proxies. It is set
// after signing, so that a proxy on the way may extend it.
type forwardedForTransport struct {
	forwardedFor string
	base         http.RoundTripper
}

func (t *forwardedForTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("X-Forwarded-For", t.forwardedFor)
	return t.base.RoundTrip(req)
}

func forwardedFor(r *http.Request) string {
	return strings.Join(append(r.Header.Values("X-Forwarded-For"), remoteIP(r)), ", ")
}

// S3ErrorStatus is the HTTP status of the gateway's answer, or 0 when err is
// not an answer of the gateway.
func S3ErrorStatus(err error) int {
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		return respErr.HTTPStatusCode()
	}
	return 0
}

// S3ErrorCode is the S3 error code in err, or "".
func S3ErrorCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

// PortalSignOutReason tells the user why err ends their portal session, or is ""
// when it does not.
func PortalSignOutReason(err error) string {
	if errors.Is(err, errS3AuthDisabled) {
		return portalLoginErrorMessage(err)
	}
	switch S3ErrorCode(err) {
	case "InvalidAccessKeyId", "SignatureDoesNotMatch":
		return "Your S3 access key is no longer valid. Please sign in again."
	}
	return ""
}

func expectedRegion(err error) string {
	var respErr *smithyhttp.ResponseError
	if S3ErrorCode(err) != "AuthorizationHeaderMalformed" || !errors.As(err, &respErr) {
		return ""
	}
	return respErr.Response.Header.Get("x-amz-bucket-region")
}

func portalLoginErrorMessage(err error) string {
	switch {
	case errors.Is(err, errS3LoginRefused):
		return "Invalid credentials"
	case errors.Is(err, errNoS3Endpoint):
		return "Invalid credentials. Sign-in with an S3 access key is not available: no S3 gateway was found."
	case errors.Is(err, errS3NotHTTPS):
		glog.Warningf("S3 portal sign-in refused: %v", err)
		return "Sign-in with an S3 access key is not available: the S3 gateway address does not use HTTPS."
	case errors.Is(err, errS3AuthDisabled):
		glog.Warningf("S3 portal sign-in refused: %v", err)
		return "Sign-in with an S3 access key is not available: the S3 gateway has no users configured."
	default:
		glog.Warningf("S3 portal sign-in failed: %v", err)
		return "Cannot check the credentials: the S3 gateway is not reachable. Please try again later."
	}
}
