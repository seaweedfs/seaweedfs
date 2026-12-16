package mount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

var (
	errSSES3Permission = errors.New("S3 gateway denied object read")
	errNoS3Gateway     = errors.New("no S3 gateway is configured")
)

// SSES3Reader makes signed range requests for one mounted bucket. The S3
// gateway owns the encryption keys and applies its normal GetObject policy.
type SSES3Reader struct {
	cfg         aws.Config
	endpoints   func(context.Context) ([]string, error)
	root        string
	mountPrefix string // bucket-relative directory, including its trailing slash
	bucket      string

	clientLock sync.Mutex
	client     *s3.Client
	endpoint   string

	redirectSafeOnce sync.Once
	redirectSafe     aws.HTTPClient
}

// NewSSES3Reader reads through the S3 gateway at endpoint. The endpoint comes
// from the mount's own configuration, not from cluster registrations, because
// the mount signs its requests with the user's AWS credentials.
func NewSSES3Reader(ctx context.Context, bucketPath string, endpoint string) (*SSES3Reader, error) {
	if err := CheckSSES3ReadEndpoint(endpoint); err != nil {
		return nil, err
	}
	cfg, err := config.LoadDefaultConfig(ctx, config.WithDefaultRegion("us-east-1"))
	if err != nil {
		return nil, err
	}
	return &SSES3Reader{
		cfg: cfg,
		endpoints: func(context.Context) ([]string, error) {
			return []string{endpoint}, nil
		},
		root:   bucketPath + "/",
		bucket: path.Base(bucketPath),
	}, nil
}

// NewSSES3ReaderForMount binds the signing identity to the mounted bucket
// directory. Check the physical path and the final logical S3 key because
// version entries on the filer can resolve to a different key.
func NewSSES3ReaderForMount(ctx context.Context, bucketsPath, mountPath, endpoint string) (*SSES3Reader, error) {
	if !path.IsAbs(bucketsPath) || !path.IsAbs(mountPath) || path.Clean(mountPath) != mountPath || strings.ContainsRune(mountPath, '\\') {
		return nil, errors.New("SSE-S3 requires a canonical absolute mount path")
	}
	root := path.Clean(bucketsPath)
	relative, ok := strings.CutPrefix(mountPath, root+"/")
	if root == "/" || !ok || relative == "" {
		return nil, errors.New("SSE-S3 mount is outside the filer buckets directory")
	}
	bucket, prefix, _ := strings.Cut(relative, "/")
	if prefix == "" {
		return nil, errors.New("SSE-S3 writes require a bucket subdirectory")
	}
	if err := CheckSSES3WriteEndpoint(endpoint); err != nil {
		return nil, err
	}
	r, err := NewSSES3Reader(ctx, root+"/"+bucket, endpoint)
	if err != nil {
		return nil, err
	}
	r.mountPrefix = prefix + "/"
	return r, nil
}

// CheckSSES3WriteEndpoint validates the gateway before starting a mount child.
func CheckSSES3WriteEndpoint(endpoint string) error {
	if !validGatewayEndpoint(endpoint) || !strings.HasPrefix(endpoint, "https://") {
		return errors.New("-sseS3Write requires an HTTPS -sseS3Write.endpoint")
	}
	return nil
}

// objectKey maps a mounted file to the key it is written under. A name such as
// `a\b` is refused before any bytes are staged: the mount cannot see whether
// the gateway keeps '\' literally, and a rewritten key is refused at publish.
func (r *SSES3Reader) objectKey(fullPath string) (string, bool) {
	key, ok := strings.CutPrefix(fullPath, r.root)
	if !ok || key == "" || key == "." || key == ".." || path.IsAbs(key) || path.Clean(key) != key || strings.HasPrefix(key, "../") ||
		!strings.HasPrefix(key, r.mountPrefix) || strings.Contains(key, `\`) {
		return "", false
	}
	return key, true
}

// CheckSSES3ReadEndpoint reports why endpoint cannot serve -sseS3Read, if it cannot.
func CheckSSES3ReadEndpoint(endpoint string) error {
	if endpoint == "" {
		return errors.New("-sseS3Read requires -sseS3Read.endpoint")
	}
	if !validGatewayEndpoint(endpoint) {
		return fmt.Errorf("invalid S3 gateway endpoint %q, want an http or https URL", endpoint)
	}
	return nil
}

func validGatewayEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

// gatewayClient returns a client for the configured gateway, unless it is the
// one that just failed, and keeps it until a request cannot reach it. The mount
// configures a single endpoint; the HTTPS preference and random pick only apply
// when r.endpoints returns several, as the tests do.
func (r *SSES3Reader) gatewayClient(ctx context.Context, failed string) (*s3.Client, string, error) {
	r.clientLock.Lock()
	defer r.clientLock.Unlock()
	if r.client != nil && r.endpoint != failed {
		return r.client, r.endpoint, nil
	}
	endpoints, err := r.endpoints(ctx)
	if err != nil {
		return nil, "", err
	}
	endpoints = slices.DeleteFunc(endpoints, func(endpoint string) bool { return !validGatewayEndpoint(endpoint) })
	isHTTPS := func(endpoint string) bool {
		u, err := url.Parse(endpoint)
		return err == nil && u.Scheme == "https"
	}
	if https := slices.DeleteFunc(slices.Clone(endpoints), func(endpoint string) bool { return !isHTTPS(endpoint) }); len(https) > 0 {
		endpoints = https
	}
	endpoints = slices.DeleteFunc(endpoints, func(endpoint string) bool { return endpoint == failed })
	if len(endpoints) == 0 {
		return nil, "", errNoS3Gateway
	}
	endpoint := endpoints[rand.IntN(len(endpoints))]
	if !isHTTPS(endpoint) {
		glog.Warningf("-sseS3Read: reading %s over plain HTTP", endpoint)
	}
	r.client = s3.NewFromConfig(r.cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
		if r.mountPrefix != "" {
			o.HTTPClient = r.redirectSafeClient()
		}
	})
	r.endpoint = endpoint
	return r.client, endpoint, nil
}

func rejectGatewayRedirect(*http.Request, []*http.Request) error {
	return errors.New("S3 gateway redirects are not allowed")
}

func (r *SSES3Reader) redirectSafeClient() aws.HTTPClient {
	r.redirectSafeOnce.Do(func() { r.redirectSafe = noRedirectHTTPClient(r.cfg.HTTPClient) })
	return r.redirectSafe
}

func noRedirectHTTPClient(base aws.HTTPClient) aws.HTTPClient {
	switch c := base.(type) {
	case nil:
		b := awshttp.NewBuildableClient()
		return &http.Client{
			Transport:     b.GetTransport(),
			Timeout:       b.GetTimeout(),
			CheckRedirect: rejectGatewayRedirect,
		}
	case *http.Client:
		cloned := *c
		cloned.CheckRedirect = rejectGatewayRedirect
		return &cloned
	case *awshttp.BuildableClient:
		return &http.Client{
			Transport:     c.GetTransport(),
			Timeout:       c.GetTimeout(),
			CheckRedirect: rejectGatewayRedirect,
		}
	default:
		return base
	}
}

func (r *SSES3Reader) evictGatewayClient(client *s3.Client) {
	r.clientLock.Lock()
	if r.client == client {
		r.client = nil
		r.endpoint = ""
	}
	r.clientLock.Unlock()
}

// getObject drops the client when the gateway cannot be reached. With the
// single configured endpoint there is no other gateway to retry on, so the
// error is returned and the next read reconnects to the same endpoint.
func (r *SSES3Reader) getObject(ctx context.Context, req *s3.GetObjectInput) (*s3.GetObjectOutput, error) {
	client, endpoint, err := r.gatewayClient(ctx, "")
	if err != nil {
		return nil, err
	}
	obj, err := client.GetObject(ctx, req)
	var sendErr *smithyhttp.RequestSendError
	if !errors.As(err, &sendErr) || ctx.Err() != nil {
		return obj, err
	}
	r.evictGatewayClient(client)
	retry, _, pickErr := r.gatewayClient(ctx, endpoint)
	if pickErr != nil {
		return nil, err
	}
	return retry.GetObject(ctx, req)
}

func sseObjectETag(entry *filer_pb.Entry) string {
	if stored := string(entry.GetExtended()[s3_constants.ExtETagKey]); stored != "" {
		return `"` + strings.Trim(stored, `"`) + `"`
	}
	return `"` + filer.ETag(entry) + `"`
}

func (r *SSES3Reader) readAt(ctx context.Context, fullPath, etag, version string, size int64, buf []byte, offset int64) (int64, error) {
	body, n, err := r.openRange(ctx, fullPath, etag, version, size, offset, int64(len(buf)))
	if err != nil || n == 0 {
		return 0, err
	}
	defer body.Close()
	if _, err := io.ReadFull(body, buf[:n]); err != nil {
		return 0, err
	}
	return n, nil
}

// openRange validates the response before any bytes enter a staging file.
// The caller owns the body when the returned length is nonzero.
func (r *SSES3Reader) openRange(ctx context.Context, fullPath, etag, version string, size, offset, length int64) (io.ReadCloser, int64, error) {
	key, ok := strings.CutPrefix(fullPath, r.root)
	if !ok || key == "" || key == "." || key == ".." || path.IsAbs(key) || path.Clean(key) != key || strings.HasPrefix(key, "../") {
		return nil, 0, errNativeSSERead
	}
	versionFile := false
	if dir, name := path.Split(key); version != "" && name == "v_"+version {
		if object, found := strings.CutSuffix(strings.TrimSuffix(dir, "/"), s3_constants.VersionsFolder); found && object != "" {
			key, versionFile = object, true
		}
	}
	if !strings.HasPrefix(key, r.mountPrefix) {
		return nil, 0, errSSES3Permission
	}
	if offset < 0 || size < 0 || length < 0 {
		return nil, 0, errors.New("invalid S3 object range")
	}
	if length == 0 {
		return nil, 0, nil
	}
	if offset >= size {
		return nil, 0, io.EOF
	}
	n := min(length, size-offset)
	last := offset + n - 1
	req := &s3.GetObjectInput{
		Bucket: aws.String(r.bucket), Key: aws.String(key),
		IfMatch: aws.String(etag), Range: aws.String(fmt.Sprintf("bytes=%d-%d", offset, last)),
	}
	currentNull := version == "null" && !versionFile
	if version != "" && !currentNull {
		req.VersionId = aws.String(version)
	}
	obj, err := r.getObject(ctx, req)
	if currentNull && (err == nil && aws.ToString(obj.VersionId) != "" && aws.ToString(obj.VersionId) != version || err != nil && !isS3PermissionError(err)) {
		if err == nil {
			obj.Body.Close()
		}
		req.VersionId = aws.String(version)
		obj, err = r.getObject(ctx, req)
	}
	if err != nil {
		if isS3PermissionError(err) {
			return nil, 0, errSSES3Permission
		}
		return nil, 0, err
	}
	wantRange := fmt.Sprintf("bytes %d-%d/%d", offset, last, size)
	if aws.ToString(obj.ContentRange) != wantRange || aws.ToInt64(obj.ContentLength) != n ||
		aws.ToString(obj.ETag) != etag || obj.ServerSideEncryption != types.ServerSideEncryptionAes256 ||
		(version != "" && aws.ToString(obj.VersionId) != version && (req.VersionId != nil || aws.ToString(obj.VersionId) != "")) {
		obj.Body.Close()
		return nil, 0, errors.New("S3 response did not match the encrypted object range")
	}
	return obj.Body, n, nil
}

func isS3PermissionError(err error) bool {
	var respErr *smithyhttp.ResponseError
	return errors.As(err, &respErr) && (respErr.HTTPStatusCode() == 403 || respErr.HTTPStatusCode() == 401)
}
