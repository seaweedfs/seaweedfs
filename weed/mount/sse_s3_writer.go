package mount

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

type mountPublication struct {
	ranges    string
	revision  int64
	attempted bool
	mtime     string
	id        string
}

type cancellableChecksumReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r cancellableChecksumReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

// putMountFile publishes one seekable file or packed set of ranges. A new name must
// stay absent and a replacement must still have the ETag the mount observed at
// open. When collection is non-empty, the request uses the dedicated mount
// POST operation so an older gateway rejects it rather than falling back to
// the bucket's default collection.
func (r *SSES3Reader) putMountFile(ctx context.Context, mountRoot, fullPath, previousETag, collection string, inode uint64, body io.ReadSeeker, size int64, publication *mountPublication) (string, error) {
	if collection != "" && previousETag != "" && (inode == 0 || publication == nil) {
		return "", errors.New("mount replacement requires an inode and revision")
	}
	if inode != 0 && collection == "" {
		return "", errors.New("SSE-S3 mount write with inode requires a collection")
	}
	if !path.IsAbs(mountRoot) || path.Clean(mountRoot) != mountRoot || path.Clean(fullPath) != fullPath ||
		(mountRoot != strings.TrimSuffix(r.root, "/") && !strings.HasPrefix(mountRoot, r.root)) ||
		!strings.HasPrefix(fullPath, mountRoot+"/") || size < 0 {
		return "", errors.New("invalid S3 write path or size")
	}
	key, ok := r.objectKey(fullPath)
	if !ok || key == "" {
		return "", errors.New("file is outside mounted bucket")
	}
	// A wildcard or a list would turn an observed-version update into a
	// weaker precondition. Only accept one strong entity tag.
	if previousETag != "" && (len(previousETag) < 2 || previousETag[0] != '"' ||
		previousETag[len(previousETag)-1] != '"' || strings.ContainsAny(previousETag[1:len(previousETag)-1], "\"\r\n")) {
		return "", errors.New("expected one quoted ETag for S3 replacement")
	}
	// Check the staged file before sending any bytes. A zero ContentLength
	// can otherwise turn a non-empty body into an SDK streaming upload.
	if body == nil {
		return "", errors.New("missing staged S3 write body")
	}
	length, err := body.Seek(0, io.SeekEnd)
	if err != nil {
		return "", err
	}
	if length != size {
		return "", fmt.Errorf("staged S3 write has %d bytes, expected %d", length, size)
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	client, endpoint, err := r.gatewayClient(ctx, "")
	if err != nil {
		return "", err
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" {
		return "", errors.New("SSE-S3 writes require an HTTPS gateway")
	}
	req := &s3.PutObjectInput{
		Bucket: aws.String(r.bucket), Key: aws.String(key),
		ContentLength: aws.Int64(size), ServerSideEncryption: types.ServerSideEncryptionAes256,
	}
	if size > 0 {
		req.Body = body
	}
	if previousETag == "" {
		req.IfNoneMatch = aws.String("*")
	} else {
		req.IfMatch = aws.String(previousETag)
	}
	opt := []func(*s3.Options){func(o *s3.Options) {
		// Never replay a conditional mutation after an ambiguous response.
		o.RetryMaxAttempts = 1
		o.HTTPClient = r.redirectSafeClient()
	}}
	if collection != "" {
		// Use a fixed checksum header; the SDK's optional aws-chunked
		// trailer mode is a different wire protocol from this operation.
		checksum := sha256.New()
		n, err := io.Copy(checksum, cancellableChecksumReader{ctx, body})
		if err != nil {
			return "", err
		}
		if n != size {
			return "", fmt.Errorf("staged S3 write changed size: got %d, expected %d", n, size)
		}
		if _, err := body.Seek(0, io.SeekStart); err != nil {
			return "", err
		}
		req.ChecksumSHA256 = aws.String(base64.StdEncoding.EncodeToString(checksum.Sum(nil)))
		opt = append(opt, func(o *s3.Options) {
			o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
			o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
				return stack.Build.Add(middleware.BuildMiddlewareFunc("MountSSES3Collection", func(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
					request, ok := in.Request.(*smithyhttp.Request)
					if !ok {
						return middleware.BuildOutput{}, middleware.Metadata{}, errors.New("expected an HTTP request for a mount write")
					}
					// Build runs before SigV4 signing. The signed method/query are distinct
					// from ordinary PUT, so an older gateway cannot publish the object.
					request.Method = http.MethodPost
					q := make(url.Values, 1)
					q.Set(s3_constants.MountSSES3CollectionQuery, collection)
					if inode != 0 {
						q.Set(s3_constants.MountSSES3InodeQuery, strconv.FormatUint(inode, 10))
					}
					if publication != nil {
						q.Set(s3_constants.MountSSES3RevisionQuery, strconv.FormatInt(publication.revision, 10))
						if publication.ranges != "" {
							q.Set(s3_constants.MountSSES3RangesQuery, publication.ranges)
						}
						if publication.mtime != "" {
							q.Set(s3_constants.MountSSES3MtimeQuery, publication.mtime)
						}
						if publication.id != "" {
							q.Set(s3_constants.MountSSES3UploadQuery, publication.id)
						}
					}
					request.URL.RawQuery = q.Encode()
					return next.HandleBuild(ctx, in)
				}), middleware.After)
			})
		})
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if publication != nil {
		// Signing runs earlier in Finalize, so a credential failure sent nothing.
		opt = append(opt, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
				return stack.Finalize.Add(middleware.FinalizeMiddlewareFunc("MountSSES3Sent", func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
					publication.attempted = true
					return next.HandleFinalize(ctx, in)
				}), middleware.After)
			})
		})
	}
	resp, err := client.PutObject(ctx, req, opt...)
	if err != nil {
		var sendErr *smithyhttp.RequestSendError
		if errors.As(err, &sendErr) && ctx.Err() == nil {
			r.evictGatewayClient(client)
		}
		// A failed dial sent nothing; a written POST is never retried.
		var dialErr *net.OpError
		if publication != nil && errors.As(err, &dialErr) && dialErr.Op == "dial" {
			publication.attempted = false
		}
		return "", err
	}
	if resp.ServerSideEncryption != types.ServerSideEncryptionAes256 || aws.ToString(resp.ETag) == "" {
		return "", fmt.Errorf("gateway did not confirm SSE-S3 and ETag for %q", key)
	}
	return *resp.ETag, nil
}
