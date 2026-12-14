package mount

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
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
)

// Query keys shared with the S3 gateway's mount SSE-S3 write endpoint.
const (
	mountSSES3CollectionQuery = "weed-mount-sse-s3"
	mountSSES3InodeQuery      = "weed-mount-inode"
)

// putFileWithPlacement publishes one complete, seekable file. A new name must
// stay absent and a replacement must still have the ETag the mount observed at
// open. When collection is non-empty, the request uses the dedicated mount
// POST operation so an older gateway rejects it rather than falling back to
// the bucket's default collection.
func (r *SSES3Reader) putFileWithPlacement(ctx context.Context, mountRoot, fullPath, previousETag, collection string, inode uint64, body io.ReadSeeker, size int64) (string, error) {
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
	if previousETag != "" && (len(previousETag) < 3 || previousETag[0] != '"' ||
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
	// Do not replay a conditional mutation after an ambiguous response.
	opt := []func(*s3.Options){func(o *s3.Options) { o.RetryMaxAttempts = 1 }}
	if collection != "" {
		// Use a fixed checksum header; the SDK's optional aws-chunked
		// trailer mode is a different wire protocol from this operation.
		checksum := sha256.New()
		n, err := io.Copy(checksum, body)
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
					q.Set(mountSSES3CollectionQuery, collection)
					if inode != 0 {
						q.Set(mountSSES3InodeQuery, strconv.FormatUint(inode, 10))
					}
					request.URL.RawQuery = q.Encode()
					return next.HandleBuild(ctx, in)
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
		return "", err
	}
	if resp.ServerSideEncryption != types.ServerSideEncryptionAes256 || aws.ToString(resp.ETag) == "" {
		return "", fmt.Errorf("gateway did not confirm SSE-S3 and ETag for %q", key)
	}
	return *resp.ETag, nil
}
