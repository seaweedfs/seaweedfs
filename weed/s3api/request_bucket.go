package s3api

import (
	"context"
	"math"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// requestBucket is the bucket that a request addresses, as it was before anything
// was decided on the request. What the request writes is stored in that bucket only:
// one that was made under the same name since has rules of its own.
type requestBucket struct {
	s3a   *S3ApiServer
	name  string
	inode uint64
}

// noBucketInode is for a request that came before its bucket. No entry has it, as
// inodes are positive int64.
const noBucketInode = math.MaxUint64

type requestBucketKey struct{}

func requestBucketOf(ctx context.Context) *requestBucket {
	b, _ := ctx.Value(requestBucketKey{}).(*requestBucket)
	return b
}

// noteBucket records the bucket of a request that can write an object.
func (s3a *S3ApiServer) noteBucket(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if bucket, object := s3_constants.GetBucketAndObject(r); r.Method == http.MethodPost || r.Method == http.MethodPut && object != "" {
			b := &requestBucket{s3a: s3a, name: bucket}
			if code := b.look(); code != s3err.ErrNone {
				s3err.WriteErrorResponse(w, r, code)
				return
			}
			r = r.WithContext(context.WithValue(r.Context(), requestBucketKey{}, b))
		}
		next.ServeHTTP(w, r)
	})
}

func (b *requestBucket) look() s3err.ErrorCode {
	config, code := b.s3a.getBucketConfig(b.name)
	switch code {
	case s3err.ErrNone:
		b.inode = config.Inode
	case s3err.ErrNoSuchBucket:
		b.inode = noBucketInode
	default:
		return code
	}
	return s3err.ErrNone
}

// checkNewBucket is for a write whose bucket was made after the request came, which
// the request itself may have done. It decides for that bucket what was decided
// without one.
func (s3a *S3ApiServer) checkNewBucket(r *http.Request, object string) s3err.ErrorCode {
	b := requestBucketOf(r.Context())
	if b == nil || b.inode != noBucketInode {
		return s3err.ErrNone
	}
	if code := b.look(); code != s3err.ErrNone || b.inode == noBucketInode {
		return code
	}
	if policyReq, ok := r.Context().Value(policyRequestKey{}).(*http.Request); ok {
		r = policyReq
	}
	if _, err := s3a.validateTableBucketObjectPathOrVerify(b.name, object); err != nil {
		return s3err.ErrAccessDenied
	}
	code, _ := s3a.checkPolicyWithEntry(r, b.name, object, string(s3_constants.ACTION_WRITE), "", nil)
	return code
}
