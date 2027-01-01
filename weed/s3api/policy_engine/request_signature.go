package policy_engine

import (
	"context"
	"crypto/tls"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Values of s3:authType and s3:signatureversion:
// https://docs.aws.amazon.com/AmazonS3/latest/developerguide/bucket-policy-s3-sigv4-conditions.html
const (
	authTypeHeader = "REST-HEADER"
	authTypeQuery  = "REST-QUERY-STRING"
	authTypePost   = "POST"

	signatureV2 = "AWS"
	signatureV4 = "AWS4-HMAC-SHA256"
)

type requestSignature struct {
	authType, version string
	signedAt          time.Time // zero if the signature does not tell
}

type signatureKey struct{}

// WithFormUpload marks a signed browser-based POST upload, whose signature is a
// form field that RequestConditionValues cannot see. signedAt is zero for a
// signature of version 2, which has no time.
func WithFormUpload(ctx context.Context, signedAt time.Time) context.Context {
	signature := requestSignature{authTypePost, signatureV4, signedAt}
	if signedAt.IsZero() {
		signature.version = signatureV2
	}
	return context.WithValue(ctx, signatureKey{}, signature)
}

// WithSignatureOf makes a request under ctx, made on behalf of r, have the signature of r.
func WithSignatureOf(ctx context.Context, r *http.Request) context.Context {
	if signature, signed := signatureOf(r); signed {
		return context.WithValue(ctx, signatureKey{}, signature)
	}
	return ctx
}

// signatureOf returns the signature that the request is authenticated with. A request can
// come with several, of which authentication checks one and ignores the others, so they
// are looked for in its order. Else a header that nobody checks would decide a policy.
func signatureOf(r *http.Request) (signature requestSignature, signed bool) {
	if given, ok := r.Context().Value(signatureKey{}).(requestSignature); ok {
		return given, true
	}
	header, query := r.Header.Get("Authorization"), r.URL.Query()
	inHeader := strings.HasPrefix(header, signatureV4)
	switch {
	case !inHeader && strings.HasPrefix(header, signatureV2):
		return requestSignature{authTypeHeader, signatureV2, time.Time{}}, true
	case query.Has("AWSAccessKeyId"):
		return requestSignature{authTypeQuery, signatureV2, time.Time{}}, true
	case query.Has("X-Amz-Credential"):
		signedAt, _ := time.Parse("20060102T150405Z", query.Get("X-Amz-Date"))
		return requestSignature{authTypeQuery, signatureV4, signedAt}, true
	case inHeader:
		return requestSignature{authTypeHeader, signatureV4, time.Time{}}, true
	}
	return requestSignature{}, false
}

// addSignatureValues adds the condition keys about how the request is signed and encrypted.
func addSignatureValues(values map[string][]string, r *http.Request, now time.Time) {
	if signature, signed := signatureOf(r); signed {
		values["s3:authType"] = []string{signature.authType}
		values["s3:signatureversion"] = []string{signature.version}
		if signature.authType != authTypeHeader {
			// AWS has 0 for version 2, which does not tell the time.
			var age time.Duration
			if !signature.signedAt.IsZero() {
				age = now.Sub(signature.signedAt)
			}
			values["s3:signatureAge"] = []string{strconv.FormatInt(age.Milliseconds(), 10)}
		}
	}
	if r.TLS != nil {
		values["s3:TlsVersion"] = []string{strings.TrimPrefix(tls.VersionName(r.TLS.Version), "TLS ")}
	}
}
