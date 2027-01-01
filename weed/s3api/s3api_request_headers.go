package s3api

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// maxRequestHeaders is far more than clients send. Policies go through the headers for
// each key of a request.
const maxRequestHeaders = 1000

// OneValuePerHeader runs before authentication, so that the signature, the
// policies and the handlers read one and the same value of a header.
func OneValuePerHeader(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header) > maxRequestHeaders {
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidRequest, fmt.Sprintf("The request has more than %d headers.", maxRequestHeaders))
			return
		}
		if name := settleHeaderLines(r.Header); name != "" {
			glog.V(2).Infof("reject %s %s: header %s is sent more than once", r.Method, r.URL.Path, name)
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidRequest, fmt.Sprintf("The header %s has more than one value.", name))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// settleHeaderLines trims the values, which net/http does for HTTP/1.1 only, and
// joins the lines of a list the way signatures do. It returns the name of a
// header that takes a single value and has several.
func settleHeaderLines(headers http.Header) (repeated string) {
	for name, values := range headers {
		for i, value := range values {
			values[i] = strings.Trim(value, " \t")
		}
		if len(values) < 2 {
			continue
		}
		if isListHeader(name) {
			headers[name] = []string{strings.Join(values, ",")}
		} else if hasSeveralValues(name, values) {
			return name
		}
	}
	return ""
}

func isListHeader(name string) bool {
	switch name {
	case s3_constants.AmzObjectAttributes, "X-Amz-Optional-Object-Attributes",
		s3_constants.IfMatch, s3_constants.IfNoneMatch, "Cache-Control", "Content-Language", "X-Forwarded-For":
		return true
	}
	return strings.HasPrefix(name, s3_constants.AmzUserMetaPrefix) || strings.HasPrefix(name, "X-Amz-Grant-")
}

// hasSeveralValues reports whether the lines of a header that takes one value are
// refused. Some HTTP clients repeat a standard header with the same value.
func hasSeveralValues(name string, values []string) bool {
	switch name {
	case "Range", "If-Range", s3_constants.IfModifiedSince, s3_constants.IfUnmodifiedSince,
		"Content-Type", "Content-Md5", "Content-Disposition", "Expires", "Date":
		for _, value := range values[1:] {
			if value != values[0] {
				return true
			}
		}
		return false
	}
	return strings.HasPrefix(name, "X-Amz-") || strings.HasPrefix(name, "X-Seaweedfs-")
}

// canonicalHeaderValue returns the form of a header value that is signed. Clients
// differ in the whitespace they normalize, which trim stands for, but only text
// has any other than spaces. Spaces in the name of an object or in tags count.
func canonicalHeaderValue(name, value string, trim func(string) string) string {
	switch name = http.CanonicalHeaderKey(name); {
	case name == "X-Amz-Copy-Source", name == s3_constants.AmzRenameSource,
		name == s3_constants.AmzObjectTagging, name == s3_constants.AmzMetaSnowballPrefix:
		return value
	case isTextHeader(name):
		return trim(value)
	}
	return strings.Join(strings.FieldsFunc(value, func(r rune) bool { return r == ' ' }), " ")
}

func isTextHeader(name string) bool {
	return strings.HasPrefix(name, s3_constants.AmzUserMetaPrefix) || name == "Content-Disposition"
}

// keepSignedValues sets the headers of a request to the values that its signature
// covers. Whitespace inside a text stays as the client sent it.
func keepSignedValues(signedHeaders http.Header, trim func(string) string) {
	for name, values := range signedHeaders {
		for i, value := range values {
			signed := canonicalHeaderValue(name, value, trim)
			if isTextHeader(http.CanonicalHeaderKey(name)) {
				// The Java SDK signs other whitespace than spaces and tabs at the ends.
				if text := strings.TrimSpace(value); trim(text) == signed {
					signed = text
				} else {
					signed = value
				}
			}
			values[i] = signed
		}
	}
}
