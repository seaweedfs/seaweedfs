package s3api

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// conditionalWriteKeys returns the condition keys with which a policy asks for
// conditional writes and deletes, for a request that needs s3Action:
// https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html
//
// A header counts in the forms that S3 takes for the operation. It refuses a write with
// "*" in If-Match, or with an ETag in If-None-Match. This server does not, but such a
// write replaces nearly any object, which is what these policies are to prevent.
func conditionalWriteKeys(r *http.Request, s3Action string) map[string][]string {
	keys := make(map[string][]string)
	// The value has no quotes, whether the client sends them or not.
	ifMatch := strings.Trim(r.Header.Get(s3_constants.IfMatch), `"`)
	ifNoneMatch := r.Header.Get(s3_constants.IfNoneMatch)
	switch s3Action {
	case s3_constants.S3_ACTION_PUT_OBJECT, s3_constants.S3_ACTION_COMPLETE_MULTIPART:
		keys["s3:ObjectCreationOperation"] = []string{strconv.FormatBool(true)}
		if ifMatch == "*" {
			ifMatch = ""
		}
		if ifNoneMatch == "*" {
			keys["s3:if-none-match"] = []string{ifNoneMatch}
		}
	case s3_constants.S3_ACTION_CREATE_MULTIPART, s3_constants.S3_ACTION_UPLOAD_PART, s3_constants.S3_ACTION_UPLOAD_PART_COPY:
		keys["s3:ObjectCreationOperation"] = []string{strconv.FormatBool(false)}
		return keys
	case s3_constants.S3_ACTION_DELETE_OBJECT:
	default:
		return keys
	}
	if ifMatch != "" {
		keys["s3:if-match"] = []string{ifMatch}
	}
	return keys
}

// requestWithIfMatch returns r with ifMatch as its If-Match, or without one: the condition
// on a key that the If-Match of the request itself does not name.
func requestWithIfMatch(r *http.Request, ifMatch string) *http.Request {
	keyReq := new(http.Request)
	*keyReq = *r
	keyReq.Header = r.Header.Clone()
	keyReq.Header.Del(s3_constants.IfMatch)
	if ifMatch != "" {
		keyReq.Header.Set(s3_constants.IfMatch, ifMatch)
	}
	return keyReq
}
