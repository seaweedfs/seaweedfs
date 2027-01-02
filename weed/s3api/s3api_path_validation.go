package s3api

import (
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func hasPathSegmentQuery(rawQuery string) bool {
	if strings.Contains(rawQuery, "versionId") || strings.Contains(rawQuery, "uploadId") {
		return true
	}
	if !strings.Contains(rawQuery, "%") {
		return false
	}

	for rawQuery != "" {
		field := rawQuery
		if i := strings.IndexByte(rawQuery, '&'); i >= 0 {
			field, rawQuery = rawQuery[:i], rawQuery[i+1:]
		} else {
			rawQuery = ""
		}
		if i := strings.IndexByte(field, '='); i >= 0 {
			field = field[:i]
		}
		if !strings.Contains(field, "%") {
			continue
		}
		key, err := url.QueryUnescape(field)
		if err == nil && (key == "versionId" || key == "uploadId") {
			return true
		}
	}
	return false
}

// operationSubresources are the query keys that select which operation a request
// is, so at most one may appear. The router matches them in registration order
// and the IAM action resolver in its own, so a request carrying two is
// authorized as one operation and served as another: `PUT /bucket?policy&tagging`
// authorizes as PutBucketTagging and runs PutBucketPolicy. Keys left out here
// (versionId, partNumber, prefix, ...) modify an operation instead of selecting
// one and may accompany any of these.
var operationSubresources = map[string]bool{
	"accelerate": true, "acl": true, "analytics": true, "annotation": true, "attributes": true,
	"cors": true, "default-storage-class": true, "delete": true, "encryption": true, "intelligent-tiering": true,
	"inventory": true, "legal-hold": true, "lifecycle": true, "list-type": true,
	"location": true, "logging": true, "metrics": true, "notification": true,
	"object-lock": true, "ownershipControls": true, "policy": true, "policyStatus": true,
	"publicAccessBlock": true, "renameObject": true, "replication": true,
	"requestPayment": true, "restore": true, "retention": true, "seaweedfs-quota": true,
	"select": true, "tagging": true, "torrent": true, "uploadId": true,
	"uploads": true, "versioning": true, "versions": true, "website": true,
	s3_constants.MountSSES3CollectionQuery: true,
}

func hasAmbiguousSubresource(query url.Values) bool {
	seen := 0
	for key, values := range query {
		// bucketQueryActions keys select an operation by definition, so they
		// count even if operationSubresources was not updated for them.
		_, selects := bucketQueryActions[key]
		selects = selects || operationSubresources[key]
		// The `.*` of a route stops at a newline, so such a value misses the route
		// of the key that authorization sees. part tells GetPart from ListParts.
		if (selects || key == "part") && slices.ContainsFunc(values, func(value string) bool { return strings.Contains(value, "\n") }) {
			return true
		}
		if !selects {
			continue
		}
		if seen++; seen > 1 {
			return true
		}
	}
	return false
}

const emptyVersionMessage = "Version id cannot be the empty string"

// namesEmptyVersion reports whether query has a versionId that is empty. A client that
// asks for one version and has lost its id must not get the current one instead, and
// least of all delete it.
func namesEmptyVersion(query url.Values) bool {
	return slices.Contains(query["versionId"], "")
}

func hasInvalidPathSegment(values []string) bool {
	for _, value := range values {
		if value != "" && !s3_constants.IsValidPathSegment(value) {
			return true
		}
	}
	return false
}

// validateRequestPath rejects requests whose captured {bucket}/{object} mux
// vars would normalize to a parent-directory traversal once joined into a
// filer path. The router runs with mux.NewRouter().SkipClean(true), so
// segments like `..` survive routing; the filer's util.JoinPath later collapses
// them via filepath.Join. Without this guard, `GET /bucket-A/../evil-bucket/k`
// matches as bucket=bucket-A, object=../evil-bucket/k, the filer resolves the
// read against evil-bucket, while IAM authorizes against bucket-A.
func validateRequestPath(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vars := mux.Vars(r)
		// When a var is in the matched route it must be non-empty: an empty
		// bucket would let downstream path.Join collapse it and let the object
		// key pick the bucket.
		if bucket, ok := vars["bucket"]; ok {
			if bucket == "" || !s3_constants.IsValidBucketName(bucket) {
				s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
				return
			}
			if len(bucket) > s3_constants.MaxBucketNameLength {
				s3err.WriteErrorResponse(w, r, s3err.ErrInvalidBucketName)
				return
			}
			// What keeps the name, as caches and metrics do, must not keep the
			// request line that it is a part of.
			vars["bucket"] = strings.Clone(bucket)
		}
		if object, ok := vars["object"]; ok {
			if object == "" || !s3_constants.IsValidObjectKey(object) {
				s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
				return
			}
		}
		if r.URL.RawQuery != "" {
			query := r.URL.Query()
			if hasAmbiguousSubresource(query) {
				s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
				return
			}
			// versionId and uploadId are later used as filer entry names, and
			// the encoded spelling of either still names one.
			if hasPathSegmentQuery(r.URL.RawQuery) {
				if namesEmptyVersion(query) && vars["object"] != "" {
					s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, emptyVersionMessage)
					return
				}
				if hasInvalidPathSegment(query["versionId"]) || hasInvalidPathSegment(query["uploadId"]) {
					s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}
