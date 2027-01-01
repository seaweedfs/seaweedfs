package handlers

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/gorilla/mux"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/admin/view/app"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

const (
	portalPageSize   = 200
	maxPortalParents = 64
)

// The SDK gives names such as ARNs a meaning of their own; those are no buckets here.
var portalBucketName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func (h *AdminHandlers) registerPortalRoutes(portal *mux.Router) {
	portal.HandleFunc("", h.ShowPortalBuckets).Methods(http.MethodGet)
	portal.HandleFunc("/", h.ShowPortalBuckets).Methods(http.MethodGet)
	portal.HandleFunc("/buckets/{bucket}", h.ShowPortalObjects).Methods(http.MethodGet)
	portal.HandleFunc("/buckets/{bucket}/download", h.DownloadPortalObject).Methods(http.MethodGet)
}

// ShowPortalBuckets lists the buckets the signed-in S3 user may see.
func (h *AdminHandlers) ShowPortalBuckets(w http.ResponseWriter, r *http.Request) {
	page := dash.PortalPage{}
	client, err := h.adminServer.PortalS3Client(r)
	if err != nil {
		h.renderPortalError(w, r, page, err)
		return
	}
	input := &s3.ListBucketsInput{MaxBuckets: aws.Int32(portalPageSize)}
	if token := r.URL.Query().Get("token"); token != "" {
		input.ContinuationToken = aws.String(token)
	}
	output, err := client.ListBuckets(r.Context(), input)
	if err != nil {
		h.renderPortalError(w, r, page, err)
		return
	}
	for _, bucket := range output.Buckets {
		page.Buckets = append(page.Buckets, dash.PortalBucket{
			Name:      aws.ToString(bucket.Name),
			CreatedAt: aws.ToTime(bucket.CreationDate),
		})
	}
	page.NextToken = aws.ToString(output.ContinuationToken)
	h.renderPortal(w, r, http.StatusOK, page)
}

// ShowPortalObjects lists one page of a bucket below a prefix.
func (h *AdminHandlers) ShowPortalObjects(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	page := dash.PortalPage{Bucket: mux.Vars(r)["bucket"], Prefix: prefix, Parents: portalParents(prefix)}
	if !portalBucketName.MatchString(page.Bucket) {
		page.Error = "This is not a valid bucket name."
		h.renderPortal(w, r, http.StatusBadRequest, page)
		return
	}
	client, err := h.adminServer.PortalS3Client(r)
	if err != nil {
		h.renderPortalError(w, r, page, err)
		return
	}
	input := &s3.ListObjectsV2Input{
		Bucket:       aws.String(page.Bucket),
		Prefix:       aws.String(prefix),
		Delimiter:    aws.String("/"),
		MaxKeys:      aws.Int32(portalPageSize),
		EncodingType: types.EncodingTypeUrl,
	}
	if token := r.URL.Query().Get("token"); token != "" {
		input.ContinuationToken = aws.String(token)
	}
	output, err := client.ListObjectsV2(r.Context(), input)
	if err != nil {
		h.renderPortalError(w, r, page, err)
		return
	}
	for _, common := range output.CommonPrefixes {
		folder := decodeListedKey(output.EncodingType, aws.ToString(common.Prefix))
		page.Folders = append(page.Folders, dash.PortalFolder{Name: strings.TrimPrefix(folder, prefix), Prefix: folder})
	}
	for _, object := range output.Contents {
		key := decodeListedKey(output.EncodingType, aws.ToString(object.Key))
		if key == prefix && strings.HasSuffix(key, "/") {
			continue
		}
		page.Objects = append(page.Objects, dash.PortalObject{
			Name:         strings.TrimPrefix(key, prefix[:strings.LastIndex(prefix, "/")+1]),
			Key:          key,
			Size:         aws.ToInt64(object.Size),
			LastModified: aws.ToTime(object.LastModified),
		})
	}
	page.NextToken = aws.ToString(output.NextContinuationToken)
	h.renderPortal(w, r, http.StatusOK, page)
}

// DownloadPortalObject streams an object as an attachment. Object content is
// not trusted: shown inline, it could run scripts on the origin of the admin UI.
func (h *AdminHandlers) DownloadPortalObject(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	page := dash.PortalPage{Bucket: mux.Vars(r)["bucket"], Prefix: key[:strings.LastIndex(key, "/")+1]}
	page.Parents = portalParents(page.Prefix)
	if key == "" || !portalBucketName.MatchString(page.Bucket) {
		page.Error = "A bucket and an object key are required."
		h.renderPortal(w, r, http.StatusBadRequest, page)
		return
	}
	client, err := h.adminServer.PortalS3Client(r)
	if err != nil {
		h.renderPortalError(w, r, page, err)
		return
	}

	input := &s3.GetObjectInput{Bucket: aws.String(page.Bucket), Key: aws.String(key)}
	if byteRange := r.Header.Get("Range"); byteRange != "" {
		ifRange := r.Header.Get("If-Range")
		if ifRange == "" {
			input.Range = aws.String(byteRange)
		} else if strings.HasPrefix(ifRange, `"`) {
			input.Range, input.IfMatch = aws.String(byteRange), aws.String(ifRange)
		}
	}
	object, err := client.GetObject(r.Context(), input)
	if input.IfMatch != nil && dash.S3ErrorStatus(err) == http.StatusPreconditionFailed {
		input.Range, input.IfMatch = nil, nil
		object, err = client.GetObject(r.Context(), input)
	}
	if err != nil {
		h.renderPortalError(w, r, page, err)
		return
	}
	defer object.Body.Close()

	header := w.Header()
	setHeader := func(name string, value *string) {
		if aws.ToString(value) != "" {
			header.Set(name, *value)
		}
	}
	header.Set("Content-Type", "application/octet-stream")
	setHeader("Content-Type", object.ContentType)
	setHeader("Content-Encoding", object.ContentEncoding)
	setHeader("Content-Range", object.ContentRange)
	setHeader("ETag", object.ETag)
	if object.LastModified != nil {
		header.Set("Last-Modified", object.LastModified.UTC().Format(http.TimeFormat))
	}
	if object.ContentLength != nil {
		header.Set("Content-Length", strconv.FormatInt(*object.ContentLength, 10))
	}
	header.Set("Accept-Ranges", "bytes")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": path.Base(key)}))
	if object.ContentRange != nil {
		w.WriteHeader(http.StatusPartialContent)
	}
	if _, err := io.Copy(w, object.Body); err != nil && r.Context().Err() == nil {
		glog.Warningf("portal download of %s/%s stopped: %v", page.Bucket, key, err)
	}
}

func (h *AdminHandlers) renderPortal(w http.ResponseWriter, r *http.Request, status int, page dash.PortalPage) {
	if session := dash.PortalSessionFromContext(r.Context()); session != nil {
		page.AccessKey = session.AccessKey
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	if err := app.Portal(page).Render(r.Context(), w); err != nil {
		glog.Warningf("render portal page: %v", err)
	}
}

// renderPortalError passes on what the gateway answered, and signs the browser
// out when the gateway no longer accepts its key.
func (h *AdminHandlers) renderPortalError(w http.ResponseWriter, r *http.Request, page dash.PortalPage, err error) {
	if dash.IsPortalKeyRejected(err) {
		h.adminServer.EndPortalSession(h.sessionStore, w, r)
		http.Redirect(w, r, dash.P(r.Context(), "/login?error="+url.QueryEscape("Your S3 access key is no longer valid. Please sign in again.")), http.StatusSeeOther)
		return
	}
	status := dash.S3ErrorStatus(err)
	var apiErr smithy.APIError
	if status < 400 || !errors.As(err, &apiErr) {
		glog.Warningf("portal request to the S3 gateway failed: %v", err)
		page.Error = "The S3 gateway is not reachable. Please try again later."
		h.renderPortal(w, r, http.StatusBadGateway, page)
		return
	}
	page.Error = apiErr.ErrorCode()
	if message := apiErr.ErrorMessage(); message != "" {
		page.Error += ": " + message
	}
	h.renderPortal(w, r, status, page)
}

func decodeListedKey(encoding types.EncodingType, key string) string {
	if encoding != types.EncodingTypeUrl {
		return key
	}
	decoded, err := url.QueryUnescape(key)
	if err != nil {
		return key
	}
	return decoded
}

// portalParents lists the folders above prefix. Each one carries its full
// path, so a path that is longer than any S3 key is not followed to its end.
func portalParents(prefix string) []dash.PortalFolder {
	if len(prefix) > s3_constants.MaxS3ObjectKeyLength {
		prefix = prefix[:s3_constants.MaxS3ObjectKeyLength]
	}
	var parents []dash.PortalFolder
	for start := 0; len(parents) < maxPortalParents; {
		length := strings.Index(prefix[start:], "/")
		if length < 0 {
			break
		}
		end := start + length
		parents = append(parents, dash.PortalFolder{Name: prefix[start:end], Prefix: prefix[:end+1]})
		start = end + 1
	}
	return parents
}
