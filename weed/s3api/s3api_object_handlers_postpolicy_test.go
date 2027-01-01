package s3api

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPostPolicyKeyNormalization tests that object keys from presigned POST
// are properly normalized without leading slashes and with duplicate slashes removed.
// This ensures consistent key handling across the S3 API.
func TestPostPolicyKeyNormalization(t *testing.T) {
	tests := []struct {
		name           string
		key            string
		expectedObject string // Expected normalized object key
	}{
		{
			name:           "key without leading slash",
			key:            "test_image.png",
			expectedObject: "test_image.png",
		},
		{
			name:           "key with leading slash",
			key:            "/test_image.png",
			expectedObject: "test_image.png",
		},
		{
			name:           "key with path without leading slash",
			key:            "folder/subfolder/test_image.png",
			expectedObject: "folder/subfolder/test_image.png",
		},
		{
			name:           "key with path with leading slash",
			key:            "/folder/subfolder/test_image.png",
			expectedObject: "folder/subfolder/test_image.png",
		},
		{
			name:           "simple filename",
			key:            "file.txt",
			expectedObject: "file.txt",
		},
		{
			name:           "key with duplicate slashes",
			key:            "folder//subfolder///file.txt",
			expectedObject: "folder/subfolder/file.txt",
		},
		{
			name:           "key with leading duplicate slashes",
			key:            "//folder/file.txt",
			expectedObject: "folder/file.txt",
		},
		{
			name:           "key with trailing slash",
			key:            "folder/",
			expectedObject: "folder/",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Use the actual NormalizeObjectKey function
			object := s3_constants.NormalizeObjectKey(tt.key)

			// Verify the normalized object matches expected
			assert.Equal(t, tt.expectedObject, object,
				"Key should be normalized correctly")

			// Verify path construction would be correct
			bucket := "my-bucket"
			bucketsPath := "/buckets"
			expectedPath := bucketsPath + "/" + bucket + "/" + tt.expectedObject
			actualPath := bucketsPath + "/" + bucket + "/" + object

			assert.Equal(t, expectedPath, actualPath,
				"File path should be correctly constructed with slash between bucket and key")

			// Verify we don't have double slashes (except at the start which is fine)
			assert.NotContains(t, actualPath[1:], "//",
				"Path should not contain double slashes")
		})
	}
}

// TestNormalizeObjectKey tests the NormalizeObjectKey function directly
func TestNormalizeObjectKey(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"empty string", "", ""},
		{"simple file", "file.txt", "file.txt"},
		{"with leading slash", "/file.txt", "file.txt"},
		{"path without slash", "a/b/c.txt", "a/b/c.txt"},
		{"path with slash", "/a/b/c.txt", "a/b/c.txt"},
		{"duplicate slashes", "a//b///c.txt", "a/b/c.txt"},
		{"leading duplicates", "///a/b.txt", "a/b.txt"},
		{"all duplicates", "//a//b//", "a/b/"},
		{"just slashes", "///", ""},
		{"trailing slash", "folder/", "folder/"},
		{"backslash to forward slash", "folder\\file.txt", "folder/file.txt"},
		{"windows path", "folder\\subfolder\\file.txt", "folder/subfolder/file.txt"},
		{"mixed slashes", "a/b\\c/d", "a/b/c/d"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := s3_constants.NormalizeObjectKey(tt.input)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// TestPostPolicyFilenameSubstitution tests the ${filename} substitution in keys
func TestPostPolicyFilenameSubstitution(t *testing.T) {
	tests := []struct {
		name             string
		keyTemplate      string
		uploadedFilename string
		expectedKey      string
	}{
		{
			name:             "filename at end",
			keyTemplate:      "uploads/${filename}",
			uploadedFilename: "photo.jpg",
			expectedKey:      "uploads/photo.jpg",
		},
		{
			name:             "filename in middle",
			keyTemplate:      "user/files/${filename}/original",
			uploadedFilename: "document.pdf",
			expectedKey:      "user/files/document.pdf/original",
		},
		{
			name:             "no substitution needed",
			keyTemplate:      "static/file.txt",
			uploadedFilename: "ignored.txt",
			expectedKey:      "static/file.txt",
		},
		{
			name:             "filename only",
			keyTemplate:      "${filename}",
			uploadedFilename: "myfile.png",
			expectedKey:      "myfile.png",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Simulate the substitution logic from PostPolicyBucketHandler
			key := tt.keyTemplate
			if tt.uploadedFilename != "" && strings.Contains(key, "${filename}") {
				key = strings.Replace(key, "${filename}", tt.uploadedFilename, -1)
			}

			// Normalize using the actual function
			object := s3_constants.NormalizeObjectKey(key)

			assert.Equal(t, tt.expectedKey, object,
				"Key should be correctly substituted and normalized")
		})
	}
}

// TestExtractPostPolicyFormValues tests the form value extraction
func TestExtractPostPolicyFormValues(t *testing.T) {
	tests := []struct {
		name          string
		key           string
		contentType   string
		fileContent   string
		fileName      string
		expectSuccess bool
	}{
		{
			name:          "basic upload",
			key:           "test.txt",
			contentType:   "text/plain",
			fileContent:   "hello world",
			fileName:      "upload.txt",
			expectSuccess: true,
		},
		{
			name:          "upload with path key",
			key:           "folder/subfolder/test.txt",
			contentType:   "application/octet-stream",
			fileContent:   "binary data",
			fileName:      "data.bin",
			expectSuccess: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create multipart form
			var buf bytes.Buffer
			writer := multipart.NewWriter(&buf)

			// Add form fields
			writer.WriteField("key", tt.key)
			writer.WriteField("Content-Type", tt.contentType)

			// Add file
			part, err := writer.CreateFormFile("file", tt.fileName)
			assert.NoError(t, err)
			_, err = io.WriteString(part, tt.fileContent)
			assert.NoError(t, err)

			err = writer.Close()
			assert.NoError(t, err)

			// Parse the form
			reader := multipart.NewReader(&buf, writer.Boundary())
			form, err := reader.ReadForm(5 * 1024 * 1024)
			assert.NoError(t, err)
			defer form.RemoveAll()

			// Extract values using the actual function
			filePart, fileName, fileContentType, fileSize, formValues, err := extractPostPolicyFormValues(form)

			if tt.expectSuccess {
				assert.NoError(t, err)
				assert.NotNil(t, filePart)
				assert.Equal(t, tt.fileName, fileName)
				assert.NotEmpty(t, fileContentType)
				assert.Greater(t, fileSize, int64(0))
				assert.Equal(t, tt.key, formValues.Get("Key"))

				filePart.Close()
			}
		})
	}
}

// A part is a form field by its name, with or without a filename, as AWS reads
// the form; only "file" is the upload.
func TestExtractPostPolicyFormValuesWithFilenames(t *testing.T) {
	extract := func(t *testing.T, write func(*multipart.Writer)) (io.ReadCloser, string, http.Header, error) {
		var buf bytes.Buffer
		writer := multipart.NewWriter(&buf)
		write(writer)
		require.NoError(t, writer.Close())
		form, err := multipart.NewReader(&buf, writer.Boundary()).ReadForm(5 * 1024 * 1024)
		require.NoError(t, err)
		t.Cleanup(func() { form.RemoveAll() })
		filePart, fileName, _, _, formValues, err := extractPostPolicyFormValues(form)
		return filePart, fileName, formValues, err
	}
	withFilename := func(writer *multipart.Writer, name, value string) {
		part, err := writer.CreateFormFile(name, name)
		require.NoError(t, err)
		_, err = io.WriteString(part, value)
		require.NoError(t, err)
	}
	content := func(t *testing.T, filePart io.ReadCloser) string {
		require.NotNil(t, filePart)
		data, err := io.ReadAll(filePart)
		require.NoError(t, err)
		return string(data)
	}

	t.Run("fields with a filename", func(t *testing.T) {
		filePart, fileName, formValues, err := extract(t, func(w *multipart.Writer) {
			withFilename(w, "key", "a/b.txt")
			withFilename(w, "x-amz-meta-color", "blue")
			withFilename(w, "file", "payload")
		})
		require.NoError(t, err)
		assert.Equal(t, "a/b.txt", formValues.Get("Key"))
		assert.Equal(t, "blue", formValues.Get("X-Amz-Meta-Color"))
		assert.Empty(t, formValues["File"])
		assert.Equal(t, "file", fileName)
		assert.Equal(t, "payload", content(t, filePart))
	})
	t.Run("file sent without a filename", func(t *testing.T) {
		filePart, _, formValues, err := extract(t, func(w *multipart.Writer) {
			withFilename(w, "key", "a/b.txt")
			require.NoError(t, w.WriteField("file", "payload"))
		})
		require.NoError(t, err)
		assert.Equal(t, "a/b.txt", formValues.Get("Key"))
		assert.Equal(t, "payload", content(t, filePart))
	})
	t.Run("empty file without a filename", func(t *testing.T) {
		filePart, _, _, err := extract(t, func(w *multipart.Writer) {
			withFilename(w, "key", "a/b.txt")
			require.NoError(t, w.WriteField("file", ""))
		})
		require.NoError(t, err)
		assert.Empty(t, content(t, filePart))
	})
	t.Run("no file", func(t *testing.T) {
		filePart, _, _, err := extract(t, func(w *multipart.Writer) {
			withFilename(w, "key", "a/b.txt")
		})
		require.NoError(t, err)
		assert.Nil(t, filePart)
	})
	t.Run("field too large", func(t *testing.T) {
		_, _, _, err := extract(t, func(w *multipart.Writer) {
			withFilename(w, "x-amz-meta-big", strings.Repeat("a", 1024*1024+1))
			withFilename(w, "file", "payload")
		})
		assert.Error(t, err)
	})
	t.Run("too many large fields", func(t *testing.T) {
		_, _, _, err := extract(t, func(w *multipart.Writer) {
			for i := 0; i < 11; i++ {
				withFilename(w, fmt.Sprintf("x-amz-meta-%d", i), strings.Repeat("a", 1024*1024))
			}
			withFilename(w, "file", "payload")
		})
		assert.Error(t, err)
	})
}

// TestPostPolicyPathConstruction is an integration-style test that verifies
// the complete path construction logic
func TestPostPolicyPathConstruction(t *testing.T) {
	s3a := &S3ApiServer{
		option: &S3ApiServerOption{
			BucketsPath: "/buckets",
		},
	}

	tests := []struct {
		name         string
		bucket       string
		formKey      string // Key as it would come from form (may not have leading slash)
		expectedPath string
	}{
		{
			name:         "simple key without slash - the bug case",
			bucket:       "my-bucket",
			formKey:      "test_image.png",
			expectedPath: "/buckets/my-bucket/test_image.png",
		},
		{
			name:         "simple key with slash",
			bucket:       "my-bucket",
			formKey:      "/test_image.png",
			expectedPath: "/buckets/my-bucket/test_image.png",
		},
		{
			name:         "nested path without leading slash",
			bucket:       "uploads",
			formKey:      "2024/01/photo.jpg",
			expectedPath: "/buckets/uploads/2024/01/photo.jpg",
		},
		{
			name:         "nested path with leading slash",
			bucket:       "uploads",
			formKey:      "/2024/01/photo.jpg",
			expectedPath: "/buckets/uploads/2024/01/photo.jpg",
		},
		{
			name:         "key with duplicate slashes",
			bucket:       "my-bucket",
			formKey:      "folder//file.txt",
			expectedPath: "/buckets/my-bucket/folder/file.txt",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Use the actual NormalizeObjectKey function
			object := s3_constants.NormalizeObjectKey(tt.formKey)

			// Construct path as done in PostPolicyBucketHandler
			filePath := s3a.option.BucketsPath + "/" + tt.bucket + "/" + object

			assert.Equal(t, tt.expectedPath, filePath,
				"File path should be correctly constructed")

			// Verify bucket and key are properly separated
			assert.Contains(t, filePath, tt.bucket+"/",
				"Bucket should be followed by a slash")
		})
	}
}

// canonicalFormValues builds an http.Header mirroring how
// extractPostPolicyFormValues canonicalizes the keys in the POST form.
func canonicalFormValues(pairs map[string]string) http.Header {
	h := make(http.Header)
	for k, v := range pairs {
		h[http.CanonicalHeaderKey(k)] = []string{v}
	}
	return h
}

// TestApplyPostPolicyFormHeaders_ForwardsAcl ensures the acl form field is
// promoted to the X-Amz-Acl header on the underlying PUT.
func TestApplyPostPolicyFormHeaders_ForwardsAcl(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/bucket", nil)
	formValues := canonicalFormValues(map[string]string{
		"acl": "public-read",
	})

	applyPostPolicyFormHeaders(r, formValues)

	assert.Equal(t, "public-read", r.Header.Get(s3_constants.AmzCannedAcl))
	assert.Equal(t, "public-read", r.Header.Get("X-Amz-Acl"))
	// The raw "Acl" form key must not be copied verbatim onto the request.
	assert.Empty(t, r.Header.Get("Acl"))
}

// TestApplyPostPolicyFormHeaders_ForwardsContentHeaders ensures the
// Content-Encoding and Content-Language form fields are copied to the
// request header so they reach the underlying PUT.
func TestApplyPostPolicyFormHeaders_ForwardsContentHeaders(t *testing.T) {
	tests := []struct {
		name   string
		header string
		value  string
	}{
		{
			name:   "Content-Encoding",
			header: "Content-Encoding",
			value:  "gzip",
		},
		{
			name:   "Content-Language",
			header: "Content-Language",
			value:  "en-US",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/bucket", nil)
			formValues := canonicalFormValues(map[string]string{
				tt.header: tt.value,
			})

			applyPostPolicyFormHeaders(r, formValues)

			assert.Equal(t, tt.value, r.Header.Get(tt.header))
		})
	}
}

// TestApplyPostPolicyFormHeaders_ForwardsXAmzHeaders ensures arbitrary
// x-amz-* form fields (storage class, tagging, SSE, object lock, website
// redirect, metadata) are all forwarded to the request.
func TestApplyPostPolicyFormHeaders_ForwardsXAmzHeaders(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/bucket", nil)
	formValues := canonicalFormValues(map[string]string{
		"x-amz-storage-class":             "STANDARD_IA",
		"x-amz-tagging":                   "project=alpha&env=prod",
		"x-amz-server-side-encryption":    "AES256",
		"x-amz-object-lock-mode":          "GOVERNANCE",
		"x-amz-website-redirect-location": "/redirected",
		"x-amz-meta-foo":                  "bar",
	})

	applyPostPolicyFormHeaders(r, formValues)

	assert.Equal(t, "STANDARD_IA", r.Header.Get("X-Amz-Storage-Class"))
	assert.Equal(t, "project=alpha&env=prod", r.Header.Get("X-Amz-Tagging"))
	assert.Equal(t, "AES256", r.Header.Get("X-Amz-Server-Side-Encryption"))
	assert.Equal(t, "GOVERNANCE", r.Header.Get("X-Amz-Object-Lock-Mode"))
	assert.Equal(t, "/redirected", r.Header.Get("X-Amz-Website-Redirect-Location"))
	assert.Equal(t, "bar", r.Header.Get("X-Amz-Meta-Foo"))
}

// TestApplyPostPolicyFormHeaders_SkipsReserved ensures POST-policy
// mechanism fields (signatures, key, bucket, success actions, etc.) are not
// leaked as headers on the forwarded PUT.
func TestApplyPostPolicyFormHeaders_SkipsReserved(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/bucket", nil)
	formValues := canonicalFormValues(map[string]string{
		"Policy":                  "base64-encoded-policy",
		"Signature":               "v2-signature",
		"AWSAccessKeyId":          "AKIAEXAMPLE",
		"x-amz-signature":         "v4-signature",
		"x-amz-credential":        "AKIAEXAMPLE/20260417/us-east-1/s3/aws4_request",
		"x-amz-algorithm":         "AWS4-HMAC-SHA256",
		"x-amz-date":              "20260417T000000Z",
		"x-amz-security-token":    "session-token",
		"key":                     "uploads/file.txt",
		"file":                    "ignored",
		"bucket":                  "my-bucket",
		"success_action_redirect": "https://example.com/ok",
		"success_action_status":   "201",
		"redirect":                "https://example.com/legacy",
	})

	applyPostPolicyFormHeaders(r, formValues)

	reserved := []string{
		"Policy",
		"Signature",
		"Awsaccesskeyid",
		"X-Amz-Signature",
		"X-Amz-Credential",
		"X-Amz-Algorithm",
		"X-Amz-Date",
		"X-Amz-Security-Token",
		"Key",
		"File",
		"Bucket",
		"Success_action_redirect",
		"Success_action_status",
		"Redirect",
	}
	for _, k := range reserved {
		assert.Empty(t, r.Header.Get(k), "reserved field %q must not be forwarded", k)
	}
}

// TestApplyPostPolicyFormHeaders_KeepsExistingCacheControl is a regression
// check that the headers previously forwarded (Cache-Control, Expires,
// Content-Disposition) remain forwarded by the refactored helper.
func TestApplyPostPolicyFormHeaders_KeepsExistingCacheControl(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/bucket", nil)
	formValues := canonicalFormValues(map[string]string{
		"Cache-Control":       "max-age=3600",
		"Expires":             "Wed, 21 Oct 2026 07:28:00 GMT",
		"Content-Disposition": `attachment; filename="report.pdf"`,
	})

	applyPostPolicyFormHeaders(r, formValues)

	assert.Equal(t, "max-age=3600", r.Header.Get("Cache-Control"))
	assert.Equal(t, "Wed, 21 Oct 2026 07:28:00 GMT", r.Header.Get("Expires"))
	assert.Equal(t, `attachment; filename="report.pdf"`, r.Header.Get("Content-Disposition"))
}

// TestApplyPostPolicyFormHeaders_IgnoresContentType ensures Content-Type is
// left alone by the helper (it is set by the caller from either the form
// value or the uploaded file part just before invoking the helper).
func TestApplyPostPolicyFormHeaders_IgnoresContentType(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/bucket", nil)
	r.Header.Set("Content-Type", "image/png")
	formValues := canonicalFormValues(map[string]string{
		"Content-Type": "text/plain",
	})

	applyPostPolicyFormHeaders(r, formValues)

	// The helper must not overwrite the Content-Type that the handler has
	// already resolved from the form or from the file part.
	assert.Equal(t, "image/png", r.Header.Get("Content-Type"))
}

// TestPostPolicyBucketHandlerKeyExtraction tests that the handler correctly
// extracts and normalizes the key from a POST request
func TestPostPolicyBucketHandlerKeyExtraction(t *testing.T) {
	// Create a minimal S3ApiServer for testing
	s3a := &S3ApiServer{
		option: &S3ApiServerOption{
			BucketsPath: "/buckets",
		},
		iam: &IdentityAccessManagement{},
	}

	tests := []struct {
		name        string
		bucket      string
		key         string
		wantPathHas string // substring that must be in the constructed path
	}{
		{
			name:        "key without leading slash",
			bucket:      "test-bucket",
			key:         "simple-file.txt",
			wantPathHas: "/test-bucket/simple-file.txt",
		},
		{
			name:        "key with leading slash",
			bucket:      "test-bucket",
			key:         "/prefixed-file.txt",
			wantPathHas: "/test-bucket/prefixed-file.txt",
		},
		{
			name:        "key with duplicate slashes",
			bucket:      "test-bucket",
			key:         "folder//nested///file.txt",
			wantPathHas: "/test-bucket/folder/nested/file.txt",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Create multipart form body
			var buf bytes.Buffer
			writer := multipart.NewWriter(&buf)

			// Add required fields
			writer.WriteField("key", tt.key)
			writer.WriteField("Policy", "") // Empty policy for this test

			// Add file
			part, _ := writer.CreateFormFile("file", "test.txt")
			part.Write([]byte("test content"))
			writer.Close()

			// Create request
			req := httptest.NewRequest(http.MethodPost, "/"+tt.bucket, &buf)
			req.Header.Set("Content-Type", writer.FormDataContentType())

			// Set up mux vars (simulating router)
			req = mux.SetURLVars(req, map[string]string{"bucket": tt.bucket})

			// Parse form to extract key
			reader, _ := req.MultipartReader()
			form, _ := reader.ReadForm(5 * 1024 * 1024)
			defer form.RemoveAll()

			_, _, _, _, formValues, _ := extractPostPolicyFormValues(form)

			// Apply the same normalization as PostPolicyBucketHandler
			object := s3_constants.NormalizeObjectKey(formValues.Get("Key"))

			// Construct path
			filePath := s3a.option.BucketsPath + "/" + tt.bucket + "/" + object

			assert.Contains(t, filePath, tt.wantPathHas,
				"Path should contain properly separated bucket and key")
		})
	}
}

func TestPostPolicyBucketHandlerRejectsTraversalKey(t *testing.T) {
	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	assert.NoError(t, writer.WriteField("key", "uploads/../../victim-bucket/secret"))
	assert.NoError(t, writer.WriteField("Policy", ""))
	part, err := writer.CreateFormFile("file", "payload.txt")
	assert.NoError(t, err)
	_, err = part.Write([]byte("secret"))
	assert.NoError(t, err)
	assert.NoError(t, writer.Close())

	req := httptest.NewRequest(http.MethodPost, "/source-bucket", &buf)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req = mux.SetURLVars(req, map[string]string{"bucket": "source-bucket"})
	rec := httptest.NewRecorder()

	s3a := &S3ApiServer{
		option: &S3ApiServerOption{BucketsPath: "/buckets"},
		iam:    &IdentityAccessManagement{},
	}
	s3a.PostPolicyBucketHandler(rec, req)

	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Contains(t, rec.Body.String(), "InvalidRequest")
}

// TestPostPolicyBucketHandler_PolicyViolationReturns403 drives the handler
// end-to-end with a signed multipart POST whose policy conditions cannot be
// satisfied by the form fields. It verifies the handler responds 403
// AccessDenied with no Location redirect, rather than the old 307 Temporary
// Redirect that obscured the policy failure.
func TestPostPolicyBucketHandler_PolicyViolationReturns403(t *testing.T) {
	const (
		accessKey  = "AKIATESTTESTTEST"
		secretKey  = "secret-key-for-tests"
		region     = "us-east-1"
		service    = "s3"
		testBucket = "test-bucket"
	)

	iam := &IdentityAccessManagement{
		hashes:       make(map[string]*sync.Pool),
		hashCounters: make(map[string]*int32),
	}
	err := iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{{
			Name:        "tester",
			Credentials: []*iam_pb.Credential{{AccessKey: accessKey, SecretKey: secretKey}},
			Actions:     []string{"Admin", "Read", "Write"},
		}},
	})
	assert.NoError(t, err, "loadS3ApiConfiguration should succeed")

	s3a := &S3ApiServer{
		option: &S3ApiServerOption{BucketsPath: "/buckets"},
		iam:    iam,
	}
	// Pre-populate the bucket registry so validateTableBucketObjectPath sees
	// a non-table bucket without needing a live filer connection.
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: testBucket, IsTableBucket: false})

	now := time.Now().UTC()
	amzDate := now.Format(iso8601Format)
	yyyymmddStr := now.Format(yyyymmdd)
	credential := fmt.Sprintf("%s/%s/%s/%s/aws4_request", accessKey, yyyymmddStr, region, service)
	expiration := now.Add(1 * time.Hour).Format("2006-01-02T15:04:05.000Z")

	policyJSON := fmt.Sprintf(
		`{"expiration":"%s","conditions":[`+
			`["eq","$bucket","%s"],`+
			`["eq","$key","required.txt"],`+
			`["eq","$x-amz-credential","%s"],`+
			`["eq","$x-amz-algorithm","AWS4-HMAC-SHA256"],`+
			`["eq","$x-amz-date","%s"]`+
			`]}`,
		expiration, testBucket, credential, amzDate,
	)
	encodedPolicy := base64.StdEncoding.EncodeToString([]byte(policyJSON))

	signingKey := getSigningKey(secretKey, yyyymmddStr, region, service)
	signature := getSignature(signingKey, encodedPolicy)
	// Sanity-check: the signature must be valid hex of the expected length so
	// that doesPolicySignatureV4Match does not trip on formatting.
	_, decodeErr := hex.DecodeString(signature)
	assert.NoError(t, decodeErr, "computed signature should be hex-encoded")

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	assert.NoError(t, writer.WriteField("bucket", testBucket))
	// Deliberately mismatch the policy's required key to force a violation.
	assert.NoError(t, writer.WriteField("key", "wrong.txt"))
	assert.NoError(t, writer.WriteField("x-amz-credential", credential))
	assert.NoError(t, writer.WriteField("x-amz-algorithm", "AWS4-HMAC-SHA256"))
	assert.NoError(t, writer.WriteField("x-amz-date", amzDate))
	assert.NoError(t, writer.WriteField("policy", encodedPolicy))
	assert.NoError(t, writer.WriteField("x-amz-signature", signature))

	filePart, err := writer.CreateFormFile("file", "payload.txt")
	assert.NoError(t, err)
	_, err = filePart.Write([]byte("contents that should never be uploaded"))
	assert.NoError(t, err)
	assert.NoError(t, writer.Close())

	req := httptest.NewRequest(http.MethodPost, "/"+testBucket, &buf)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req = mux.SetURLVars(req, map[string]string{"bucket": testBucket})
	rec := httptest.NewRecorder()

	s3a.PostPolicyBucketHandler(rec, req)

	assert.Equal(t, http.StatusForbidden, rec.Code,
		"policy violation must return 403, actual body: %s", rec.Body.String())
	assert.NotEqual(t, http.StatusTemporaryRedirect, rec.Code,
		"must not return 307 Temporary Redirect on policy violation")
	assert.Empty(t, rec.Header().Get("Location"),
		"403 response must not set a redirect Location header")
	assert.Contains(t, rec.Body.String(), "AccessDenied",
		"response body should identify AccessDenied; actual body: %s", rec.Body.String())
	assert.Contains(t, rec.Body.String(), "Policy Condition failed",
		"response body should carry the specific policy-failure message; actual body: %s", rec.Body.String())
	// Guard against the signing setup silently failing before the policy
	// branch ever runs, which would make the 403 assertion meaningless.
	assert.NotContains(t, rec.Body.String(), "SignatureDoesNotMatch",
		"signature must match so the handler reaches the policy-check branch")
	assert.NotContains(t, rec.Body.String(), "InvalidAccessKeyId",
		"access key must be known so the handler reaches the policy-check branch")
}

// With auth off there are no keys, so a POST Object form must not be rejected
// for its signature; the policy conditions still apply.
func TestPostPolicyBucketHandler_AuthDisabledSkipsSignature(t *testing.T) {
	const testBucket = "test-bucket"

	iam := &IdentityAccessManagement{
		hashes:       make(map[string]*sync.Pool),
		hashCounters: make(map[string]*int32),
	}
	assert.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))
	assert.False(t, iam.isEnabled())

	s3a := &S3ApiServer{
		option: &S3ApiServerOption{BucketsPath: "/buckets"},
		iam:    iam,
	}
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: testBucket, IsTableBucket: false})

	now := time.Now().UTC()
	credential := fmt.Sprintf("ANYKEY/%s/us-east-1/s3/aws4_request", now.Format(yyyymmdd))
	policyJSON := fmt.Sprintf(`{"expiration":"%s","conditions":[{"bucket":"%s"},["eq","$key","required.txt"]]}`,
		now.Add(time.Hour).Format("2006-01-02T15:04:05.000Z"), testBucket)

	var buf bytes.Buffer
	writer := multipart.NewWriter(&buf)
	assert.NoError(t, writer.WriteField("key", "wrong.txt"))
	assert.NoError(t, writer.WriteField("x-amz-credential", credential))
	assert.NoError(t, writer.WriteField("x-amz-algorithm", "AWS4-HMAC-SHA256"))
	assert.NoError(t, writer.WriteField("x-amz-date", now.Format(iso8601Format)))
	assert.NoError(t, writer.WriteField("policy", base64.StdEncoding.EncodeToString([]byte(policyJSON))))
	assert.NoError(t, writer.WriteField("x-amz-signature", "00"))
	filePart, err := writer.CreateFormFile("file", "payload.txt")
	assert.NoError(t, err)
	_, err = filePart.Write([]byte("contents"))
	assert.NoError(t, err)
	assert.NoError(t, writer.Close())

	req := httptest.NewRequest(http.MethodPost, "/"+testBucket, &buf)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req = mux.SetURLVars(req, map[string]string{"bucket": testBucket})
	rec := httptest.NewRecorder()

	s3a.PostPolicyBucketHandler(rec, req)

	assert.NotContains(t, rec.Body.String(), "InvalidAccessKeyId")
	assert.Contains(t, rec.Body.String(), "Policy Condition failed",
		"the policy check must still run, body: %s", rec.Body.String())
}

func TestPostPolicyBucketHandler_RejectsControlCharsInHeaderFields(t *testing.T) {
	const testBucket = "test-bucket"

	tests := []struct {
		name  string
		field string
		value string
	}{
		{"content-type newline", "Content-Type", "\n"},
		{"content-type crlf", "Content-Type", "text/plain\r\nContent-MD5: x"},
		{"content-disposition newline", "Content-Disposition", "inline\n"},
		{"metadata newline", "x-amz-meta-foo", "a\nb"},
		{"name with a space", "X-Amz-Meta-Foo Bar", "a"},
		{"name that is not ASCII", "X-Amz-Server-S\u0130de-Encryption", "aws:kms"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			iam := &IdentityAccessManagement{
				hashes:       make(map[string]*sync.Pool),
				hashCounters: make(map[string]*int32),
			}
			assert.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))

			s3a := &S3ApiServer{
				option: &S3ApiServerOption{BucketsPath: "/buckets"},
				iam:    iam,
			}
			s3a.bucketRegistry = NewBucketRegistry(s3a)
			s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: testBucket, IsTableBucket: false})

			var buf bytes.Buffer
			writer := multipart.NewWriter(&buf)
			assert.NoError(t, writer.WriteField("key", "object.txt"))
			assert.NoError(t, writer.WriteField(tt.field, tt.value))
			filePart, err := writer.CreateFormFile("file", "payload.txt")
			assert.NoError(t, err)
			_, err = filePart.Write([]byte("contents"))
			assert.NoError(t, err)
			assert.NoError(t, writer.Close())

			req := httptest.NewRequest(http.MethodPost, "/"+testBucket, &buf)
			req.Header.Set("Content-Type", writer.FormDataContentType())
			req = mux.SetURLVars(req, map[string]string{"bucket": testBucket})
			rec := httptest.NewRecorder()

			s3a.PostPolicyBucketHandler(rec, req)

			assert.Equal(t, http.StatusBadRequest, rec.Code, "body: %s", rec.Body.String())
			assert.Contains(t, rec.Body.String(), "MalformedPOSTRequest")
		})
	}
}

func TestPostPolicyBucketHandlerTaggingField(t *testing.T) {
	tagSet := func(tags ...string) string {
		return "<Tagging><TagSet>" + strings.Join(tags, "") + "</TagSet></Tagging>"
	}
	tag := func(key, value string) string {
		return "<Tag><Key>" + key + "</Key><Value>" + value + "</Value></Tag>"
	}

	for _, tc := range []struct {
		name, tagging string
		amzTagging    []string
		status        int
		code          string
		stored        map[string]string
	}{
		{"stored", tagSet(tag("env", "prod"), tag("team", "a b+c")), nil, http.StatusNoContent, "",
			map[string]string{"env": "prod", "team": "a b+c"}},
		{"same x-amz-tagging", tagSet(tag("team", "a b+c"), tag("env", "prod")), []string{"env=prod&team=a+b%2Bc"}, http.StatusNoContent, "",
			map[string]string{"env": "prod", "team": "a b+c"}},
		{"different x-amz-tagging", tagSet(tag("env", "prod")), []string{"env=dev"}, http.StatusBadRequest, "InvalidRequest", nil},
		{"empty x-amz-tagging", tagSet(tag("env", "prod")), []string{""}, http.StatusBadRequest, "InvalidRequest", nil},
		{"both empty", tagSet(), []string{""}, http.StatusNoContent, "", map[string]string{}},
		{"empty tagging, x-amz-tagging set", "", []string{"env=prod"}, http.StatusBadRequest, "InvalidRequest", nil},
		{"empty tagging only", "", nil, http.StatusNoContent, "", map[string]string{}},
		{"duplicate key", tagSet(tag("env", "a"), tag("env", "b")), nil, http.StatusBadRequest, "InvalidTag", nil},
		{"empty key", tagSet(tag("", "a")), nil, http.StatusBadRequest, "InvalidTag", nil},
		{"11 tags", tagSet(tag("0", ""), tag("1", ""), tag("2", ""), tag("3", ""), tag("4", ""), tag("5", ""),
			tag("6", ""), tag("7", ""), tag("8", ""), tag("9", ""), tag("10", "")), nil, http.StatusBadRequest, "InvalidTag", nil},
		{"key too long", tagSet(tag(strings.Repeat("k", 129), "")), nil, http.StatusBadRequest, "InvalidTag", nil},
		{"value too long", tagSet(tag("k", strings.Repeat("v", 257))), nil, http.StatusBadRequest, "InvalidTag", nil},
		{"not xml", "env=prod", nil, http.StatusBadRequest, "MalformedXML", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			var buf bytes.Buffer
			writer := multipart.NewWriter(&buf)
			require.NoError(t, writer.WriteField("key", "o"))
			require.NoError(t, writer.WriteField("tagging", tc.tagging))
			for _, value := range tc.amzTagging {
				require.NoError(t, writer.WriteField("x-amz-tagging", value))
			}
			filePart, err := writer.CreateFormFile("file", "a.txt")
			require.NoError(t, err)
			_, err = filePart.Write([]byte("payload"))
			require.NoError(t, err)
			require.NoError(t, writer.Close())

			req := httptest.NewRequest(http.MethodPost, "/b", &buf)
			req.Header.Set("Content-Type", writer.FormDataContentType())
			rec := httptest.NewRecorder()
			s3a.PostPolicyBucketHandler(rec, mux.SetURLVars(req, map[string]string{"bucket": "b"}))

			assert.Equal(t, tc.status, rec.Code, "body: %s", rec.Body.String())
			assert.Contains(t, rec.Body.String(), tc.code)

			filer.mu.Lock()
			defer filer.mu.Unlock()
			entry := filer.entries["/buckets/b/o"]
			if tc.stored == nil {
				assert.Nil(t, entry)
				return
			}
			require.NotNil(t, entry)
			stored := map[string]string{}
			for key, value := range entry.Extended {
				if tagKey, ok := strings.CutPrefix(key, s3_constants.AmzObjectTagging+"-"); ok {
					stored[tagKey] = string(value)
				}
			}
			assert.Equal(t, tc.stored, stored)
		})
	}
}

func TestValidHeaderValues(t *testing.T) {
	assert.True(t, validHeaderValues(http.Header{"Content-Type": {"text/plain; charset=utf-8"}, "X-Amz-Meta-Name": {"café\tbar"}}))
	assert.False(t, validHeaderValues(http.Header{"Content-Type": {"\r\n"}}))
	assert.False(t, validHeaderValues(http.Header{"Cache-Control": {"no-cache\x00"}}))
	assert.False(t, validHeaderValues(http.Header{"X-Amz-Meta-\u212aey": {"a"}}))
}

func TestGetRedirectPostRawQueryKeepsRedirectQuery(t *testing.T) {
	redirectURL, err := url.Parse("https://lms.example.com/api/v1/files/6/create_success?uuid=abc123&include%5B%5D=avatar")
	assert.NoError(t, err)

	redirectURL.RawQuery = getRedirectPostRawQuery(redirectURL.RawQuery, "canvas-files", "attachments/6/a b.txt", "d41d8cd9")
	query := redirectURL.Query()

	assert.Equal(t, "abc123", query.Get("uuid"))
	assert.Equal(t, []string{"avatar"}, query["include[]"])
	assert.Equal(t, "canvas-files", query.Get("bucket"))
	assert.Equal(t, "attachments/6/a b.txt", query.Get("key"))
	assert.Equal(t, `"d41d8cd9"`, query.Get("etag"))
	assert.True(t, strings.HasPrefix(redirectURL.RawQuery, "uuid=abc123&include%5B%5D=avatar&"),
		"the original query must come first, unchanged: %s", redirectURL.RawQuery)

	assert.Equal(t, "bucket=b&etag=%22e%22&key=k", getRedirectPostRawQuery("", "b", "k", "e"))
}

func TestPostPolicyBucketHandlerSuccessLocation(t *testing.T) {
	s3a, _, _ := newHeaderTestServer(t, "")
	router := mux.NewRouter().SkipClean(true)
	router.Host("{bucket:.+}.s3.example.com").Subrouter().Methods(http.MethodPost).HandlerFunc(s3a.PostPolicyBucketHandler)
	router.PathPrefix("/{bucket}").Subrouter().Methods(http.MethodPost).HandlerFunc(s3a.PostPolicyBucketHandler)

	for _, tc := range []struct {
		name, target, key, status, proto, want string
	}{
		{"path style", "http://s3.example.com/b", "dir/a b.txt", "201", "", "http://s3.example.com/b/dir/a%20b.txt"},
		{"virtual host", "http://b.s3.example.com/", "dir/a b.txt", "201", "", "http://b.s3.example.com/dir/a%20b.txt"},
		{"virtual host path naming the bucket", "http://b.s3.example.com/b", "o", "201", "", "http://b.s3.example.com/o"},
		{"host not matching the domain case", "http://b.S3.EXAMPLE.COM/b", "o", "201", "", "http://b.S3.EXAMPLE.COM/b/o"},
		{"no status", "http://s3.example.com/b", "dir/a b.txt", "", "", "http://s3.example.com/b/dir/a%20b.txt"},
		{"escaped key", "http://s3.example.com/b", "a+b/100%/é", "201", "", "http://s3.example.com/b/a%2Bb/100%25/%C3%A9"},
		{"longer path", "http://s3.example.com/b/upload/", "o", "201", "", "http://s3.example.com/b/o"},
		{"IPv6 address", "http://[2001:db8::10]:8333/b/", "o", "201", "", "http://[2001:db8::10]:8333/b/o"},
		{"behind a TLS proxy", "http://s3.example.com/b", "o", "201", "https", "https://s3.example.com/b/o"},
		{"behind two proxies", "http://s3.example.com/b", "o", "201", "https, http", "https://s3.example.com/b/o"},
		{"proxies listed with spaces", "http://s3.example.com/b", "o", "201", " HTTPS , http", "https://s3.example.com/b/o"},
		{"unknown forwarded scheme", "http://s3.example.com/b", "o", "201", "javascript", "http://s3.example.com/b/o"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			writer := multipart.NewWriter(&buf)
			require.NoError(t, writer.WriteField("key", tc.key))
			require.NoError(t, writer.WriteField("success_action_status", tc.status))
			filePart, err := writer.CreateFormFile("file", "a.txt")
			require.NoError(t, err)
			_, err = filePart.Write([]byte("payload"))
			require.NoError(t, err)
			require.NoError(t, writer.Close())

			req := httptest.NewRequest(http.MethodPost, tc.target, &buf)
			req.Header.Set("Content-Type", writer.FormDataContentType())
			if tc.proto != "" {
				req.Header.Set("X-Forwarded-Proto", tc.proto)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			assert.Equal(t, tc.want, rec.Header().Get("Location"))
			if tc.status == "201" {
				assert.Equal(t, http.StatusCreated, rec.Code, "body: %s", rec.Body.String())
				assert.Contains(t, rec.Body.String(), "<Location>"+tc.want+"</Location>")
			} else {
				assert.Equal(t, http.StatusNoContent, rec.Code, "body: %s", rec.Body.String())
			}
		})
	}
}
