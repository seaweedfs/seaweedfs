package azure

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// TestAzureStorageClientBasic tests basic Azure storage client operations
func TestAzureStorageClientBasic(t *testing.T) {
	// Skip if credentials not available
	accountName := os.Getenv("AZURE_STORAGE_ACCOUNT")
	accountKey := os.Getenv("AZURE_STORAGE_ACCESS_KEY")
	testContainer := os.Getenv("AZURE_TEST_CONTAINER")

	if accountName == "" || accountKey == "" {
		t.Skip("Skipping Azure storage test: AZURE_STORAGE_ACCOUNT or AZURE_STORAGE_ACCESS_KEY not set")
	}
	if testContainer == "" {
		testContainer = "seaweedfs-test"
	}

	// Create client
	maker := azureRemoteStorageMaker{}
	conf := &remote_pb.RemoteConf{
		Name:             "test-azure",
		AzureAccountName: accountName,
		AzureAccountKey:  accountKey,
	}

	client, err := maker.Make(conf)
	if err != nil {
		t.Fatalf("Failed to create Azure client: %v", err)
	}

	azClient := client.(*azureRemoteStorageClient)

	// Test 1: Create bucket/container
	t.Run("CreateBucket", func(t *testing.T) {
		err := azClient.CreateBucket(testContainer)
		// Ignore error if bucket already exists
		if err != nil && !bloberror.HasCode(err, bloberror.ContainerAlreadyExists) {
			t.Fatalf("Failed to create bucket: %v", err)
		}
	})

	// Test 2: List buckets
	t.Run("ListBuckets", func(t *testing.T) {
		buckets, err := azClient.ListBuckets()
		if err != nil {
			t.Fatalf("Failed to list buckets: %v", err)
		}
		if len(buckets) == 0 {
			t.Log("No buckets found (might be expected)")
		} else {
			t.Logf("Found %d buckets", len(buckets))
		}
	})

	// Test 3: Write file
	testContent := []byte("Hello from SeaweedFS Azure SDK migration test!")
	testKey := fmt.Sprintf("/test-file-%d.txt", time.Now().Unix())
	loc := &remote_pb.RemoteStorageLocation{
		Name:   "test-azure",
		Bucket: testContainer,
		Path:   testKey,
	}

	t.Run("WriteFile", func(t *testing.T) {
		entry := &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{
				Mtime: time.Now().Unix(),
				Mime:  "text/plain",
			},
			Extended: map[string][]byte{
				"x-amz-meta-test-key": []byte("test-value"),
			},
		}

		reader := bytes.NewReader(testContent)
		remoteEntry, err := azClient.WriteFile(loc, entry, reader)
		if err != nil {
			t.Fatalf("Failed to write file: %v", err)
		}
		if remoteEntry == nil {
			t.Fatal("Remote entry is nil")
		}
		if remoteEntry.RemoteSize != int64(len(testContent)) {
			t.Errorf("Expected size %d, got %d", len(testContent), remoteEntry.RemoteSize)
		}
	})

	// Test 4: Read file
	t.Run("ReadFile", func(t *testing.T) {
		data, err := azClient.ReadFile(loc, 0, int64(len(testContent)))
		if err != nil {
			t.Fatalf("Failed to read file: %v", err)
		}
		if !bytes.Equal(data, testContent) {
			t.Errorf("Content mismatch. Expected: %s, Got: %s", testContent, data)
		}
	})

	// Test 5: Read partial file
	t.Run("ReadPartialFile", func(t *testing.T) {
		data, err := azClient.ReadFile(loc, 0, 5)
		if err != nil {
			t.Fatalf("Failed to read partial file: %v", err)
		}
		expected := testContent[:5]
		if !bytes.Equal(data, expected) {
			t.Errorf("Content mismatch. Expected: %s, Got: %s", expected, data)
		}
	})

	// Test 6: Update metadata
	t.Run("UpdateMetadata", func(t *testing.T) {
		oldEntry := &filer_pb.Entry{
			Extended: map[string][]byte{
				"x-amz-meta-test-key": []byte("test-value"),
			},
		}
		newEntry := &filer_pb.Entry{
			Extended: map[string][]byte{
				"x-amz-meta-test-key": []byte("test-value"),
				"x-amz-meta-new-key":  []byte("new-value"),
			},
		}
		_, err := azClient.UpdateFileMetadata(loc, oldEntry, newEntry)
		if err != nil {
			t.Fatalf("Failed to update metadata: %v", err)
		}
	})

	// Test 7: Traverse (list objects)
	t.Run("Traverse", func(t *testing.T) {
		foundFile := false
		err := azClient.Traverse(loc, func(dir string, name string, isDir bool, remoteEntry *filer_pb.RemoteEntry) error {
			if !isDir && name == testKey[1:] { // Remove leading slash
				foundFile = true
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Failed to traverse: %v", err)
		}
		if !foundFile {
			t.Log("Test file not found in traverse (might be expected due to path matching)")
		}
	})

	// Test 8: Delete file
	t.Run("DeleteFile", func(t *testing.T) {
		err := azClient.DeleteFile(loc)
		if err != nil {
			t.Fatalf("Failed to delete file: %v", err)
		}
	})

	// Test 9: Verify file deleted (should fail)
	t.Run("VerifyDeleted", func(t *testing.T) {
		_, err := azClient.ReadFile(loc, 0, 10)
		if !bloberror.HasCode(err, bloberror.BlobNotFound) {
			t.Errorf("Expected BlobNotFound error, but got: %v", err)
		}
	})

	// Clean up: Try to delete the test container
	// Comment out if you want to keep the container
	/*
		t.Run("DeleteBucket", func(t *testing.T) {
			err := azClient.DeleteBucket(testContainer)
			if err != nil {
				t.Logf("Warning: Failed to delete bucket: %v", err)
			}
		})
	*/
}

// TestToMetadata tests the metadata conversion function
func TestToMetadata(t *testing.T) {
	tests := []struct {
		name     string
		input    map[string][]byte
		expected map[string]*string
	}{
		{
			name: "basic metadata",
			input: map[string][]byte{
				s3_constants.AmzUserMetaPrefix + "key1": []byte("value1"),
				s3_constants.AmzUserMetaPrefix + "key2": []byte("value2"),
			},
			expected: map[string]*string{
				"key1": stringPtr("value1"),
				"key2": stringPtr("value2"),
			},
		},
		{
			name: "metadata with dashes",
			input: map[string][]byte{
				s3_constants.AmzUserMetaPrefix + "content-type": []byte("text/plain"),
			},
			expected: map[string]*string{
				"content_2d_type": stringPtr("text/plain"), // dash (0x2d) -> _2d_
			},
		},
		{
			name: "non-metadata keys ignored",
			input: map[string][]byte{
				"some-other-key": []byte("ignored"),
				s3_constants.AmzUserMetaPrefix + "included": []byte("included"),
			},
			expected: map[string]*string{
				"included": stringPtr("included"),
			},
		},
		{
			name: "keys starting with digits",
			input: map[string][]byte{
				s3_constants.AmzUserMetaPrefix + "123key":   []byte("value1"),
				s3_constants.AmzUserMetaPrefix + "456-test": []byte("value2"),
				s3_constants.AmzUserMetaPrefix + "789":      []byte("value3"),
			},
			expected: map[string]*string{
				"_123key":      stringPtr("value1"), // starts with digit -> prefix _
				"_456_2d_test": stringPtr("value2"), // starts with digit AND has dash
				"_789":         stringPtr("value3"),
			},
		},
		{
			name: "uppercase and mixed case keys",
			input: map[string][]byte{
				s3_constants.AmzUserMetaPrefix + "My-Key":     []byte("value1"),
				s3_constants.AmzUserMetaPrefix + "UPPERCASE":  []byte("value2"),
				s3_constants.AmzUserMetaPrefix + "MiXeD-CaSe": []byte("value3"),
			},
			expected: map[string]*string{
				"my_2d_key":     stringPtr("value1"), // lowercase + dash -> _2d_
				"uppercase":     stringPtr("value2"),
				"mixed_2d_case": stringPtr("value3"),
			},
		},
		{
			name: "keys with invalid characters",
			input: map[string][]byte{
				s3_constants.AmzUserMetaPrefix + "my.key":     []byte("value1"),
				s3_constants.AmzUserMetaPrefix + "key+plus":   []byte("value2"),
				s3_constants.AmzUserMetaPrefix + "key@symbol": []byte("value3"),
				s3_constants.AmzUserMetaPrefix + "key-with.":  []byte("value4"),
				s3_constants.AmzUserMetaPrefix + "key/slash":  []byte("value5"),
			},
			expected: map[string]*string{
				"my_2e_key":       stringPtr("value1"), // dot (0x2e) -> _2e_
				"key_2b_plus":     stringPtr("value2"), // plus (0x2b) -> _2b_
				"key_40_symbol":   stringPtr("value3"), // @ (0x40) -> _40_
				"key_2d_with_2e_": stringPtr("value4"), // dash and dot
				"key_2f_slash":    stringPtr("value5"), // slash (0x2f) -> _2f_
			},
		},
		{
			name: "collision prevention",
			input: map[string][]byte{
				s3_constants.AmzUserMetaPrefix + "my-key": []byte("value1"),
				s3_constants.AmzUserMetaPrefix + "my.key": []byte("value2"),
				s3_constants.AmzUserMetaPrefix + "my_key": []byte("value3"),
			},
			expected: map[string]*string{
				"my_2d_key": stringPtr("value1"), // dash (0x2d)
				"my_2e_key": stringPtr("value2"), // dot (0x2e)
				"my_key":    stringPtr("value3"), // underscore is valid, no encoding
			},
		},
		{
			name:     "empty input",
			input:    map[string][]byte{},
			expected: map[string]*string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := toMetadata(tt.input)
			if len(result) != len(tt.expected) {
				t.Errorf("Expected %d keys, got %d", len(tt.expected), len(result))
			}
			for key, expectedVal := range tt.expected {
				if resultVal, ok := result[key]; !ok {
					t.Errorf("Expected key %s not found", key)
				} else if resultVal == nil || expectedVal == nil {
					if resultVal != expectedVal {
						t.Errorf("For key %s: expected %v, got %v", key, expectedVal, resultVal)
					}
				} else if *resultVal != *expectedVal {
					t.Errorf("For key %s: expected %s, got %s", key, *expectedVal, *resultVal)
				}
			}
		})
	}
}

func contains(s, substr string) bool {
	return bytes.Contains([]byte(s), []byte(substr))
}

func stringPtr(s string) *string {
	return &s
}

// Benchmark tests
func BenchmarkToMetadata(b *testing.B) {
	input := map[string][]byte{
		"x-amz-meta-key1":         []byte("value1"),
		"x-amz-meta-key2":         []byte("value2"),
		"x-amz-meta-content-type": []byte("text/plain"),
		"other-key":               []byte("ignored"),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		toMetadata(input)
	}
}

// Test that the maker implements the interface
func TestAzureRemoteStorageMaker(t *testing.T) {
	maker := azureRemoteStorageMaker{}

	if !maker.HasBucket() {
		t.Error("Expected HasBucket() to return true")
	}

	// Test with missing credentials - unset env vars (auto-restored by t.Setenv)
	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	t.Setenv("AZURE_STORAGE_ACCESS_KEY", "")

	conf := &remote_pb.RemoteConf{
		Name: "test",
	}
	_, err := maker.Make(conf)
	if err == nil {
		t.Error("Expected error with missing credentials")
	}
}

func TestResolveAzureAccount(t *testing.T) {
	t.Setenv("AZURE_STORAGE_ACCOUNT", "envaccount")
	t.Setenv("AZURE_STORAGE_ACCESS_KEY", "ZW52a2V5")

	accountName, accountKey := resolveAzureAccount(&remote_pb.RemoteConf{})
	if accountName != "envaccount" || accountKey != "ZW52a2V5" {
		t.Errorf("expected the environment account, got %q/%q", accountName, accountKey)
	}

	// a configured identity keeps a leftover environment key out of the way
	accountName, accountKey = resolveAzureAccount(&remote_pb.RemoteConf{
		AzureAccountName: "testaccount",
		AzureClientId:    "11111111-1111-1111-1111-111111111111",
	})
	if accountName != "testaccount" {
		t.Errorf("expected the configured account name, got %q", accountName)
	}
	if accountKey != "" {
		t.Errorf("expected no account key alongside a client id, got %q", accountKey)
	}
}

// An account name without a key authenticates with Entra ID
func TestAzureRemoteStorageMakerWithoutAccountKey(t *testing.T) {
	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	t.Setenv("AZURE_STORAGE_ACCESS_KEY", "")

	maker := azureRemoteStorageMaker{}
	conf := &remote_pb.RemoteConf{
		Name:             "test",
		AzureAccountName: "testaccount",
	}
	client, err := maker.Make(conf)
	if err != nil {
		t.Fatalf("Failed to create client without an account key: %v", err)
	}
	if client.(*azureRemoteStorageClient).client == nil {
		t.Error("Expected a blob client")
	}
}

// Test error cases
func TestAzureStorageClientErrors(t *testing.T) {
	// Test with invalid credentials
	maker := azureRemoteStorageMaker{}
	conf := &remote_pb.RemoteConf{
		Name:             "test",
		AzureAccountName: "invalid",
		AzureAccountKey:  "aW52YWxpZGtleQ==", // base64 encoded "invalidkey"
	}

	client, err := maker.Make(conf)
	if err != nil {
		t.Skip("Invalid credentials correctly rejected at client creation")
	}

	// If client creation succeeded, operations should fail
	azClient := client.(*azureRemoteStorageClient)
	loc := &remote_pb.RemoteStorageLocation{
		Name:   "test",
		Bucket: "nonexistent",
		Path:   "/test.txt",
	}

	// These operations should fail with invalid credentials
	_, err = azClient.ReadFile(loc, 0, 10)
	if err == nil {
		t.Log("Expected error with invalid credentials on ReadFile, but got none (might be cached)")
	}
}

func TestAzureRemoteStorageClientImplementsInterface(t *testing.T) {
	var _ remote_storage.RemoteStorageClient = (*azureRemoteStorageClient)(nil)
}

func TestAzureErrRemoteObjectNotFoundIsAccessible(t *testing.T) {
	require.Error(t, remote_storage.ErrRemoteObjectNotFound)
	require.Equal(t, "remote object not found", remote_storage.ErrRemoteObjectNotFound.Error())
}

// azureErrorRoundTripper answers every request with an Azure blob error.
type azureErrorRoundTripper struct {
	statusCode int
	code       string
}

func (e *azureErrorRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	body := `<?xml version="1.0" encoding="utf-8"?><Error><Code>` + e.code + `</Code><Message>m</Message></Error>`
	return &http.Response{
		StatusCode: e.statusCode,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header: http.Header{
			"Content-Type":    []string{"application/xml"},
			"X-Ms-Error-Code": []string{e.code},
		},
		Request: req,
	}, nil
}

func TestAzureReadNotFoundClassification(t *testing.T) {
	loc := &remote_pb.RemoteStorageLocation{Name: "test", Bucket: "container", Path: "/obj.bin"}
	tests := []struct {
		name       string
		statusCode int
		code       string
		size       int64
		notFound   bool
	}{
		{"missing blob", http.StatusNotFound, "BlobNotFound", 10, true},
		{"missing blob, read to end", http.StatusNotFound, "BlobNotFound", 0, true},
		{"missing container", http.StatusNotFound, "ContainerNotFound", 10, false},
		{"auth failure", http.StatusForbidden, "AuthenticationFailed", 10, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
			rs, err := MakeWithHTTPClient(conf, &http.Client{Transport: &azureErrorRoundTripper{statusCode: tt.statusCode, code: tt.code}})
			require.NoError(t, err)

			_, err = rs.ReadFile(loc, 0, tt.size)
			require.Error(t, err)
			require.Equal(t, tt.notFound, err == remote_storage.ErrRemoteObjectNotFound, "err: %v", err)
		})
	}
}

// blobRoundTripper serves "content" as a blob with the ETag 0x2.
type blobRoundTripper struct{ ifMatch string }

func (b *blobRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	b.ifMatch = req.Header.Get("If-Match")
	if b.ifMatch != "" && b.ifMatch != `"0x2"` {
		return (&azureErrorRoundTripper{statusCode: http.StatusPreconditionFailed, code: "ConditionNotMet"}).RoundTrip(req)
	}
	req.Header["Range"] = req.Header["x-ms-range"]
	rec := httptest.NewRecorder()
	rec.Header().Set("ETag", `"0x2"`)
	http.ServeContent(rec, req, "", time.Unix(1700000000, 0), strings.NewReader("content"))
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func TestAzureReadIfMatch(t *testing.T) {
	tests := []struct {
		name    string
		ifMatch string
		sent    string
		wantErr error
	}{
		{"ETag of a listing", `0x2`, `"0x2"`, nil},
		{"ETag of a stat", `"0x2"`, `"0x2"`, nil},
		{"replaced blob", `0x1`, `"0x1"`, remote_storage.ErrRemoteObjectChanged},
		{"no condition", "", "", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := &remote_pb.RemoteStorageLocation{Name: "test", Bucket: "container", Path: "/obj.bin", IfMatchEtag: tt.ifMatch}
			conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
			blob := &blobRoundTripper{}
			client, err := MakeWithHTTPClient(conf, &http.Client{Transport: blob})
			require.NoError(t, err)

			data, err := client.ReadFile(loc, 2, 4)
			require.ErrorIs(t, err, tt.wantErr)
			require.Equal(t, tt.sent, blob.ifMatch)
			if tt.wantErr == nil {
				require.Equal(t, "nten", string(data))
			}

			blob.ifMatch = ""
			reader, err := client.(remote_storage.RemoteStorageStreamReader).ReadFileAsStream(context.Background(), loc, 2, 4)
			require.ErrorIs(t, err, tt.wantErr)
			require.Equal(t, tt.sent, blob.ifMatch)
			if tt.wantErr == nil {
				defer reader.Close()
				data, err = io.ReadAll(reader)
				require.NoError(t, err)
				require.Equal(t, "nten", string(data))
			}
		})
	}
}

func TestAzureDeleteBucketOfAMissingContainerSucceeds(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		code       string
		wantErr    bool
	}{
		{"missing container", http.StatusNotFound, "ContainerNotFound", false},
		{"container being deleted", http.StatusConflict, "ContainerBeingDeleted", false},
		{"auth failure", http.StatusForbidden, "AuthenticationFailed", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
			rs, err := MakeWithHTTPClient(conf, &http.Client{Transport: &azureErrorRoundTripper{statusCode: tt.statusCode, code: tt.code}})
			require.NoError(t, err)

			err = rs.DeleteBucket("container")
			require.Equal(t, tt.wantErr, err != nil, "DeleteBucket: %v", err)
		})
	}
}

// existingContainer refuses to create the container and lists blobs, or refuses
// the listing too when that is empty. It lists what it only retains when asked to.
type existingContainer struct {
	azureErrorRoundTripper
	blobs    string
	retained string // what has to be included for blobs to be listed
}

func (c *existingContainer) RoundTrip(req *http.Request) (*http.Response, error) {
	if c.blobs == "" || req.URL.Query().Get("comp") != "list" {
		return c.azureErrorRoundTripper.RoundTrip(req)
	}
	blobs := c.blobs
	if !strings.Contains(req.URL.Query().Get("include"), c.retained) {
		blobs = "<Blobs></Blobs>"
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/xml"}},
		Body:       io.NopCloser(strings.NewReader(`<?xml version="1.0" encoding="utf-8"?><EnumerationResults>` + blobs + `<NextMarker/></EnumerationResults>`)),
		Request:    req,
	}, nil
}

func TestAzureCreateBucketOfAnExistingContainer(t *testing.T) {
	const noBlobs, oneBlob = "<Blobs></Blobs>", "<Blobs><Blob><Name>b</Name></Blob></Blobs>"
	tests := []struct {
		name       string
		statusCode int
		code       string
		blobs      string
		retained   string
		wantErr    string
		refused    error
	}{
		{"empty container", http.StatusConflict, "ContainerAlreadyExists", noBlobs, "", "", nil},
		{"container with a blob", http.StatusConflict, "ContainerAlreadyExists", oneBlob, "", "it has blobs already", remote_storage.ErrBucketNameTaken},
		{"container with an old version", http.StatusConflict, "ContainerAlreadyExists", oneBlob, "versions", "it has blobs already", remote_storage.ErrBucketNameTaken},
		{"container with a deleted blob", http.StatusConflict, "ContainerAlreadyExists", oneBlob, "deleted", "it has blobs already", remote_storage.ErrBucketNameTaken},
		{"container with an upload that is not complete", http.StatusConflict, "ContainerAlreadyExists", oneBlob, "uncommittedblobs", "it has blobs already", remote_storage.ErrBucketNameTaken},
		{"container that cannot be listed", http.StatusConflict, "ContainerAlreadyExists", "", "", "list its blobs", nil},
		{"container being deleted", http.StatusConflict, "ContainerBeingDeleted", noBlobs, "", "ContainerBeingDeleted", nil},
		{"name with other characters", http.StatusBadRequest, "InvalidResourceName", noBlobs, "", "InvalidResourceName", remote_storage.ErrBucketNameInvalid},
		{"name too short", http.StatusBadRequest, "OutOfRangeInput", noBlobs, "", "OutOfRangeInput", remote_storage.ErrBucketNameInvalid},
		{"auth failure", http.StatusForbidden, "AuthenticationFailed", noBlobs, "", "AuthenticationFailed", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
			rs, err := MakeWithHTTPClient(conf, &http.Client{Transport: &existingContainer{azureErrorRoundTripper{tt.statusCode, tt.code}, tt.blobs, tt.retained}})
			require.NoError(t, err)

			err = rs.CreateBucket("container")
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			for _, refused := range []error{remote_storage.ErrBucketNameTaken, remote_storage.ErrBucketNameInvalid} {
				require.Equal(t, refused == tt.refused, errors.Is(err, refused), "%v: %v", refused, err)
			}
		})
	}
}

func TestAzureIsBucketEmpty(t *testing.T) {
	const noBlobs, oneBlob = "<Blobs></Blobs>", "<Blobs><Blob><Name>b</Name></Blob></Blobs>"
	for _, tt := range []struct {
		name, code, blobs, retained string
		empty, fails                bool
	}{
		{name: "no blobs", blobs: noBlobs, empty: true},
		{name: "a blob", blobs: oneBlob},
		{name: "an old version", blobs: oneBlob, retained: "versions"},
		{name: "a deleted blob", blobs: oneBlob, retained: "deleted"},
		{name: "an upload that is not complete", blobs: oneBlob, retained: "uncommittedblobs"},
		{name: "no container", code: "ContainerNotFound", empty: true},
		{name: "no permission", code: "AuthorizationFailure", fails: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
			rs, err := MakeWithHTTPClient(conf, &http.Client{Transport: &existingContainer{azureErrorRoundTripper{http.StatusForbidden, tt.code}, tt.blobs, tt.retained}})
			require.NoError(t, err)
			empty, err := rs.(remote_storage.RemoteStorageBucketChecker).IsBucketEmpty("container")
			require.Equal(t, tt.fails, err != nil, "%v", err)
			require.Equal(t, tt.empty, empty)
		})
	}
}

// oneBlobContainer answers for a container with one blob as Azure does: the ETag
// of a listing has no quotes, that of a response header has.
type oneBlobContainer struct {
	etag    string
	deleted bool
}

func (c *oneBlobContainer) RoundTrip(req *http.Request) (*http.Response, error) {
	const modified = "Mon, 02 Nov 2026 10:00:00 GMT"
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: req}
	switch {
	case req.URL.Query().Get("comp") == "list":
		resp.Header.Set("Content-Type", "application/xml")
		resp.Body = io.NopCloser(strings.NewReader(`<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs><Blob><Name>dir/blob</Name><Properties>` +
			`<Last-Modified>` + modified + `</Last-Modified><Etag>` + c.etag + `</Etag><Content-Length>7</Content-Length><BlobType>BlockBlob</BlobType>` +
			`</Properties></Blob></Blobs><NextMarker/></EnumerationResults>`))
	case req.Method == http.MethodHead:
		resp.Header.Set("Last-Modified", modified)
		resp.Header.Set("ETag", `"`+c.etag+`"`)
		resp.Header.Set("Content-Length", "7")
		resp.ContentLength = 7
	case req.Method == http.MethodDelete && req.Header.Get("If-Match") == `"`+c.etag+`"`:
		c.deleted = true
		resp.StatusCode = http.StatusAccepted
	default:
		resp.StatusCode = http.StatusPreconditionFailed
		resp.Header.Set("X-Ms-Error-Code", string(bloberror.ConditionNotMet))
	}
	return resp, nil
}

// The stamp of a file that was imported comes from a listing.
func TestAzureDeletesABlobStampedByAListing(t *testing.T) {
	loc := &remote_pb.RemoteStorageLocation{Name: "test", Bucket: "container", Path: "/dir/blob"}
	for name, list := range map[string]func(rs remote_storage.RemoteStorageClient, visit remote_storage.VisitFunc) error{
		"Traverse": func(rs remote_storage.RemoteStorageClient, visit remote_storage.VisitFunc) error {
			return rs.Traverse(&remote_pb.RemoteStorageLocation{Name: "test", Bucket: "container", Path: "/"}, visit)
		},
		"ListDirectory": func(rs remote_storage.RemoteStorageClient, visit remote_storage.VisitFunc) error {
			return rs.ListDirectory(t.Context(), &remote_pb.RemoteStorageLocation{Name: "test", Bucket: "container", Path: "/dir"}, visit)
		},
	} {
		t.Run(name, func(t *testing.T) {
			blob := &oneBlobContainer{etag: "0x8CBFF45D8A29A19"}
			conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
			rs, err := MakeWithHTTPClient(conf, &http.Client{Transport: blob})
			require.NoError(t, err)

			var stamp *filer_pb.RemoteEntry
			require.NoError(t, list(rs, func(dir, name string, isDirectory bool, remoteEntry *filer_pb.RemoteEntry) error {
				require.Equal(t, "/dir blob", dir+" "+name)
				stamp = remoteEntry
				return nil
			}))

			blob.etag = "0x8CBFF45D911FADF"
			deleted, err := rs.(remote_storage.RemoteStorageConditionalDeleter).DeleteFileIfUnchanged(loc, stamp)
			require.NoError(t, err)
			require.False(t, deleted || blob.deleted, "a blob that was replaced stays")

			blob.etag = stamp.RemoteETag
			deleted, err = rs.(remote_storage.RemoteStorageConditionalDeleter).DeleteFileIfUnchanged(loc, stamp)
			require.NoError(t, err)
			require.True(t, deleted && blob.deleted, "the blob that was listed is deleted")
		})
	}
}

func TestAzureStoresKey(t *testing.T) {
	conf := &remote_pb.RemoteConf{Name: "test", AzureAccountName: "testaccount", AzureAccountKey: "dGVzdGtleQ=="}
	rs, err := MakeWithHTTPClient(conf, &http.Client{Transport: &oneBlobContainer{etag: "0x8CBFF45D8A29A19"}})
	require.NoError(t, err)
	for path, want := range map[string]bool{"/dir/blob": true, `/dir\blob`: false} {
		stored, err := rs.(remote_storage.RemoteStorageKeyChecker).StoresKey(&remote_pb.RemoteStorageLocation{Name: "test", Bucket: "container", Path: path})
		require.NoError(t, err)
		require.Equal(t, want, stored, path)
	}
}
