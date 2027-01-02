package s3api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
)

// The metadata files that the Iceberg catalog writes follow the default
// encryption of the bucket, inline and in chunks. The catalog and S3 read them.
func TestTableMetadataFollowsBucketDefaultEncryption(t *testing.T) {
	useSSES3KeyManagerForTest(t, testSuperKey(17))
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	for _, tc := range []struct {
		name       string
		encryption *s3_pb.EncryptionConfiguration
		sseType    filer_pb.SSEType
		header     string
	}{
		{"none", nil, filer_pb.SSEType_NONE, ""},
		{"AES256", &s3_pb.EncryptionConfiguration{SseAlgorithm: EncryptionTypeAES256}, filer_pb.SSEType_SSE_S3, s3_constants.SSEAlgorithmAES256},
		{"aws:kms", &s3_pb.EncryptionConfiguration{SseAlgorithm: EncryptionTypeKMS, KmsKeyId: kmsKey.KeyID}, filer_pb.SSEType_SSE_KMS, s3_constants.SSEAlgorithmKMS},
	} {
		for _, size := range []int{100, 1 << 20} {
			t.Run(fmt.Sprintf("%s %d", tc.name, size), func(t *testing.T) {
				s3a, _, fs := newRowsTestServerOnFiler(t)
				s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)
				volume := startPlainVolume(t)
				fs.VolumeURL = volume.addr
				files := 0
				fs.OnAssignVolume(func(req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
					files++
					return &filer_pb.AssignVolumeResponse{FileId: fmt.Sprintf("7,%02x01234567", files), Count: req.Count, Location: &filer_pb.Location{Url: volume.addr, PublicUrl: volume.addr}}, nil
				})
				addRowsIdentity(s3a, "root", s3_constants.ACTION_ADMIN)
				if tc.encryption != nil {
					require.Equal(t, s3err.ErrNone, s3a.updateEncryptionConfiguration(rowsTestBucket, tc.encryption))
				}
				catalog := mux.NewRouter().SkipClean(true)
				iceberg.NewServer(s3a, s3a).RegisterRoutes(catalog)
				serve := func(handler http.Handler, method, target, body string) *httptest.ResponseRecorder {
					r := httptest.NewRequest(method, "http://localhost:8333"+target, strings.NewReader(body))
					signRowsRequest(t, r, "root", strings.NewReader(body))
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, r)
					require.Equal(t, http.StatusOK, w.Code, "%s %s: %.500s", method, target, w.Body.String())
					return w
				}

				filler := make([]byte, size)
				for i := range filler {
					filler[i] = 'a' + byte(rand.IntN(26))
				}
				var table struct {
					Location string `json:"metadata-location"`
				}
				created := serve(catalog, http.MethodPost, "/v1/"+rowsTestBucket+"/namespaces/ns/tables",
					`{"name":"deals","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"amount","required":false,"type":"long"}]},"properties":{"note":"`+string(filler)+`"}}`)
				require.NoError(t, json.Unmarshal(created.Body.Bytes(), &table))
				key, ok := strings.CutPrefix(table.Location, "s3://"+rowsTestBucket+"/")
				require.True(t, ok, table.Location)

				file := s3tables.GetTableBucketPath(rowsTestBucket) + "/" + key
				found, err := filer_pb.LookupEntry(t.Context(), fs.Client, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(file), Name: path.Base(file)})
				require.NoError(t, err)
				require.Equal(t, size > 1000, len(found.Entry.Chunks) > 0)
				stored := found.Entry.Content
				for _, chunk := range found.Entry.Chunks {
					require.Equal(t, tc.sseType, chunk.SseType)
					stored = append(stored, volume.stored(chunk.GetFileIdString())...)
				}
				require.Equal(t, tc.encryption == nil, bytes.Contains(stored, []byte("format-version")))

				object := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					s3a.GetObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": rowsTestBucket, "object": key}))
				})
				got := serve(object, http.MethodGet, "/"+rowsTestBucket+"/"+key, "")
				require.Equal(t, tc.header, got.Header().Get(s3_constants.AmzServerSideEncryption))
				require.Contains(t, got.Body.String(), string(filler))

				// The catalog reads the file, and so does a gateway that adds rows.
				read, err := iceberg.MetadataAtLocation(t.Context(), s3a, rowsTestBucket, table.Location)
				require.NoError(t, err)
				require.Equal(t, got.Body.Bytes(), read)
				read, err = newTableRowIngester(s3a).readMetadataFile(t.Context(), rowsTestBucket, table.Location)
				require.NoError(t, err)
				require.Equal(t, got.Body.Bytes(), read)
			})
		}
	}
}

// Each chunk of a file notes where it starts in the encrypted stream.
func TestEncryptedTableFileInTwoChunks(t *testing.T) {
	useSSES3KeyManagerForTest(t, testSuperKey(18))
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	s3a, _, _ := newRowsTestServerOnFiler(t)
	plain := []byte(strings.Repeat("0123456789abcdef", 8))
	for _, encryption := range []*s3_pb.EncryptionConfiguration{
		{SseAlgorithm: EncryptionTypeAES256},
		{SseAlgorithm: EncryptionTypeKMS, KmsKeyId: kmsKey.KeyID},
	} {
		require.Equal(t, s3err.ErrNone, s3a.updateEncryptionConfiguration(rowsTestBucket, encryption))
		stored, record, err := s3a.EncryptTableFile(context.Background(), rowsTestBucket, "ns/events/metadata/v1.metadata.json", plain)
		require.NoError(t, err)
		entry := &filer_pb.Entry{Extended: map[string][]byte{}, Attributes: &filer_pb.FuseAttributes{FileSize: 128},
			Chunks: []*filer_pb.FileChunk{{FileId: "7,01", Size: 48}, {FileId: "7,02", Offset: 48, Size: 80}}}
		require.NoError(t, record(entry))
		got, err := s3_sse.MaybeDecryptContent(context.Background(), stored, entry)
		require.NoError(t, err)
		require.Equal(t, string(plain), string(got))
	}
}

// hangingKMS answers nothing until the context of a call or the test ends.
type hangingKMS struct {
	kms.KMSProvider
	finished <-chan struct{}
}

func (h hangingKMS) wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-h.finished:
		return fmt.Errorf("the test has ended")
	}
}

func (h hangingKMS) GenerateDataKey(ctx context.Context, _ *kms.GenerateDataKeyRequest) (*kms.GenerateDataKeyResponse, error) {
	return nil, h.wait(ctx)
}

func (h hangingKMS) Decrypt(ctx context.Context, _ *kms.DecryptRequest) (*kms.DecryptResponse, error) {
	return nil, h.wait(ctx)
}

func TestTableFileOnAHangingKMSEndsWithItsContext(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	s3a, _, _ := newRowsTestServerOnFiler(t)
	require.Equal(t, s3err.ErrNone, s3a.updateEncryptionConfiguration(rowsTestBucket, &s3_pb.EncryptionConfiguration{SseAlgorithm: EncryptionTypeKMS, KmsKeyId: kmsKey.KeyID}))
	const object = "ns/events/metadata/m.avro"
	stored, record, err := s3a.EncryptTableFile(t.Context(), rowsTestBucket, object, []byte("0123456789abcdef"))
	require.NoError(t, err)
	inline := &filer_pb.Entry{Extended: map[string][]byte{}, Attributes: &filer_pb.FuseAttributes{FileSize: 16}}
	chunked := &filer_pb.Entry{Extended: map[string][]byte{}, Attributes: &filer_pb.FuseAttributes{FileSize: 16},
		Chunks: []*filer_pb.FileChunk{{FileId: "7,01", Size: 16}}}
	require.NoError(t, record(inline))
	require.NoError(t, record(chunked))

	provider := kms.GetGlobalKMS()
	finished := make(chan struct{})
	kms.SetGlobalKMSProvider(hangingKMS{finished: finished})
	defer kms.SetGlobalKMSProvider(provider)
	defer close(finished)
	for name, call := range map[string]func(ctx context.Context) error{
		"encrypt": func(ctx context.Context) error {
			_, _, err := s3a.EncryptTableFile(ctx, rowsTestBucket, object, []byte("x"))
			return err
		},
		"decrypt inline": func(ctx context.Context) error {
			_, err := repl_util.DecryptContent(ctx, s3a, stored, inline)
			return err
		},
		"decrypt chunks": func(ctx context.Context) error {
			_, err := repl_util.DecryptContent(ctx, s3a, stored, chunked)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- call(ctx) }()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case <-time.After(5 * time.Second):
				t.Fatal("the KMS call goes on after its context has ended")
			}
		})
	}
}
