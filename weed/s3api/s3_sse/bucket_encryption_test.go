package s3_sse

import (
	"encoding/json"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func bucketContent(t *testing.T, metadata *s3_pb.BucketMetadata) []byte {
	t.Helper()
	content, err := proto.Marshal(metadata)
	if err != nil {
		t.Fatalf("marshal bucket metadata: %v", err)
	}
	return content
}

// tableBucketExtended is the Extended map of a table bucket whose record has
// the given format and encryption configuration.
func tableBucketExtended(t *testing.T, format string, encryption map[string]interface{}) map[string][]byte {
	t.Helper()
	record, err := json.Marshal(map[string]interface{}{
		"name":                    "tables",
		"format":                  format,
		"encryptionConfiguration": encryption,
	})
	if err != nil {
		t.Fatalf("marshal table bucket record: %v", err)
	}
	return map[string][]byte{
		s3tables.ExtendedKeyTableBucket: []byte("true"),
		s3tables.ExtendedKeyMetadata:    record,
	}
}

func TestBucketDefaultEncryption(t *testing.T) {
	aes256 := map[string]interface{}{"sseAlgorithm": "AES256"}
	tests := []struct {
		name  string
		entry func(t *testing.T) *filer_pb.Entry
		want  *s3_pb.EncryptionConfiguration
	}{
		{
			name:  "nil entry",
			entry: func(*testing.T) *filer_pb.Entry { return nil },
		},
		{
			name:  "no content, no table record",
			entry: func(*testing.T) *filer_pb.Entry { return &filer_pb.Entry{Name: "b"} },
		},
		{
			name: "metadata without encryption",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{Name: "b", Content: bucketContent(t, &s3_pb.BucketMetadata{
					Tags: map[string]string{"team": "a"},
				})}
			},
		},
		{
			name: "AES256",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{Name: "b", Content: bucketContent(t, &s3_pb.BucketMetadata{
					Encryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: s3_constants.SSEAlgorithmAES256},
				})}
			},
			want: &s3_pb.EncryptionConfiguration{SseAlgorithm: s3_constants.SSEAlgorithmAES256},
		},
		{
			name: "aws:kms with key and bucket key",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{Name: "b", Content: bucketContent(t, &s3_pb.BucketMetadata{
					Encryption: &s3_pb.EncryptionConfiguration{
						SseAlgorithm:     s3_constants.SSEAlgorithmKMS,
						KmsKeyId:         "arn:aws:kms:us-east-1:111122223333:key/abc",
						BucketKeyEnabled: true,
					},
				})}
			},
			want: &s3_pb.EncryptionConfiguration{
				SseAlgorithm:     s3_constants.SSEAlgorithmKMS,
				KmsKeyId:         "arn:aws:kms:us-east-1:111122223333:key/abc",
				BucketKeyEnabled: true,
			},
		},
		{
			name: "table bucket declares AES256",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{Name: "tables", Extended: tableBucketExtended(t, s3tables.FormatLance, aes256)}
			},
			want: &s3_pb.EncryptionConfiguration{SseAlgorithm: s3_constants.SSEAlgorithmAES256},
		},
		{
			name: "iceberg table bucket declares nothing",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{Name: "tables", Extended: tableBucketExtended(t, s3tables.FormatIceberg, aes256)}
			},
		},
		{
			name: "table bucket with unreadable record",
			entry: func(*testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{Name: "tables", Extended: map[string][]byte{
					s3tables.ExtendedKeyTableBucket: []byte("true"),
					s3tables.ExtendedKeyMetadata:    []byte("{not json"),
				}}
			},
		},
		{
			name: "stored configuration wins over the table record",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{
					Name: "tables",
					Content: bucketContent(t, &s3_pb.BucketMetadata{
						Encryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: s3_constants.SSEAlgorithmKMS, KmsKeyId: "k"},
					}),
					Extended: tableBucketExtended(t, s3tables.FormatLance, aes256),
				}
			},
			want: &s3_pb.EncryptionConfiguration{SseAlgorithm: s3_constants.SSEAlgorithmKMS, KmsKeyId: "k"},
		},
		{
			name: "metadata without encryption falls back to the table record",
			entry: func(t *testing.T) *filer_pb.Entry {
				return &filer_pb.Entry{
					Name:     "tables",
					Content:  bucketContent(t, &s3_pb.BucketMetadata{Tags: map[string]string{"a": "b"}}),
					Extended: tableBucketExtended(t, s3tables.FormatLance, aes256),
				}
			},
			want: &s3_pb.EncryptionConfiguration{SseAlgorithm: s3_constants.SSEAlgorithmAES256},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BucketDefaultEncryption(tt.entry(t))
			if err != nil {
				t.Fatalf("BucketDefaultEncryption: %v", err)
			}
			if !proto.Equal(got, tt.want) {
				t.Fatalf("BucketDefaultEncryption = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBucketDefaultEncryptionCorruptContent(t *testing.T) {
	// A field tag of 0 never decodes; a truncated length-delimited field
	// neither. Either way the caller must not read "no default encryption".
	for name, content := range map[string][]byte{
		"invalid tag": {0x00},
		"truncated":   {0x1a, 0x10, 'A'},
	} {
		t.Run(name, func(t *testing.T) {
			entry := &filer_pb.Entry{
				Name:     "b",
				Content:  content,
				Extended: tableBucketExtended(t, s3tables.FormatLance, map[string]interface{}{"sseAlgorithm": "AES256"}),
			}
			got, err := BucketDefaultEncryption(entry)
			if err == nil {
				t.Fatalf("BucketDefaultEncryption = %v, nil; want an error", got)
			}
			if got != nil {
				t.Fatalf("BucketDefaultEncryption returned %v with error %v", got, err)
			}
		})
	}
}
