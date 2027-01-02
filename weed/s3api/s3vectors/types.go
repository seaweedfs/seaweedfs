package s3vectors

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func contextWithIdentity(ctx context.Context, identity string) context.Context {
	return s3_constants.SetIdentityNameInContext(ctx, identity)
}

func identityOf(r *http.Request) string {
	return s3_constants.GetIdentityNameFromContext(r)
}

func writeJSON(w http.ResponseWriter, status int, payload interface{}) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	if payload != nil {
		_ = json.NewEncoder(w).Encode(payload)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{
		"__type":    code,
		"code":      code,
		"message":   message,
		"requestId": "local",
	})
}

const maxRequestBodyBytes = s3_constants.S3VectorsMaxRequestBodyBytes

var errRequestBodyTimeout = errors.New("the request body did not arrive in time")

var errRequestBodyTooLarge = fmt.Errorf("request body exceeds %d MiB", maxRequestBodyBytes>>20)

// readBody reads the whole body, once for a request with a requestInfo.
func readBody(r *http.Request) ([]byte, error) {
	info, _ := r.Context().Value(requestInfoKey{}).(*requestInfo)
	if info != nil && info.body != nil {
		return info.body, nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxRequestBodyBytes {
		return nil, errRequestBodyTooLarge
	}
	if info != nil {
		info.received += int64(len(body))
		info.body = body
	}
	return body, nil
}

func readJSON(r *http.Request, req interface{}) error {
	body, err := readBody(r)
	if err != nil {
		return err
	}
	return decodeJSON(body, req)
}

func decodeJSON(body []byte, req interface{}) error {
	return json.NewDecoder(bytes.NewReader(body)).Decode(req)
}

// Request/response shapes for the AWS S3 Vectors API (awsJson1_1).

type vectorBucketARNs struct {
	bucket string
	index  string
}

type CreateVectorBucketRequest struct {
	VectorBucketName        string                           `json:"vectorBucketName"`
	EncryptionConfiguration s3tables.EncryptionConfiguration `json:"encryptionConfiguration,omitempty"`
	Tags                    map[string]string                `json:"tags,omitempty"`
}

type CreateVectorBucketResponse struct {
	VectorBucketArn string `json:"vectorBucketArn"`
}

type GetVectorBucketRequest struct {
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type GetVectorBucketResponse struct {
	VectorBucket *VectorBucket `json:"vectorBucket"`
}

type VectorBucket struct {
	VectorBucketArn         string                 `json:"vectorBucketArn"`
	VectorBucketName        string                 `json:"vectorBucketName"`
	CreationTime            time.Time              `json:"creationTime"`
	EncryptionConfiguration map[string]interface{} `json:"encryptionConfiguration,omitempty"`
	DefaultIndexMode        string                 `json:"defaultIndexMode,omitempty"`
}

type PutVectorBucketDefaultIndexModeRequest struct {
	DefaultIndexMode string `json:"defaultIndexMode"`
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type ListVectorBucketsRequest struct {
	MaxResults *int   `json:"maxResults"`
	NextToken  string `json:"nextToken"`
	Prefix     string `json:"prefix"`
}

type ListVectorBucketsResponse struct {
	NextToken     string          `json:"nextToken,omitempty"`
	VectorBuckets []*VectorBucket `json:"vectorBuckets"`
}

type DeleteVectorBucketRequest struct {
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type DeleteVectorBucketResponse struct{}

type PutVectorBucketPolicyRequest struct {
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
	Policy           string `json:"policy"`
}

type PutVectorBucketPolicyResponse struct{}

type GetVectorBucketPolicyRequest struct {
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type GetVectorBucketPolicyResponse struct {
	Policy string `json:"policy"`
}

type DeleteVectorBucketPolicyRequest struct {
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type DeleteVectorBucketPolicyResponse struct{}

type CreateIndexRequest struct {
	DataType              string                 `json:"dataType"`
	Dimension             int32                  `json:"dimension"`
	DistanceMetric        string                 `json:"distanceMetric"`
	IndexArn              string                 `json:"indexArn"`
	IndexName             string                 `json:"indexName"`
	MetadataConfiguration *MetadataConfiguration `json:"metadataConfiguration,omitempty"`
	VectorBucketName      string                 `json:"vectorBucketName"`
	VectorBucketArn       string                 `json:"vectorBucketArn"`
	Tags                  map[string]string      `json:"tags,omitempty"`
}

type MetadataConfiguration struct {
	NonFilterableMetadataKeys []string                  `json:"nonFilterableMetadataKeys"`
	TextSearchConfigurations  []TextSearchConfiguration `json:"textSearchConfigurations,omitempty"`
}

// TextSearchConfiguration is a metadata key searched as text; Status is
// output only.
type TextSearchConfiguration struct {
	MetadataKey string `json:"metadataKey"`
	Language    string `json:"language,omitempty"`
	Status      string `json:"status,omitempty"`
}

type TextSearchConfigurationKey struct {
	MetadataKey string `json:"metadataKey"`
}

type UpdateMetadataConfigurationRequest struct {
	IndexArn         string `json:"indexArn"`
	IndexName        string `json:"indexName"`
	VectorBucketName string `json:"vectorBucketName"`
	Add              *struct {
		TextSearchConfigurations []TextSearchConfiguration `json:"textSearchConfigurations"`
	} `json:"add"`
	Delete *struct {
		TextSearchConfigurations []TextSearchConfigurationKey `json:"textSearchConfigurations"`
	} `json:"delete"`
}

type UpdateMetadataConfigurationResponse struct {
	IndexArn string `json:"indexArn"`
}

type CreateIndexResponse struct {
	IndexArn string `json:"indexArn"`
}

type GetIndexRequest struct {
	IndexArn         string `json:"indexArn"`
	IndexName        string `json:"indexName"`
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type Index struct {
	CreationTime          time.Time              `json:"creationTime"`
	DataType              string                 `json:"dataType"`
	Dimension             int32                  `json:"dimension"`
	DistanceMetric        string                 `json:"distanceMetric"`
	IndexArn              string                 `json:"indexArn"`
	IndexMode             string                 `json:"indexMode"`
	IndexName             string                 `json:"indexName"`
	MetadataConfiguration *MetadataConfiguration `json:"metadataConfiguration,omitempty"`
	VectorBucketName      string                 `json:"vectorBucketName"`
}

type GetIndexResponse struct {
	Index *Index `json:"index"`
}

type UpdateIndexModeRequest struct {
	IndexArn         string `json:"indexArn"`
	IndexMode        string `json:"indexMode"`
	IndexName        string `json:"indexName"`
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type ListIndexesRequest struct {
	MaxResults       *int   `json:"maxResults"`
	NextToken        string `json:"nextToken"`
	Prefix           string `json:"prefix"`
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

// IndexSummary is the listing shape: the catalog knows the name, ARN, and
// creation time without a per-index metadata read.
type IndexSummary struct {
	CreationTime     time.Time `json:"creationTime"`
	IndexArn         string    `json:"indexArn"`
	IndexName        string    `json:"indexName"`
	VectorBucketName string    `json:"vectorBucketName"`
}

type ListIndexesResponse struct {
	Indexes   []*IndexSummary `json:"indexes"`
	NextToken string          `json:"nextToken,omitempty"`
}

type DeleteIndexRequest struct {
	IndexArn         string `json:"indexArn"`
	IndexName        string `json:"indexName"`
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
}

type DeleteIndexResponse struct{}

type PutInputVector struct {
	Data     *VectorData            `json:"data"`
	Key      string                 `json:"key"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

type VectorData struct {
	Float32 []float32 `json:"float32"`
}

type PutVectorsRequest struct {
	VectorBucketName string            `json:"vectorBucketName"`
	VectorBucketArn  string            `json:"vectorBucketArn"`
	IndexArn         string            `json:"indexArn"`
	IndexName        string            `json:"indexName"`
	Vectors          []*PutInputVector `json:"vectors"`
}

type PutVectorsResponse struct{}

type GetVectorsRequest struct {
	IndexArn         string   `json:"indexArn"`
	IndexName        string   `json:"indexName"`
	VectorBucketName string   `json:"vectorBucketName"`
	VectorBucketArn  string   `json:"vectorBucketArn"`
	Keys             []string `json:"keys"`
	ReturnData       bool     `json:"returnData"`
	ReturnMetadata   bool     `json:"returnMetadata"`
}

type OutputVector struct {
	Data     *VectorData            `json:"data,omitempty"`
	Key      string                 `json:"key"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

type GetVectorsResponse struct {
	Vectors []*OutputVector `json:"vectors"`
}

type ListVectorsRequest struct {
	IndexArn         string `json:"indexArn"`
	IndexName        string `json:"indexName"`
	VectorBucketName string `json:"vectorBucketName"`
	VectorBucketArn  string `json:"vectorBucketArn"`
	MaxResults       *int   `json:"maxResults"`
	NextToken        string `json:"nextToken"`
	ReturnData       bool   `json:"returnData"`
	ReturnMetadata   bool   `json:"returnMetadata"`
	SegmentCount     *int   `json:"segmentCount"`
	SegmentIndex     *int   `json:"segmentIndex"`
}

type ListVectorsResponse struct {
	NextToken string          `json:"nextToken,omitempty"`
	Vectors   []*OutputVector `json:"vectors"`
}

type DeleteVectorsRequest struct {
	IndexArn         string   `json:"indexArn"`
	IndexName        string   `json:"indexName"`
	VectorBucketName string   `json:"vectorBucketName"`
	VectorBucketArn  string   `json:"vectorBucketArn"`
	Keys             []string `json:"keys"`
}

type DeleteVectorsResponse struct{}

type QueryVector struct {
	Float32 []float32 `json:"float32"`
}

// QueryFilter is the filter of a query. Its length is checked before it is
// decoded: nested JSON takes many times its length in memory.
type QueryFilter map[string]interface{}

func (f *QueryFilter) UnmarshalJSON(data []byte) error {
	// escaped text can be six times as long as queryFilterMaxBytes counts
	if len(data) > 6*queryFilterMaxBytes {
		return fmt.Errorf("filter is longer than %d bytes", 6*queryFilterMaxBytes)
	}
	var filter map[string]interface{}
	if err := json.Unmarshal(data, &filter); err != nil {
		return err
	}
	*f = filter
	return nil
}

type QueryVectorsRequest struct {
	DistanceMetric   string       `json:"distanceMetric"`
	Filter           QueryFilter  `json:"filter"`
	IndexArn         string       `json:"indexArn"`
	IndexName        string       `json:"indexName"`
	NextToken        string       `json:"nextToken"`
	QueryMode        string       `json:"queryMode"`
	QueryVector      *QueryVector `json:"queryVector"`
	QueryTexts       []QueryText  `json:"queryTexts"`
	ReturnDistance   bool         `json:"returnDistance"`
	ReturnMetadata   bool         `json:"returnMetadata"`
	ReturnScores     bool         `json:"returnScores"`
	TopK             int32        `json:"topK"`
	VectorBucketName string       `json:"vectorBucketName"`
	VectorBucketArn  string       `json:"vectorBucketArn"`
}

type QueryText struct {
	MetadataKey string `json:"metadataKey"`
	Text        string `json:"text"`
}

type QueryOutputVector struct {
	Data     *VectorData            `json:"data,omitempty"`
	Distance *float32               `json:"distance,omitempty"`
	Key      string                 `json:"key"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
	Scores   *QueryScores           `json:"scores,omitempty"`
}

type QueryScores struct {
	Bm25Scores     []Bm25Score `json:"bm25Scores,omitempty"`
	Fused          *float32    `json:"fused,omitempty"`
	VectorDistance *float32    `json:"vectorDistance,omitempty"`
}

type Bm25Score struct {
	MetadataKey string  `json:"metadataKey"`
	Score       float32 `json:"score"`
}

type QueryVectorsResponse struct {
	DistanceMetric string               `json:"distanceMetric"`
	NextToken      string               `json:"nextToken,omitempty"`
	Vectors        []*QueryOutputVector `json:"vectors"`
}

type TagResourceRequest struct {
	ResourceArn string            `json:"resourceArn"`
	Tags        map[string]string `json:"tags"`
}

type TagResourceResponse struct{}

type UntagResourceRequest struct {
	ResourceArn string   `json:"resourceArn"`
	TagKeys     []string `json:"tagKeys"`
}

type UntagResourceResponse struct{}

type ListTagsForResourceRequest struct {
	ResourceArn string `json:"resourceArn"`
}

type ListTagsForResourceResponse struct {
	Tags map[string]string `json:"tags"`
}
