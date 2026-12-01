package s3notification

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	EventObjectCreatedPut                     = "s3:ObjectCreated:Put"
	EventObjectCreatedPost                    = "s3:ObjectCreated:Post"
	EventObjectCreatedCopy                    = "s3:ObjectCreated:Copy"
	EventObjectCreatedCompleteMultipartUpload = "s3:ObjectCreated:CompleteMultipartUpload"
	EventObjectRemovedDelete                  = "s3:ObjectRemoved:Delete"
	EventObjectRemovedDeleteMarkerCreated     = "s3:ObjectRemoved:DeleteMarkerCreated"
	EventTest                                 = "s3:TestEvent"

	recordEventVersion = "2.7"
	recordEventSource  = "aws:s3"
	recordSchema       = "1.0"
	eventTimeLayout    = "2006-01-02T15:04:05.000Z"
)

// Event is what one S3 operation did to one object, the input to its records.
type Event struct {
	Name        string // with the s3: prefix, as configurations list it
	Region      string
	Bucket      string
	BucketOwner string
	Key         string
	Size        int64
	ETag        string
	VersionID   string
	Principal   string
	SourceIP    string
	RequestID   string
	// LogTsNs is the filer's stamp of the commit; it orders one key's events.
	LogTsNs int64
}

type Identity struct {
	PrincipalID string `json:"principalId"`
}

type Record struct {
	EventVersion      string            `json:"eventVersion"`
	EventSource       string            `json:"eventSource"`
	AwsRegion         string            `json:"awsRegion"`
	EventTime         string            `json:"eventTime"`
	EventName         string            `json:"eventName"`
	UserIdentity      Identity          `json:"userIdentity"`
	RequestParameters map[string]string `json:"requestParameters"`
	ResponseElements  map[string]string `json:"responseElements"`
	S3                RecordS3          `json:"s3"`
}

type RecordS3 struct {
	SchemaVersion   string       `json:"s3SchemaVersion"`
	ConfigurationID string       `json:"configurationId"`
	Bucket          RecordBucket `json:"bucket"`
	Object          RecordObject `json:"object"`
}

type RecordBucket struct {
	Name          string   `json:"name"`
	OwnerIdentity Identity `json:"ownerIdentity"`
	ARN           string   `json:"arn"`
}

type RecordObject struct {
	Key       string `json:"key"`
	Size      *int64 `json:"size,omitempty"`
	ETag      string `json:"eTag,omitempty"`
	VersionID string `json:"versionId,omitempty"`
	Sequencer string `json:"sequencer"`
}

// Records is the message body, the envelope AWS delivers records in.
type Records struct {
	Records []Record `json:"Records"`
}

// TestEvent is the message a destination receives when a configuration naming
// it is stored.
type TestEvent struct {
	Service   string `json:"Service"`
	Event     string `json:"Event"`
	Time      string `json:"Time"`
	Bucket    string `json:"Bucket"`
	RequestID string `json:"RequestId"`
	HostID    string `json:"HostId"`
}

// Record builds the event's record for the rule configurationID.
func (e *Event) Record(configurationID string) Record {
	object := RecordObject{
		Key:       EncodeKey(e.Key),
		VersionID: e.VersionID,
		Sequencer: Sequencer(e.LogTsNs),
	}
	if !strings.HasPrefix(e.Name, "s3:ObjectRemoved:") {
		size := e.Size
		object.Size = &size
		object.ETag = strings.Trim(e.ETag, `"`)
	}
	responseElements := map[string]string{}
	if e.RequestID != "" {
		responseElements["x-amz-request-id"] = e.RequestID
	}
	return Record{
		EventVersion:      recordEventVersion,
		EventSource:       recordEventSource,
		AwsRegion:         e.Region,
		EventTime:         eventTime(e.LogTsNs),
		EventName:         strings.TrimPrefix(e.Name, "s3:"),
		UserIdentity:      Identity{PrincipalID: e.Principal},
		RequestParameters: map[string]string{"sourceIPAddress": e.SourceIP},
		ResponseElements:  responseElements,
		S3: RecordS3{
			SchemaVersion:   recordSchema,
			ConfigurationID: configurationID,
			Bucket: RecordBucket{
				Name:          e.Bucket,
				OwnerIdentity: Identity{PrincipalID: e.BucketOwner},
				ARN:           "arn:aws:s3:::" + e.Bucket,
			},
			Object: object,
		},
	}
}

// Message is the published value for configurationID: one record in its envelope.
func (e *Event) Message(configurationID string) ([]byte, error) {
	return json.Marshal(Records{Records: []Record{e.Record(configurationID)}})
}

// MessageKey keys an object's messages so its events share one partition.
func MessageKey(bucket, key string) []byte {
	return []byte(bucket + "/" + key)
}

// TestEventMessage is the s3:TestEvent sent to a destination at tsNs.
func TestEventMessage(bucket, requestID string, tsNs int64) ([]byte, error) {
	return json.Marshal(TestEvent{
		Service:   "Amazon S3",
		Event:     EventTest,
		Time:      eventTime(tsNs),
		Bucket:    bucket,
		RequestID: requestID,
	})
}

// Sequencer renders a commit stamp as fixed-width hex, so sequencers compare as strings.
func Sequencer(tsNs int64) string {
	return fmt.Sprintf("%016X", uint64(tsNs))
}

// EncodeKey form-encodes each path segment of an object key, as AWS records
// carry it: a space becomes '+', the '/' separators stay.
func EncodeKey(key string) string {
	segments := strings.Split(key, "/")
	for i, segment := range segments {
		segments[i] = url.QueryEscape(segment)
	}
	return strings.Join(segments, "/")
}

func eventTime(tsNs int64) string {
	return time.Unix(0, tsNs).UTC().Format(eventTimeLayout)
}
