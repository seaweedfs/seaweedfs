package S3Sink

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"maps"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/aws/aws-sdk-go/service/s3/s3iface"
	"github.com/aws/aws-sdk-go/service/s3/s3manager"
	"github.com/pquerna/cachecontrol/cacheobject"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/net/http/httpguts"
)

// maxMetadataSize is the S3 limit on user metadata, counted over keys and values.
const maxMetadataSize = 2 * 1024

const uploadPartSize = 8 * 1024 * 1024

type S3Sink struct {
	conn                          s3iface.S3API
	filerSource                   *source.FilerSource
	sourceDigestIsMd5             func() bool
	isIncremental                 bool
	keepPartSize                  bool
	s3DisableContentMD5Validation bool
	s3ForcePathStyle              bool
	uploaderConcurrency           int
	uploaderMaxUploadParts        int
	region                        string
	bucket                        string
	dir                           string
	endpoint                      string
	acl                           string
}

func init() {
	sink.Sinks = append(sink.Sinks, &S3Sink{})
}

func (s3sink *S3Sink) GetName() string {
	return "s3"
}

func (s3sink *S3Sink) GetSinkToDirectory() string {
	return s3sink.dir
}

func (s3sink *S3Sink) GetDestinationIdentity() string {
	return s3sink.endpoint + "\x00" + s3sink.bucket + "\x00" + s3sink.dir
}

func (s3sink *S3Sink) IsIncremental() bool {
	return s3sink.isIncremental
}

func (s3sink *S3Sink) Initialize(configuration util.Configuration, prefix string) error {
	configuration.SetDefault(prefix+"region", "us-east-2")
	configuration.SetDefault(prefix+"directory", "/")
	configuration.SetDefault(prefix+"keep_part_size", true)
	configuration.SetDefault(prefix+"uploader_max_upload_parts", 1000)
	configuration.SetDefault(prefix+"uploader_concurrency", 8)
	configuration.SetDefault(prefix+"s3_disable_content_md5_validation", true)
	configuration.SetDefault(prefix+"s3_force_path_style", true)
	s3sink.region = configuration.GetString(prefix + "region")
	s3sink.bucket = configuration.GetString(prefix + "bucket")
	s3sink.dir = configuration.GetString(prefix + "directory")
	s3sink.endpoint = configuration.GetString(prefix + "endpoint")
	s3sink.acl = configuration.GetString(prefix + "acl")
	s3sink.isIncremental = configuration.GetBool(prefix + "is_incremental")
	s3sink.keepPartSize = configuration.GetBool(prefix + "keep_part_size")
	s3sink.s3DisableContentMD5Validation = configuration.GetBool(prefix + "s3_disable_content_md5_validation")
	s3sink.s3ForcePathStyle = configuration.GetBool(prefix + "s3_force_path_style")
	s3sink.uploaderMaxUploadParts = configuration.GetInt(prefix + "uploader_max_upload_parts")
	s3sink.uploaderConcurrency = configuration.GetInt(prefix + "uploader_concurrency")

	glog.V(0).Infof("sink.s3.region: %v", s3sink.region)
	glog.V(0).Infof("sink.s3.bucket: %v", s3sink.bucket)
	glog.V(0).Infof("sink.s3.directory: %v", s3sink.dir)
	glog.V(0).Infof("sink.s3.endpoint: %v", s3sink.endpoint)
	glog.V(0).Infof("sink.s3.acl: %v", s3sink.acl)
	glog.V(0).Infof("sink.s3.is_incremental: %v", s3sink.isIncremental)
	glog.V(0).Infof("sink.s3.s3_disable_content_md5_validation: %v", s3sink.s3DisableContentMD5Validation)
	glog.V(0).Infof("sink.s3.s3_force_path_style: %v", s3sink.s3ForcePathStyle)
	glog.V(0).Infof("sink.s3.keep_part_size: %v", s3sink.keepPartSize)
	if s3sink.uploaderMaxUploadParts > s3manager.MaxUploadParts {
		s3sink.uploaderMaxUploadParts = s3manager.MaxUploadParts
		glog.Warningf("uploader_max_upload_parts is greater than the maximum number of parts allowed when uploading multiple parts to Amazon S3")
		glog.V(0).Infof("sink.s3.uploader_max_upload_parts: %v => %v", s3sink.uploaderMaxUploadParts, s3manager.MaxUploadParts)
	} else {
		glog.V(0).Infof("sink.s3.uploader_max_upload_parts: %v", s3sink.uploaderMaxUploadParts)
	}
	glog.V(0).Infof("sink.s3.uploader_concurrency: %v", s3sink.uploaderConcurrency)

	return s3sink.initialize(
		configuration.GetString(prefix+"aws_access_key_id"),
		configuration.GetString(prefix+"aws_secret_access_key"),
	)
}

func (s3sink *S3Sink) SetSourceFiler(s *source.FilerSource) {
	s3sink.filerSource = s
	s3sink.sourceDigestIsMd5 = s.DigestIsMd5
}

func (s3sink *S3Sink) initialize(awsAccessKeyId, awsSecretAccessKey string) error {
	config := &aws.Config{
		Region:                        aws.String(s3sink.region),
		Endpoint:                      aws.String(s3sink.endpoint),
		S3DisableContentMD5Validation: aws.Bool(s3sink.s3DisableContentMD5Validation),
		S3ForcePathStyle:              aws.Bool(s3sink.s3ForcePathStyle),
	}
	if awsAccessKeyId != "" && awsSecretAccessKey != "" {
		config.Credentials = credentials.NewStaticCredentials(awsAccessKeyId, awsSecretAccessKey, "")
	}

	sess, err := session.NewSession(config)
	if err != nil {
		return fmt.Errorf("create aws session: %w", err)
	}
	s3sink.conn = s3.New(sess)

	return nil
}

func (s3sink *S3Sink) DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error {

	key = cleanKey(key)

	if isDirectory {
		return nil
	}

	input := &s3.DeleteObjectInput{
		Bucket: aws.String(s3sink.bucket),
		Key:    aws.String(key),
	}

	result, err := s3sink.conn.DeleteObject(input)

	if err == nil {
		glog.V(2).Infof("[%s] delete %s: %v", s3sink.bucket, key, result)
	} else {
		glog.Errorf("[%s] delete %s: %v", s3sink.bucket, key, err)
	}

	return err

}

// DeleteEntryVersion deletes the object the removed entry held.
func (s3sink *S3Sink) DeleteEntryVersion(key string, oldEntry *filer_pb.Entry, tsNs int64, deleteIncludeChunks bool, signatures []int32) error {
	if key = objectKey(key, oldEntry); key == "" {
		return nil
	}
	return s3sink.DeleteEntry(key, false, deleteIncludeChunks, signatures)
}

// objectKey is the key of the object an entry holds. A folder holds "dir/" (a
// folder object), "dir" (an object with other keys under it), or nothing, for
// which the key is empty.
func objectKey(key string, entry *filer_pb.Entry) string {
	switch {
	case !entry.IsDirectory, entry.IsPrefixObject():
		return key
	case entry.GetAttributes().GetMime() != "":
		return key + "/"
	}
	return ""
}

func (s3sink *S3Sink) CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) (err error) {
	if key = objectKey(cleanKey(key), entry); key == "" {
		return nil
	}
	if skip, err := repl_util.SkipRemoteOnly(key, entry); skip || err != nil {
		return err
	}

	reader := filer.NewFileReader(s3sink.filerSource, entry)

	// Decrypt SSE-encrypted objects so the destination receives plaintext
	decryptedReader, err := repl_util.MaybeDecryptReader(reader, entry, s3sink.filerSource.LookupFileId)
	if err != nil {
		repl_util.CloseReader(reader)
		return fmt.Errorf("decrypt SSE object: %w", err)
	}
	defer repl_util.CloseMaybeDecryptedReader(reader, decryptedReader)

	// Create an uploader with the session and custom options
	uploader := s3manager.NewUploaderWithClient(s3sink.conn, func(u *s3manager.Uploader) {
		u.PartSize = uploadPartSize
		u.Concurrency = s3sink.uploaderConcurrency
		u.MaxUploadParts = s3sink.uploaderMaxUploadParts
	})

	if s3sink.keepPartSize && (len(entry.Chunks) > 1 || filer.HasChunkManifest(entry.Chunks)) {
		// the reader decides whether the source can be read, not this sizing read
		if firstChunk, err := s3sink.firstDataChunk(entry.Chunks[0]); err != nil {
			glog.Warningf("[%s] %s: size parts from the first chunk: %v", s3sink.bucket, key, err)
		} else if firstChunkSize := int64(firstChunk.Size); firstChunkSize >= s3manager.MinUploadPartSize {
			uploader.PartSize = firstChunkSize
		}
	}
	// the SDK fits a seekable body to the part limit itself, not a decrypted one
	uploader.PartSize = fitPartSize(uploader.PartSize, int64(filer.FileSize(entry)), uploader.MaxUploadParts)

	// process tagging
	tags := buildTaggingString(entry.Extended)

	// Upload the file to S3.
	uploadInput := s3manager.UploadInput{
		Bucket: aws.String(s3sink.bucket),
		Key:    aws.String(key),
		Body:   decryptedReader,
	}
	if s3sink.acl != "" {
		uploadInput.ACL = aws.String(s3sink.acl)
	}
	if tags != "" {
		uploadInput.Tagging = aws.String(tags)
	}
	// S3 takes 2 KB of these headers, with the content type and Expires
	budget := maxMetadataSize
	if entry.Attributes.Mime != "" {
		budget -= len("Content-Type" + entry.Attributes.Mime)
	}
	uploadInput.ContentEncoding = storedHeader(entry.Extended, "Content-Encoding", &budget)
	uploadInput.CacheControl = storedHeader(entry.Extended, "Cache-Control", &budget)
	// an Expires without its stored Cache-Control, such as no-store, would let caches keep the copy
	_, hasCacheControl := storedValue(entry.Extended, "Cache-Control")
	storedExpires, _ := storedValue(entry.Extended, "Expires")
	if expires, parseErr := http.ParseTime(string(storedExpires)); parseErr == nil && (uploadInput.CacheControl != nil || !hasCacheControl) && len("Expires"+http.TimeFormat) <= budget {
		budget -= len("Expires" + http.TimeFormat)
		uploadInput.Expires = aws.Time(expires)
	}
	uploadInput.ContentLanguage = storedHeader(entry.Extended, "Content-Language", &budget)
	uploadInput.ContentDisposition = storedHeader(entry.Extended, "Content-Disposition", &budget)
	metadata := toMetadata(entry.Extended)
	if _, found := metadata["mtime"]; !found {
		metadata["mtime"] = aws.String(strconv.FormatInt(entry.Attributes.Mtime, 10))
	}
	if size := metadataSize(metadata); size <= maxMetadataSize {
		uploadInput.Metadata = metadata
	} else {
		glog.Warningf("[%s] %s: %d bytes of user metadata exceed the S3 limit of %d, uploading without it", s3sink.bucket, key, size, maxMetadataSize)
	}
	if entry.Attributes.Mime != "" {
		uploadInput.ContentType = aws.String(entry.Attributes.Mime)
	}
	if len(entry.Attributes.Md5) > 0 && s3sink.sourceDigestIsMd5() {
		uploadInput.ContentMD5 = aws.String(base64.StdEncoding.EncodeToString([]byte(entry.Attributes.Md5)))
	}
	_, err = uploader.Upload(&uploadInput)
	if err != nil {
		if sourceErr := filer.ReaderSourceError(reader); sourceErr != nil {
			return fmt.Errorf("read source %s: %w", key, sourceErr)
		}
	}

	return err

}

func fitPartSize(partSize, size int64, maxParts int) int64 {
	if maxParts <= 0 || maxParts > s3manager.MaxUploadParts {
		maxParts = s3manager.MaxUploadParts
	}
	if size/partSize >= int64(maxParts) {
		return size/int64(maxParts) + 1
	}
	return partSize
}

// firstDataChunk descends into chunk manifests: a manifest's size is the span
// of all the chunks it lists, not the size of one.
func (s3sink *S3Sink) firstDataChunk(chunk *filer_pb.FileChunk) (*filer_pb.FileChunk, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for chunk.IsChunkManifest {
		chunks, err := filer.ResolveOneChunkManifest(ctx, s3sink.filerSource.LookupFileId, chunk, nil)
		if err != nil {
			return nil, err
		}
		if len(chunks) == 0 {
			return nil, fmt.Errorf("empty chunk manifest %s", chunk.GetFileIdString())
		}
		chunk = chunks[0]
	}
	return chunk, nil
}

func (s3sink *S3Sink) UpdateEntry(key string, oldEntry *filer_pb.Entry, newParentPath string, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (foundExistingEntry bool, err error) {
	key = cleanKey(key)
	// a mount saves a folder's times while files under it change
	if !newEntry.IsDirectory || !sameObject(oldEntry, newEntry) {
		if err := s3sink.CreateEntry(key, newEntry, signatures); err != nil {
			return true, err
		}
	}
	// a folder can lose its object and stay a folder
	if old := objectKey(key, oldEntry); old != "" && old != objectKey(key, newEntry) {
		return true, s3sink.DeleteEntry(old, false, deleteIncludeChunks, signatures)
	}
	return true, nil
}

// sameObject reports whether two entries hold the same object: the same data,
// remote object, content type, digest and extended attributes, whatever their times.
func sameObject(a, b *filer_pb.Entry) bool {
	if (a.RemoteEntry == nil) != (b.RemoteEntry == nil) || a.RemoteEntry != nil && !filer.SameRemoteObject(a.RemoteEntry, b.RemoteEntry) {
		return false
	}
	return filer.IsSameData(a, b) &&
		a.GetAttributes().GetMime() == b.GetAttributes().GetMime() &&
		bytes.Equal(a.GetAttributes().GetMd5(), b.GetAttributes().GetMd5()) &&
		maps.EqualFunc(a.Extended, b.Extended, bytes.Equal)
}

func cleanKey(key string) string {
	if strings.HasPrefix(key, "/") {
		key = key[1:]
	}
	return key
}

// buildTaggingString builds the S3 Tagging header value from entry extended metadata.
// Only keys with the AmzObjectTaggingPrefix ("X-Amz-Tagging-") are included as object
// tags. The prefix is stripped and values are URL-encoded to produce a valid S3 tagging
// query string.
func buildTaggingString(extended map[string][]byte) string {
	tagValues := url.Values{}
	for k, v := range extended {
		if strings.HasPrefix(k, s3_constants.AmzObjectTaggingPrefix) {
			tagKey := k[len(s3_constants.AmzObjectTaggingPrefix):]
			tagValues.Set(tagKey, string(v))
		}
	}
	return tagValues.Encode()
}

// storedHeader is the header the S3 gateway keeps in extended under name, nil
// when there is none or it cannot be sent. S3 refuses an object with more than
// 2 KB of such headers, of which budget is what is left. A value that is not
// printable ASCII can fail the request signature, so it is left out too.
func storedHeader(extended map[string][]byte, name string, budget *int) *string {
	value, found := storedValue(extended, name)
	if name == "Content-Encoding" {
		value = storedContentEncoding(value)
		found = len(value) > 0
	}
	if !found {
		return nil
	}
	// CopyObject stores a Cache-Control that a SeaweedFS PutObject refuses
	if name == "Cache-Control" {
		if _, err := cacheobject.ParseRequestCacheControl(string(value)); err != nil {
			glog.Warningf("skip Cache-Control %q: %v", value, err)
			return nil
		}
	}
	size := len(name) + len(value)
	if !isPrintableASCII(value) || size > *budget {
		glog.Warningf("skip %s of %d bytes: not printable ASCII, or over the S3 limit of %d", name, len(value), maxMetadataSize)
		return nil
	}
	*budget -= size
	return aws.String(string(value))
}

// storedValue is extended[name], or else the value of the lowest key that
// differs from name only in case, which older entries can carry.
func storedValue(extended map[string][]byte, name string) ([]byte, bool) {
	if value, found := extended[name]; found {
		return value, true
	}
	key := ""
	for k := range extended {
		if strings.EqualFold(k, name) && (key == "" || k < key) {
			key = k
		}
	}
	value, found := extended[key]
	return value, found && key != ""
}

// storedContentEncoding drops aws-chunked, which objects uploaded before the
// S3 gateway stopped storing it can still carry, though their data is decoded.
func storedContentEncoding(value []byte) []byte {
	var kept []string
	chunked := false
	for _, encoding := range strings.Split(string(value), ",") {
		switch encoding = strings.TrimSpace(encoding); {
		case strings.EqualFold(encoding, "aws-chunked"):
			chunked = true
		case encoding != "":
			kept = append(kept, encoding)
		}
	}
	if !chunked {
		return value
	}
	return []byte(strings.Join(kept, ", "))
}

func isPrintableASCII(value []byte) bool {
	for _, b := range value {
		if b < ' ' || b > '~' {
			return false
		}
	}
	return true
}

// toMetadata maps the X-Amz-Meta- attributes, matched case-insensitively for
// entries written before the S3 gateway canonicalized them, to S3 user metadata.
// Of keys that differ only in case the lowest wins, so X-Amz-Meta-Foo beats the
// legacy x-amz-meta-foo. Values that are not printable ASCII are RFC 2047
// encoded, which S3 decodes.
func toMetadata(extended map[string][]byte) map[string]*string {
	prefix := s3_constants.AmzUserMetaPrefix
	metadata := make(map[string]*string)
	sourceKeys := make(map[string]string)
	for k, v := range extended {
		if len(k) <= len(prefix) || !strings.EqualFold(k[:len(prefix)], prefix) {
			continue
		}
		if !httpguts.ValidHeaderFieldName(k) {
			glog.Warningf("skip metadata %q: not a valid header name", k)
			continue
		}
		name := strings.ToLower(k[len(prefix):])
		if seen, found := sourceKeys[name]; found && seen < k {
			continue
		}
		sourceKeys[name] = k
		metadata[name] = aws.String(mime.QEncoding.Encode("utf-8", string(v)))
	}
	return metadata
}

func metadataSize(metadata map[string]*string) (size int) {
	for k, v := range metadata {
		size += len(k) + len(*v)
	}
	return size
}
