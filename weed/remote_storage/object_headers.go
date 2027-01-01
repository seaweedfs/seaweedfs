package remote_storage

import (
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/pquerna/cachecontrol/cacheobject"
	"golang.org/x/net/http/httpguts"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// MaxMetadataSize is the S3 limit on user metadata, counted over keys and
// values, and apart from it on the standard headers of an object.
const MaxMetadataSize = 2 * 1024

// ObjectHeaders are the standard headers an upload to S3 sends along, nil
// where there is none.
type ObjectHeaders struct {
	ContentEncoding    *string
	CacheControl       *string
	Expires            *time.Time
	ContentLanguage    *string
	ContentDisposition *string
}

// StoredObjectHeaders are the headers the S3 gateway keeps with entry, without
// those S3 would refuse.
func StoredObjectHeaders(entry *filer_pb.Entry) (headers ObjectHeaders) {
	extended := entry.GetExtended()
	// S3 takes 2 KB of these headers, with the content type and Expires
	budget := MaxMetadataSize
	if mimeType := entry.GetAttributes().GetMime(); mimeType != "" {
		budget -= len("Content-Type" + mimeType)
	}
	headers.ContentEncoding = storedHeader(extended, "Content-Encoding", &budget)
	headers.CacheControl = storedHeader(extended, "Cache-Control", &budget)
	// an Expires without its stored Cache-Control, such as no-store, would let caches keep the copy
	_, hasCacheControl := storedValue(extended, "Cache-Control")
	storedExpires, _ := storedValue(extended, "Expires")
	if expires, parseErr := http.ParseTime(string(storedExpires)); parseErr == nil && (headers.CacheControl != nil || !hasCacheControl) && len("Expires"+http.TimeFormat) <= budget {
		budget -= len("Expires" + http.TimeFormat)
		headers.Expires = &expires
	}
	headers.ContentLanguage = storedHeader(extended, "Content-Language", &budget)
	headers.ContentDisposition = storedHeader(extended, "Content-Disposition", &budget)
	return headers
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
		glog.Warningf("skip %s of %d bytes: not printable ASCII, or over the S3 limit of %d", name, len(value), MaxMetadataSize)
		return nil
	}
	*budget -= size
	header := string(value)
	return &header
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

// ToMetadata maps the X-Amz-Meta- attributes, matched case-insensitively for
// entries written before the S3 gateway canonicalized them, to S3 user metadata.
// Of keys that differ only in case the lowest wins, so X-Amz-Meta-Foo beats the
// legacy x-amz-meta-foo. Values that are not printable ASCII are RFC 2047
// encoded, which S3 decodes.
func ToMetadata(extended map[string][]byte) map[string]*string {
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
		// On a PUT it asks for the body to be unpacked, and an entry is one object.
		if strings.EqualFold(k, s3_constants.AmzMetaSnowballAutoExtract) {
			continue
		}
		name := strings.ToLower(k[len(prefix):])
		if seen, found := sourceKeys[name]; found && seen < k {
			continue
		}
		sourceKeys[name] = k
		value := mime.QEncoding.Encode("utf-8", string(v))
		metadata[name] = &value
	}
	return metadata
}

// MetadataSize is what S3 counts against the limit.
func MetadataSize(metadata map[string]*string) (size int) {
	for k, v := range metadata {
		size += len(k) + len(*v)
	}
	return size
}
