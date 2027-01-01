package s3api

import (
	"encoding/xml"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// listMetadataQuery asks ListObjectsV2 for each object's metadata, MinIO's
// extension for reading a page's metadata without a HEAD per key. Every
// <Contents> then carries <UserMetadata> with one element per field, which
// MinIO's SDKs (minio-go WithMetadata, minio-java includeUserMetadata,
// minio-py include_user_meta) and `mc find --metadata` read.
const listMetadataQuery = "metadata"

// ListUserMetadata is the <UserMetadata> of a listed object.
type ListUserMetadata struct {
	Items []ListUserMetadataItem
}

// ListUserMetadataItem is one field of a listed object's metadata.
type ListUserMetadataItem struct {
	Key   string
	Value string
}

// MarshalXML names each element after its field, as MinIO does.
func (m ListUserMetadata) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if len(m.Items) == 0 {
		return nil
	}
	if err := e.EncodeToken(start); err != nil {
		return err
	}
	for _, item := range m.Items {
		if err := e.EncodeElement(item.Value, xml.StartElement{Name: xml.Name{Local: item.Key}}); err != nil {
			return err
		}
	}
	return e.EncodeToken(start.End())
}

// UnmarshalXML reads the elements back as fields, in order.
func (m *ListUserMetadata) UnmarshalXML(d *xml.Decoder, _ xml.StartElement) error {
	m.Items = nil
	for {
		var field struct {
			XMLName xml.Name
			Value   string `xml:",chardata"`
		}
		err := d.Decode(&field)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		m.Items = append(m.Items, ListUserMetadataItem{Key: field.XMLName.Local, Value: field.Value})
	}
}

// listUserMetadata is what a metadata=true listing shows for entry: the
// Content-Type and x-amz-meta-* fields GET and HEAD send for it, keyed as MinIO
// keys them ("content-type", "X-Amz-Meta-Name"), so a symlink lists with
// inode/symlink and its target. A field whose name cannot be an XML element
// name is left out.
func listUserMetadata(entry *filer_pb.Entry) *ListUserMetadata {
	stored := make([]string, 0, len(entry.GetExtended()))
	for k := range entry.GetExtended() {
		stored = append(stored, k)
	}
	// "X-Amz-Meta-A" and "x-amz-meta-a" name one field: take the same one each time.
	sort.Strings(stored)
	fields := map[string]string{}
	for _, k := range stored {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-amz-meta-") && isXMLNameTail(lower[len("x-amz-meta-"):]) {
			fields[http.CanonicalHeaderKey(lower)] = string(entry.Extended[k])
		}
	}
	if os.FileMode(entry.GetAttributes().GetFileMode())&os.ModeSymlink != 0 {
		fields[http.CanonicalHeaderKey(s3_constants.AmzMetaSymlinkTarget)] = urlPathEscape(entry.GetAttributes().GetSymlinkTarget())
	}
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	m := &ListUserMetadata{Items: make([]ListUserMetadataItem, 0, len(keys)+1)}
	m.Items = append(m.Items, ListUserMetadataItem{Key: "content-type", Value: objectContentType(entry)})
	for _, k := range keys {
		m.Items = append(m.Items, ListUserMetadataItem{Key: k, Value: fields[k]})
	}
	return m
}

// isXMLNameTail reports whether s can follow "X-Amz-Meta-" in an XML element
// name; header names allow characters such as '+' that element names do not.
func isXMLNameTail(s string) bool {
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return s != ""
}

// listMetadataFor returns how a metadata=true listing fills a key's
// UserMetadata: only when the caller may read that key, as MinIO checks
// GetObject per key, so a List grant shows no more than before. The bucket
// policy is decided on the listed entry's tags, not on a lookup that may find
// another version of the key. An anonymous caller gets none.
func (s3a *S3ApiServer) listMetadataFor(r *http.Request, bucket string) func(key string, entry *filer_pb.Entry) *ListUserMetadata {
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	r = objectKeyPolicyRequest(r, http.MethodGet, bucket, "", "")
	return func(key string, entry *filer_pb.Entry) *ListUserMetadata {
		listed := r.WithContext(policy_engine.WithExistingObjectTags(r.Context(), readObjectEntry(entry.GetExtended())))
		keyReq := objectKeyPolicyRequest(listed, http.MethodGet, bucket, key, "")
		if s3a.iam != nil && s3a.iam.isEnabled() &&
			s3a.iam.authorizeObjectKeyAction(listed, identity, http.MethodGet, s3_constants.ACTION_READ, bucket, key, "") != s3err.ErrNone {
			return nil
		}
		if code, _ := s3a.checkPolicyWithEntry(keyReq, bucket, key, string(s3_constants.ACTION_READ), "", readObjectEntry(entry.GetExtended())); code != s3err.ErrNone {
			return nil
		}
		return listUserMetadata(entry)
	}
}
