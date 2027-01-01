package s3api

import (
	"bytes"
	"encoding/xml"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// maxCreateBucketConfigurationSize is enough for 50 tags of the longest keys
// and values, in any script.
const maxCreateBucketConfigurationSize = 256 << 10

// GetBucketTaggingHandler Returns the tag set associated with the bucket
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketTagging.html
func (s3a *S3ApiServer) GetBucketTaggingHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetBucketTagging %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Load bucket metadata and extract tags
	metadata, err := s3a.GetBucketMetadata(bucket)
	if err != nil {
		glog.V(3).Infof("GetBucketTagging: failed to get bucket metadata for %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	if len(metadata.Tags) == 0 {
		glog.V(3).Infof("GetBucketTagging: no tags found for bucket %s", bucket)
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchTagSet)
		return
	}

	tags := metadata.Tags

	// Convert tags to XML response format
	tagging := FromTags(tags)
	writeSuccessResponseXML(w, r, tagging)
}

// PutBucketTaggingHandler Put bucket tagging
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketTagging.html
func (s3a *S3ApiServer) PutBucketTaggingHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutBucketTagging %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Parse tagging configuration from request body
	tagging := &Tagging{}
	input, err := readRequestBody(r, maxCreateBucketConfigurationSize)
	if err != nil {
		glog.Errorf("PutBucketTagging read input %s: %v", r.URL, err)
		s3err.WriteErrorResponse(w, r, requestBodyErrorCode(err, s3err.ErrInternalError))
		return
	}
	if err = unmarshalXML(input, tagging); err != nil {
		glog.Errorf("PutBucketTagging Unmarshal %s: %v", r.URL, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	tags, errCode := bucketTagsOf(tagging.TagSet)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Store bucket tags in metadata
	if err = s3a.UpdateBucketTags(bucket, tags); err != nil {
		if isBucketNotFoundErr(err) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("PutBucketTagging UpdateBucketTags %s: %v", r.URL, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	writeSuccessResponseEmpty(w, r)
}

// bucketTagsOf returns the tags that a request gives to a bucket.
func bucketTagsOf(tagSet TagSet) (map[string]string, s3err.ErrorCode) {
	tags := (&Tagging{TagSet: tagSet}).ToTags()
	// A key may appear only once in a tag set; the map keeps one of them.
	if len(tags) != len(tagSet.Tag) {
		glog.Errorf("bucket tags: a key is there twice")
		return nil, s3err.ErrInvalidTag
	}
	if err := ValidateBucketTags(tags); err != nil {
		glog.Errorf("bucket tags: %v", err)
		return nil, s3err.ErrInvalidTag
	}
	return tags, s3err.ErrNone
}

// newBucketTags returns the tags in the body of a CreateBucket request. What
// else the body can hold, such as a LocationConstraint, has no effect here.
func newBucketTags(r *http.Request) (map[string]string, s3err.ErrorCode) {
	body, err := readRequestBody(r, maxCreateBucketConfigurationSize)
	if err != nil {
		glog.Errorf("CreateBucket read input %s: %v", r.URL, err)
		return nil, requestBodyErrorCode(err, s3err.ErrInternalError)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, s3err.ErrNone
	}
	var config struct {
		XMLName xml.Name `xml:"CreateBucketConfiguration"`
		Tags    TagSet   `xml:"Tags"`
	}
	dec := newXMLDecoder(body, maxBucketTags)
	if err := dec.Decode(&config); err != nil || !xmlEndsCleanly(dec) {
		glog.Errorf("CreateBucket Unmarshal %s: %v", r.URL, err)
		return nil, s3err.ErrMalformedXML
	}
	return bucketTagsOf(config.Tags)
}

// DeleteBucketTaggingHandler Delete bucket tagging
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketTagging.html
func (s3a *S3ApiServer) DeleteBucketTaggingHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteBucketTagging %s", bucket)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	// Remove bucket tags from metadata
	if err := s3a.ClearBucketTags(bucket); err != nil {
		if isBucketNotFoundErr(err) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("DeleteBucketTagging ClearBucketTags %s: %v", r.URL, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	w.WriteHeader(http.StatusNoContent)
	s3err.PostLog(r, http.StatusNoContent, s3err.ErrNone)
}
