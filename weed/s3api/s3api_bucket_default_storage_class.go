package s3api

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

const maxDefaultStorageClassBodySize = 64 * 1024

type DefaultStorageClassConfiguration struct {
	XMLName             xml.Name `xml:"DefaultStorageClassConfiguration"`
	Xmlns               string   `xml:"xmlns,attr,omitempty"`
	DefaultStorageClass string   `xml:"DefaultStorageClass"`
}

// validBucketDefaultStorageClass lists the classes AWS accepts as a bucket default.
// Like the per-object header, the class is stored as a label and does not change placement.
func validBucketDefaultStorageClass(sc string) bool {
	return sc == "STANDARD" || sc == "INTELLIGENT_TIERING"
}

// PutBucketDefaultStorageClassHandler https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketDefaultStorageClass.html
func (s3a *S3ApiServer) PutBucketDefaultStorageClassHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutBucketDefaultStorageClass %s", bucket)
	defer util_http.CloseRequest(r)

	body, err := readRequestBody(r, maxDefaultStorageClassBodySize)
	if err != nil || len(body) == 0 {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}
	var config DefaultStorageClassConfiguration
	dec := xml.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&config); err != nil || !xmlEndsCleanly(dec) {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}
	if !validBucketDefaultStorageClass(config.DefaultStorageClass) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidStorageClass)
		return
	}

	stored := config.DefaultStorageClass
	if stored == "STANDARD" {
		stored = ""
	}
	if errCode := s3a.updateBucketConfig(bucket, func(c *BucketConfig) error {
		c.DefaultStorageClass = stored
		return nil
	}); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	writeSuccessResponseEmpty(w, r)
}

// GetBucketDefaultStorageClassHandler https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketDefaultStorageClass.html
func (s3a *S3ApiServer) GetBucketDefaultStorageClassHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetBucketDefaultStorageClass %s", bucket)

	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	sc := config.DefaultStorageClass
	if sc == "" {
		sc = "STANDARD"
	}
	writeSuccessResponseXML(w, r, DefaultStorageClassConfiguration{Xmlns: s3_constants.S3Namespace, DefaultStorageClass: sc})
}

// objectStorageClass is the class a new object stores: the request's, else the bucket default ("" means STANDARD).
func (s3a *S3ApiServer) objectStorageClass(h http.Header, bucket string) (string, s3err.ErrorCode) {
	if sc := h.Get(s3_constants.AmzStorageClass); sc != "" {
		return sc, s3err.ErrNone
	}
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		return "", errCode
	}
	return config.DefaultStorageClass, s3err.ErrNone
}

func (s3a *S3ApiServer) applyBucketDefaultStorageClass(h http.Header, bucket string, metadata map[string][]byte) s3err.ErrorCode {
	sc, errCode := s3a.objectStorageClass(h, bucket)
	if errCode == s3err.ErrNone && sc != "" {
		metadata[s3_constants.AmzStorageClass] = []byte(sc)
	}
	return errCode
}

// xmlEndsCleanly reports whether only whitespace, comments and processing instructions follow the decoded element.
func xmlEndsCleanly(dec *xml.Decoder) bool {
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return true
		}
		if err != nil {
			return false
		}
		switch t := tok.(type) {
		case xml.Comment, xml.ProcInst:
		case xml.CharData:
			if len(bytes.TrimSpace(t)) != 0 {
				return false
			}
		default:
			return false
		}
	}
}
