package s3api

import (
	"encoding/xml"
	"errors"
	"net/http"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
)

// putBucketMiscConfigMaxBodyBytes caps the request body of the configuration
// PUTs in this file; a valid payload is a few hundred bytes.
const putBucketMiscConfigMaxBodyBytes = 64 * 1024

type policyStatusResponse struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ PolicyStatus"`
	IsPublic bool     `xml:"IsPublic"`
}

type accelerateConfigurationResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ AccelerateConfiguration"`
	Status  string   `xml:"Status"`
}

type bucketLoggingStatusResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ BucketLoggingStatus"`
}

type notificationConfigurationResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ NotificationConfiguration"`
}

type accelerateConfigurationRequest struct {
	XMLName xml.Name `xml:"AccelerateConfiguration"`
	Status  string   `xml:"Status"`
}

// GetBucketPolicyStatusHandler reports whether the bucket policy grants public access.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketPolicyStatus.html
func (s3a *S3ApiServer) GetBucketPolicyStatusHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	policyDoc, err := s3a.getBucketPolicy(bucket)
	if err != nil {
		if errors.Is(err, ErrPolicyNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucketPolicy)
		} else if errors.Is(err, ErrBucketNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
		} else {
			glog.Errorf("GetBucketPolicyStatusHandler load policy %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		}
		return
	}

	writeSuccessResponseXML(w, r, policyStatusResponse{IsPublic: isPolicyPublic(policyDoc)})
}

// isPolicyPublic returns true if any Allow statement grants access to "*" without restricting conditions.
func isPolicyPublic(doc *policy_engine.PolicyDocument) bool {
	if doc == nil {
		return false
	}
	for _, st := range doc.Statement {
		if st.Effect != policy_engine.PolicyEffectAllow {
			continue
		}
		if len(st.Condition) > 0 {
			continue
		}
		for _, p := range st.Principal.Strings() {
			if p == "*" {
				return true
			}
		}
	}
	return false
}

// PutBucketRequestPaymentHandler accepts only Payer=BucketOwner; Requester is rejected.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketRequestPayment.html
func (s3a *S3ApiServer) PutBucketRequestPaymentHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)

	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	defer r.Body.Close()
	body, err := readRequestBody(r, putBucketMiscConfigMaxBodyBytes)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	var cfg RequestPaymentConfiguration
	if err := xml.Unmarshal(body, &cfg); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	if cfg.Payer != "BucketOwner" {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	writeSuccessResponseEmpty(w, r)
}

// GetBucketAccelerateConfigurationHandler returns a static Suspended status.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketAccelerateConfiguration.html
func (s3a *S3ApiServer) GetBucketAccelerateConfigurationHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	writeSuccessResponseXML(w, r, accelerateConfigurationResponse{Status: "Suspended"})
}

// PutBucketAccelerateConfigurationHandler accepts Status=Suspended, the state
// GetBucketAccelerateConfigurationHandler always reports; Enabled is not implemented.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketAccelerateConfiguration.html
func (s3a *S3ApiServer) PutBucketAccelerateConfigurationHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	defer r.Body.Close()
	body, err := readRequestBody(r, putBucketMiscConfigMaxBodyBytes)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}
	var cfg accelerateConfigurationRequest
	if err := xml.Unmarshal(body, &cfg); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	switch cfg.Status {
	case "Suspended":
		writeSuccessResponseEmpty(w, r)
	case "Enabled":
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
	default:
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
	}
}

// PutBucketNotificationConfigurationHandler stores the bucket's notification
// configuration. Every destination must resolve to an operator-defined target
// that allows this bucket and, unless x-amz-skip-destination-validation is
// true, ack an s3:TestEvent on its topic; an empty configuration removes the
// stored one.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketNotificationConfiguration.html
func (s3a *S3ApiServer) PutBucketNotificationConfigurationHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}

	defer r.Body.Close()
	body, err := readRequestBody(r, s3notification.MaxConfigurationSize)
	if err != nil {
		if errors.Is(err, errRequestBodyTooLarge) {
			s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
		} else {
			s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		}
		return
	}
	// The header only skips the test event; registry checks always run.
	skipTestEvent, ok := parseSkipDestinationValidation(r)
	if !ok {
		s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, "Invalid value for header "+s3_constants.AmzSkipDestinationValidation)
		return
	}

	config, err := s3notification.ParseConfiguration(body)
	if err == nil {
		err = config.ValidateDestinations(s3a.notificationTargetRegistry(), bucket)
	}
	if err != nil {
		var configErr *s3notification.ConfigError
		if errors.As(err, &configErr) {
			s3err.WriteErrorResponseWithMessage(w, r, configErr.Code, configErr.Message)
		} else {
			s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		}
		return
	}

	if !skipTestEvent {
		if failed := s3a.sendNotificationTestEvents(r, bucket, config); len(failed) > 0 {
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, "Unable to validate the following destination configurations: "+strings.Join(failed, ", "))
			return
		}
	}

	var stored []byte
	if len(config.Rules) > 0 {
		stored = body
	}
	if errCode := s3a.updateBucketConfig(bucket, func(c *BucketConfig) error {
		c.NotificationXML = stored
		return nil
	}); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	writeSuccessResponseEmpty(w, r)
}

// parseSkipDestinationValidation reads x-amz-skip-destination-validation; ok is
// false for a value other than true or false.
func parseSkipDestinationValidation(r *http.Request) (skip bool, ok bool) {
	switch v := r.Header.Get(s3_constants.AmzSkipDestinationValidation); {
	case v == "":
		return false, true
	case strings.EqualFold(v, "true"):
		return true, true
	case strings.EqualFold(v, "false"):
		return false, true
	}
	return false, false
}

// GetBucketLoggingHandler returns an empty BucketLoggingStatus (logging disabled).
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLogging.html
func (s3a *S3ApiServer) GetBucketLoggingHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	writeSuccessResponseXML(w, r, bucketLoggingStatusResponse{})
}

// GetBucketNotificationConfigurationHandler returns the stored configuration
// exactly as it was PUT, or an empty one, as AWS answers an unconfigured bucket.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketNotificationConfiguration.html
func (s3a *S3ApiServer) GetBucketNotificationConfigurationHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if len(config.NotificationXML) > 0 {
		writeSuccessResponseXMLBytes(w, r, config.NotificationXML)
		return
	}
	writeSuccessResponseXML(w, r, notificationConfigurationResponse{})
}

// GetBucketReplicationHandler reports that no replication configuration exists.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketReplication.html
func (s3a *S3ApiServer) GetBucketReplicationHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	s3err.WriteErrorResponse(w, r, s3err.ErrReplicationConfigurationNotFound)
}

// GetBucketWebsiteHandler reports that no website configuration exists.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketWebsite.html
func (s3a *S3ApiServer) GetBucketWebsiteHandler(w http.ResponseWriter, r *http.Request) {
	bucket, _ := s3_constants.GetBucketAndObject(r)
	if err := s3a.checkBucket(r, bucket); err != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, err)
		return
	}
	s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchWebsiteConfiguration)
}

// listObjectsQueryParams are the query keys a ListObjects/ListObjectsV2 request may
// carry. The non-listing keys are what a presigned URL signs into the query string.
var listObjectsQueryParams = map[string]bool{
	"prefix": true, "delimiter": true, "marker": true, "max-keys": true,
	"encoding-type": true, "list-type": true, "continuation-token": true,
	"start-after": true, "fetch-owner": true, "expected-bucket-owner": true,
	"allow-unordered": true, "extract": true,
	// SigV2 presigned URLs.
	"AWSAccessKeyId": true, "Signature": true, "Expires": true,
}

// unroutedBucketSubresource names a query key on a bucket GET that no route claimed.
// Everything SeaweedFS implements is matched by its own route before the ListObjects
// catch-all, so anything left is a subresource it does not implement - and answering
// it with a bucket listing is worse than saying so.
func unroutedBucketSubresource(r *http.Request) (string, bool) {
	return unroutedSubresource(r, listObjectsQueryParams)
}

// unroutedSubresource names a query key that no route claimed, outside the
// request's own parameters, SigV2 presign keys, and "x-" keys in any case:
// SigV4 presign keys and the custom parameters S3 ignores (x-id from the AWS
// SDKs, x-purpose from Elasticsearch).
func unroutedSubresource(r *http.Request, allowed map[string]bool) (string, bool) {
	for key := range r.URL.Query() {
		switch {
		case allowed[key], len(key) >= 2 && strings.EqualFold(key[:2], "x-"):
		case key == "AWSAccessKeyId", key == "Signature", key == "Expires":
		default:
			return key, true
		}
	}
	return "", false
}

// refuseObjectSubresource guards the plain object routes. A subresource that
// reaches them has no route for this method, and must not be served as the
// object operation: DELETE ?annotation would delete the object. PutObject and
// CopyObject answer a stray uploadId themselves.
func refuseObjectSubresource(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for key := range r.URL.Query() {
			if operationSubresources[key] && key != "uploadId" {
				glog.V(1).Infof("unimplemented object subresource %s ?%s", r.Method, key)
				s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
				return
			}
		}
		next(w, r)
	}
}
