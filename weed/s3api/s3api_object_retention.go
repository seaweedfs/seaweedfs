package s3api

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
)

// ====================================================================
// ERROR DEFINITIONS
// ====================================================================

// Sentinel errors for proper error handling instead of string matching
var (
	ErrNoRetentionConfiguration = errors.New("no retention configuration found")
	ErrNoLegalHoldConfiguration = errors.New("no legal hold configuration found")
	ErrBucketNotFound           = errors.New("bucket not found")
	ErrObjectNotFound           = errors.New("object not found")
	ErrVersionNotFound          = errors.New("version not found")
	ErrLatestVersionNotFound    = errors.New("latest version not found")
	ErrComplianceModeActive     = errors.New("object is under COMPLIANCE mode retention and cannot be deleted or modified")
	ErrGovernanceModeActive     = errors.New("object is under GOVERNANCE mode retention and cannot be deleted or modified without bypass")
)

// Error definitions for Object Lock
var (
	ErrObjectUnderLegalHold         = errors.New("object is under legal hold and cannot be deleted or modified")
	ErrGovernanceBypassNotPermitted = errors.New("user does not have permission to bypass governance retention")
	ErrInvalidRetentionPeriod       = errors.New("invalid retention period specified")
	ErrBothDaysAndYearsSpecified    = errors.New("both days and years cannot be specified in the same retention configuration")
	ErrMalformedXML                 = errors.New("malformed XML in request body")

	// Validation error constants with specific messages for tests
	ErrRetentionMissingMode            = errors.New("retention configuration must specify Mode")
	ErrRetentionMissingRetainUntilDate = errors.New("retention configuration must specify RetainUntilDate")
	ErrInvalidRetentionModeValue       = errors.New("invalid retention mode")
)

const (
	// Maximum retention period limits according to AWS S3 specifications
	MaxRetentionDays  = 36500 // Maximum number of days for object retention (100 years)
	MaxRetentionYears = 100   // Maximum number of years for object retention
)

// ====================================================================
// DATA STRUCTURES
// ====================================================================

// ObjectRetention represents S3 Object Retention configuration
type ObjectRetention struct {
	XMLNS           string     `xml:"xmlns,attr,omitempty"`
	XMLName         xml.Name   `xml:"Retention"`
	Mode            string     `xml:"Mode,omitempty"`
	RetainUntilDate *time.Time `xml:"RetainUntilDate,omitempty"`
}

// ObjectLegalHold represents S3 Object Legal Hold configuration
type ObjectLegalHold struct {
	XMLNS   string   `xml:"xmlns,attr,omitempty"`
	XMLName xml.Name `xml:"LegalHold"`
	Status  string   `xml:"Status,omitempty"`
}

// ObjectLockConfiguration represents S3 Object Lock Configuration
type ObjectLockConfiguration struct {
	XMLNS             string          `xml:"xmlns,attr,omitempty"`
	XMLName           xml.Name        `xml:"ObjectLockConfiguration"`
	ObjectLockEnabled string          `xml:"ObjectLockEnabled,omitempty"`
	Rule              *ObjectLockRule `xml:"Rule,omitempty"`
}

// ObjectLockRule represents an Object Lock Rule
type ObjectLockRule struct {
	XMLName          xml.Name          `xml:"Rule"`
	DefaultRetention *DefaultRetention `xml:"DefaultRetention,omitempty"`
}

// DefaultRetention represents default retention settings
// Implements custom XML unmarshal to track if Days/Years were present in XML
type DefaultRetention struct {
	XMLName  xml.Name `xml:"DefaultRetention"`
	Mode     string   `xml:"Mode,omitempty"`
	Days     int      `xml:"Days,omitempty"`
	Years    int      `xml:"Years,omitempty"`
	DaysSet  bool     `xml:"-"`
	YearsSet bool     `xml:"-"`
}

// ====================================================================
// XML PARSING
// ====================================================================

// UnmarshalXML implements custom XML unmarshaling for DefaultRetention
// to track whether Days/Years fields were explicitly present in the XML
func (dr *DefaultRetention) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	type Alias DefaultRetention
	aux := &struct {
		*Alias
		Days  *int `xml:"Days,omitempty"`
		Years *int `xml:"Years,omitempty"`
	}{Alias: (*Alias)(dr)}
	if err := d.DecodeElement(aux, &start); err != nil {
		glog.V(2).Infof("DefaultRetention.UnmarshalXML: decode error: %v", err)
		return err
	}
	if aux.Days != nil {
		dr.Days = *aux.Days
		dr.DaysSet = true
		glog.V(4).Infof("DefaultRetention.UnmarshalXML: Days present, value=%d", dr.Days)
	} else {
		glog.V(4).Infof("DefaultRetention.UnmarshalXML: Days not present")
	}
	if aux.Years != nil {
		dr.Years = *aux.Years
		dr.YearsSet = true
		glog.V(4).Infof("DefaultRetention.UnmarshalXML: Years present, value=%d", dr.Years)
	} else {
		glog.V(4).Infof("DefaultRetention.UnmarshalXML: Years not present")
	}
	return nil
}

// parseXML is a generic helper function to parse XML from an HTTP request body.
// It uses xml.Decoder for streaming XML parsing, which is more memory-efficient
// and avoids loading the entire request body into memory.
//
// The function assumes:
// - The request body is not nil (returns error if it is)
// - The request body will be closed after parsing (deferred close)
// - The XML content matches the structure of the provided result type T
//
// This approach is optimized for small XML payloads typical in S3 API requests
// (retention configurations, legal hold settings, etc.) where the overhead of
// streaming parsing is acceptable for the memory efficiency benefits.
func parseXML[T any](request *http.Request, result *T) error {
	if request.Body == nil {
		return fmt.Errorf("error parsing XML: empty request body")
	}
	defer request.Body.Close()

	decoder := xml.NewDecoder(request.Body)
	if err := decoder.Decode(result); err != nil {
		return fmt.Errorf("error parsing XML: %w", err)
	}

	return nil
}

// parseObjectRetention parses XML retention configuration from request body
func parseObjectRetention(request *http.Request) (*ObjectRetention, error) {
	var retention ObjectRetention
	if err := parseXML(request, &retention); err != nil {
		return nil, err
	}
	return &retention, nil
}

// parseObjectLegalHold parses XML legal hold configuration from request body
func parseObjectLegalHold(request *http.Request) (*ObjectLegalHold, error) {
	var legalHold ObjectLegalHold
	if err := parseXML(request, &legalHold); err != nil {
		return nil, err
	}
	return &legalHold, nil
}

// parseObjectLockConfiguration parses XML object lock configuration from request body
func parseObjectLockConfiguration(request *http.Request) (*ObjectLockConfiguration, error) {
	var config ObjectLockConfiguration
	if err := parseXML(request, &config); err != nil {
		return nil, err
	}
	return &config, nil
}

// ====================================================================
// OBJECT ENTRY OPERATIONS
// ====================================================================

// getObjectEntry retrieves the appropriate object entry based on versioning and versionId
func (s3a *S3ApiServer) getObjectEntry(bucket, object, versionId string) (*filer_pb.Entry, error) {
	var entry *filer_pb.Entry
	var err error

	if versionId != "" {
		entry, err = s3a.getSpecificObjectVersion(bucket, object, versionId)
	} else {
		// Check if versioning is enabled
		versioningEnabled, vErr := s3a.isVersioningEnabled(bucket)
		if vErr != nil {
			return nil, fmt.Errorf("error checking versioning: %w", vErr)
		}

		if versioningEnabled {
			entry, err = s3a.getLatestObjectVersion(bucket, object)
		} else {
			entry, err = s3a.fetchObjectEntryRequired(bucket, object)
		}
	}

	if err != nil {
		// Only a genuine miss becomes ErrObjectNotFound. Transport and
		// internal failures must stay distinguishable: callers like
		// LifecycleDelete resolve a miss permanently, so collapsing a
		// flaky read into "not found" silently drops the object.
		if isObjectEntryMiss(err) {
			return nil, fmt.Errorf("failed to retrieve object %s/%s: %w", bucket, object, ErrObjectNotFound)
		}
		return nil, fmt.Errorf("failed to retrieve object %s/%s: %w", bucket, object, err)
	}

	return entry, nil
}

// isObjectEntryMiss reports whether an object-entry fetch error is a genuine
// miss (no object, version, or latest version) rather than a transient or
// internal failure the caller may want to retry.
func isObjectEntryMiss(err error) bool {
	// Unavailable is a failed read, not a miss - a wrapped not-found
	// message in its status text must not classify it as one.
	if st, ok := util.ServerStatus(err); ok && st.Code() == codes.Unavailable {
		return false
	}
	return isFilerNotFound(err) ||
		errors.Is(err, ErrObjectNotFound) ||
		errors.Is(err, ErrVersionNotFound) ||
		errors.Is(err, ErrLatestVersionNotFound) ||
		errors.Is(err, errInvalidVersionID)
}

// missAs reports a genuine miss as sentinel and keeps any other failure as is.
func missAs(err, sentinel error) error {
	if isObjectEntryMiss(err) {
		return sentinel
	}
	return err
}

// getObjectEntryForUpdate resolves the entry a metadata update targets and the
// filer path it is written under. It applies the same version resolution as
// getSpecificObjectVersion - "null" names the plain pre-versioning entry, not a
// .versions file - so the write lands on the entry that was read. nullVersion
// tells that the entry was resolved as a bucket's null version.
func (s3a *S3ApiServer) getObjectEntryForUpdate(bucket, object, versionId string) (entry *filer_pb.Entry, entryPath string, nullVersion bool, err error) {
	entryPath = object
	if versionId != "" {
		entry, err = s3a.getSpecificObjectVersion(bucket, object, versionId)
		if err != nil {
			return nil, "", false, fmt.Errorf("failed to get version %s for object %s/%s: %w", versionId, bucket, object, missAs(err, ErrVersionNotFound))
		}
		if isDeleteMarkerEntry(entry) {
			return nil, "", false, fmt.Errorf("version %s of object %s/%s is a delete marker: %w: %w", versionId, bucket, object, ErrVersionNotFound, ErrDeleteMarker)
		}
		if versionId != "null" {
			entryPath = object + ".versions/" + s3a.getVersionFileName(versionId)
		}
		return entry, entryPath, versionId == "null", nil
	}

	versioningEnabled, vErr := s3a.isVersioningEnabled(bucket)
	if vErr != nil {
		return nil, "", false, fmt.Errorf("error checking versioning: %w", vErr)
	}
	if !versioningEnabled {
		entry, err = s3a.fetchObjectEntryRequired(bucket, object)
		if err != nil {
			return nil, "", false, fmt.Errorf("failed to get object %s/%s: %w", bucket, object, missAs(err, ErrObjectNotFound))
		}
		return entry, entryPath, false, nil
	}

	entry, err = s3a.getLatestObjectVersion(bucket, object)
	if err != nil {
		return nil, "", false, fmt.Errorf("failed to get latest version for object %s/%s: %w", bucket, object, missAs(err, ErrLatestVersionNotFound))
	}
	if isDeleteMarkerEntry(entry) {
		return nil, "", false, fmt.Errorf("latest version of object %s/%s is a delete marker: %w", bucket, object, ErrLatestVersionNotFound)
	}
	if entry.Extended != nil {
		if versionIdBytes, exists := entry.Extended[s3_constants.ExtVersionIdKey]; exists {
			if storedVersionId := string(versionIdBytes); storedVersionId != "null" && isValidVersionID(storedVersionId) {
				entryPath = object + ".versions/" + s3a.getVersionFileName(storedVersionId)
			}
		}
	}
	return entry, entryPath, entryPath == object, nil
}

// ====================================================================
// RETENTION OPERATIONS
// ====================================================================

// getObjectRetention retrieves object retention configuration
func (s3a *S3ApiServer) getObjectRetention(bucket, object, versionId string) (*ObjectRetention, error) {
	entry, err := s3a.getObjectEntry(bucket, object, versionId)
	if err != nil {
		return nil, err
	}
	if isDeleteMarkerEntry(entry) {
		return nil, fmt.Errorf("object %s/%s: %w: %w", bucket, object, ErrObjectNotFound, ErrDeleteMarker)
	}

	if entry.Extended == nil {
		return nil, ErrNoRetentionConfiguration
	}

	retention := &ObjectRetention{}

	if modeBytes, exists := entry.Extended[s3_constants.ExtObjectLockModeKey]; exists {
		retention.Mode = string(modeBytes)
	}

	if dateBytes, exists := entry.Extended[s3_constants.ExtRetentionUntilDateKey]; exists {
		if timestamp, err := strconv.ParseInt(string(dateBytes), 10, 64); err == nil {
			t := time.Unix(timestamp, 0)
			retention.RetainUntilDate = &t
		} else {
			return nil, fmt.Errorf("failed to parse retention timestamp for %s/%s: corrupted timestamp data", bucket, object)
		}
	}

	if retention.Mode == "" || retention.RetainUntilDate == nil {
		return nil, ErrNoRetentionConfiguration
	}

	// Set namespace for S3 compatibility
	retention.XMLNS = s3_constants.S3Namespace
	return retention, nil
}

// setObjectRetention sets object retention configuration on the owner the
// object's writes route to, and returns the entry and the filer's stamp of the
// update. check refuses an entry the update reads, as the checks of the
// retention itself do.
func (s3a *S3ApiServer) setObjectRetention(bucket, object, versionId string, retention *ObjectRetention, bypassGovernance func(entry *filer_pb.Entry) bool, check func(entry *filer_pb.Entry) error) (*filer_pb.Entry, int64, error) {
	resolved, entryPath, nullVersion, err := s3a.getObjectEntryForUpdate(bucket, object, versionId)
	if err != nil {
		return nil, 0, err
	}

	// Update the entry in place. UpdateEntry persists the whole fetched entry, so
	// attributes, inline content, and remote references survive the metadata change
	// where mkFile's fresh entry would drop them. The retention is checked against
	// each entry the update reads (see updateObjectEntry), so a concurrent write of
	// the object or of its legal hold is not overwritten.
	dir, name := util.NewFullPath(s3a.bucketDir(bucket), entryPath).DirAndName()
	entry, logTsNs, err := s3a.updateObjectEntry(s3a.routableWriteOwner(bucket, object), dir, name, entryPath != object, func(entry *filer_pb.Entry) (bool, error) {
		if nullVersion {
			if err := nullVersionGone(entry, object); err != nil {
				return false, err
			}
		}
		if err := check(entry); err != nil {
			return false, err
		}
		return true, applyObjectRetention(entry, retention, bypassGovernance(entry))
	})
	if err != nil {
		return nil, 0, objectUpdateMiss(err, bucket, object)
	}
	// The entry written is the one read again from the filer: a version file that
	// predates the version-id attribute has its id only from the resolution above.
	return attachResolvedVersionId(entry, resolvedSourceVersionId(versionId, resolved)), logTsNs, nil
}

// applyObjectRetention checks retention against the one the entry has, and sets it.
func applyObjectRetention(entry *filer_pb.Entry, retention *ObjectRetention, bypassGovernance bool) error {
	// Check if object is already under retention
	if entry.Extended != nil {
		if existingMode, exists := entry.Extended[s3_constants.ExtObjectLockModeKey]; exists && !retentionExpired(entry) {
			// Check if attempting to change retention mode
			if retention.Mode != "" && string(existingMode) != retention.Mode {
				// Attempting to change retention mode
				if string(existingMode) == s3_constants.RetentionModeCompliance {
					// Cannot change compliance mode retention without bypass
					return ErrComplianceModeActive
				}

				if string(existingMode) == s3_constants.RetentionModeGovernance && !bypassGovernance {
					// Cannot change governance mode retention without bypass
					return ErrGovernanceModeActive
				}
			}

			if existingDateBytes, dateExists := entry.Extended[s3_constants.ExtRetentionUntilDateKey]; dateExists {
				if timestamp, err := strconv.ParseInt(string(existingDateBytes), 10, 64); err == nil {
					existingDate := time.Unix(timestamp, 0)

					// Check if the new retention date is earlier than the existing one
					if retention.RetainUntilDate != nil && retention.RetainUntilDate.Before(existingDate) {
						// Attempting to decrease retention period
						if string(existingMode) == s3_constants.RetentionModeCompliance {
							// Cannot decrease compliance mode retention without bypass
							return ErrComplianceModeActive
						}

						if string(existingMode) == s3_constants.RetentionModeGovernance && !bypassGovernance {
							// Cannot decrease governance mode retention without bypass
							return ErrGovernanceModeActive
						}
					}

					// If new retention date is later or same, allow the operation
					// This covers both increasing retention period and overriding with same/later date
				}
			}
		}
	}

	// Update retention metadata
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}

	if retention.Mode != "" {
		entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte(retention.Mode)
	}

	if retention.RetainUntilDate != nil {
		entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(retention.RetainUntilDate.Unix(), 10))

		// Also update the existing WORM fields for compatibility
		entry.WormEnforcedAtTsNs = time.Now().UnixNano()
	}
	return nil
}

// retentionExpired reports whether the entry's retain-until date has passed: the
// retention protects the object no more, so any other one may replace it.
func retentionExpired(entry *filer_pb.Entry) bool {
	timestamp, err := strconv.ParseInt(string(entry.Extended[s3_constants.ExtRetentionUntilDateKey]), 10, 64)
	return err == nil && !time.Unix(timestamp, 0).After(time.Now())
}

// objectUpdateMiss reports an object gone before its in-place update as
// ErrObjectNotFound, as a miss at the read before it is.
func objectUpdateMiss(err error, bucket, object string) error {
	if errors.Is(err, filer_pb.ErrNotFound) {
		return fmt.Errorf("object %s/%s: %w", bucket, object, ErrObjectNotFound)
	}
	return err
}

// ====================================================================
// LEGAL HOLD OPERATIONS
// ====================================================================

// getObjectLegalHold retrieves object legal hold configuration
func (s3a *S3ApiServer) getObjectLegalHold(bucket, object, versionId string) (*ObjectLegalHold, error) {
	entry, err := s3a.getObjectEntry(bucket, object, versionId)
	if err != nil {
		return nil, err
	}
	if isDeleteMarkerEntry(entry) {
		return nil, fmt.Errorf("object %s/%s: %w: %w", bucket, object, ErrObjectNotFound, ErrDeleteMarker)
	}

	if entry.Extended == nil {
		return nil, ErrNoLegalHoldConfiguration
	}

	legalHold := &ObjectLegalHold{}

	if statusBytes, exists := entry.Extended[s3_constants.ExtLegalHoldKey]; exists {
		legalHold.Status = string(statusBytes)
	} else {
		return nil, ErrNoLegalHoldConfiguration
	}

	// Set namespace for S3 compatibility
	legalHold.XMLNS = s3_constants.S3Namespace
	return legalHold, nil
}

// setObjectLegalHold sets object legal hold configuration. check refuses an entry
// the update reads.
func (s3a *S3ApiServer) setObjectLegalHold(bucket, object, versionId string, legalHold *ObjectLegalHold, check func(entry *filer_pb.Entry) error) error {
	_, entryPath, nullVersion, err := s3a.getObjectEntryForUpdate(bucket, object, versionId)
	if err != nil {
		return err
	}

	// Update legal hold metadata in place, on the owner the object's writes route to
	dir, name := util.NewFullPath(s3a.bucketDir(bucket), entryPath).DirAndName()
	_, _, err = s3a.updateObjectEntry(s3a.routableWriteOwner(bucket, object), dir, name, entryPath != object, func(entry *filer_pb.Entry) (bool, error) {
		if nullVersion {
			if err := nullVersionGone(entry, object); err != nil {
				return false, err
			}
		}
		if err := check(entry); err != nil {
			return false, err
		}
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended[s3_constants.ExtLegalHoldKey] = []byte(legalHold.Status)
		return true, nil
	})
	return objectUpdateMiss(err, bucket, object)
}

// ====================================================================
// PROTECTION ENFORCEMENT
// ====================================================================

// getRetentionFromEntry extracts retention configuration from filer entry
func (s3a *S3ApiServer) getRetentionFromEntry(entry *filer_pb.Entry) (*ObjectRetention, bool, error) {
	if entry.Extended == nil {
		return nil, false, nil
	}

	retention := &ObjectRetention{}

	if modeBytes, exists := entry.Extended[s3_constants.ExtObjectLockModeKey]; exists {
		retention.Mode = string(modeBytes)
	}

	if dateBytes, exists := entry.Extended[s3_constants.ExtRetentionUntilDateKey]; exists {
		if timestamp, err := strconv.ParseInt(string(dateBytes), 10, 64); err == nil {
			t := time.Unix(timestamp, 0)
			retention.RetainUntilDate = &t
		} else {
			return nil, false, fmt.Errorf("failed to parse retention timestamp: corrupted timestamp data")
		}
	}

	if retention.Mode == "" || retention.RetainUntilDate == nil {
		return nil, false, nil
	}

	// Check if retention is currently active
	isActive := retention.RetainUntilDate.After(time.Now())
	return retention, isActive, nil
}

// getLegalHoldFromEntry extracts legal hold configuration from filer entry
func (s3a *S3ApiServer) getLegalHoldFromEntry(entry *filer_pb.Entry) (*ObjectLegalHold, bool, error) {
	if entry.Extended == nil {
		return nil, false, nil
	}

	legalHold := &ObjectLegalHold{}

	if statusBytes, exists := entry.Extended[s3_constants.ExtLegalHoldKey]; exists {
		legalHold.Status = string(statusBytes)
	} else {
		return nil, false, nil
	}

	isActive := legalHold.Status == s3_constants.LegalHoldOn
	return legalHold, isActive, nil
}

// ====================================================================
// GOVERNANCE BYPASS
// ====================================================================

// checkGovernanceBypassPermission checks if user has permission to bypass governance retention
func (s3a *S3ApiServer) checkGovernanceBypassPermission(request *http.Request, bucket, object string) bool {
	identity, _ := s3_constants.GetIdentityFromContext(request).(*Identity)
	if identity == nil {
		// Most handlers arrive through Auth and carry the authenticated identity
		// in context. Keep direct callers correct without authorizing against the
		// request URL, which is bucket-only for DeleteObjects.
		var errCode s3err.ErrorCode
		identity, errCode, _ = s3a.iam.authenticateRequestInternal(request)
		if errCode != s3err.ErrNone {
			glog.V(3).Infof("IAM authentication failed for governance bypass: %v", errCode)
			return false
		}
	}

	errCode := s3a.iam.authorizeObjectKeyAction(request, identity, request.Method,
		s3_constants.ACTION_BYPASS_GOVERNANCE_RETENTION, bucket, s3_constants.NormalizeObjectKey(object), policy_engine.RequestVersionId(request))
	if errCode != s3err.ErrNone {
		glog.V(3).Infof("IAM authorization failed for governance bypass on %s/%s: %v", bucket, object, errCode)
		return false
	}
	return true
}

// AWS SDKs send the boolean as "true" or "True".
func governanceBypassRequested(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get(s3_constants.AmzBypassGovernanceRetention), "true")
}

// evaluateGovernanceBypassRequest evaluates if governance bypass is requested and permitted
func (s3a *S3ApiServer) evaluateGovernanceBypassRequest(r *http.Request, bucket, object string) bool {
	// Step 1: Check if governance bypass was requested via header
	if !governanceBypassRequested(r) {
		// No bypass requested - normal retention enforcement applies
		return false
	}

	// Step 2: Validate user has permission to bypass governance retention
	hasPermission := s3a.checkGovernanceBypassPermission(r, bucket, object)
	if !hasPermission {
		glog.V(2).Infof("Governance bypass denied for %s/%s: user lacks s3:BypassGovernanceRetention permission", bucket, object)
		return false
	}

	glog.V(2).Infof("Governance bypass granted for %s/%s: header present and user has permission", bucket, object)
	return true
}

// governanceBypassAllowedOn decides a granted bypass again on the tags of the
// entry whose retention it lifts, which the grant was decided without.
func (s3a *S3ApiServer) governanceBypassAllowedOn(r *http.Request, entry *filer_pb.Entry, bucket, object string) bool {
	key := s3_constants.NormalizeObjectKey(object)
	keyReq := objectKeyPolicyRequest(r, r.Method, bucket, key, policy_engine.RequestVersionId(r))
	return s3a.recheckPolicyWithObjectEntry(keyReq, bucket, key, s3_constants.ACTION_BYPASS_GOVERNANCE_RETENTION, entry.GetExtended(), "governanceBypassAllowedOn") == s3err.ErrNone
}

// enforceObjectLockProtections enforces object lock protections for operations
func (s3a *S3ApiServer) enforceObjectLockProtections(request *http.Request, bucket, object, versionId string, governanceBypassAllowed bool) error {
	// Quick check: if bucket doesn't have Object Lock enabled, skip the expensive entry lookup
	// This optimization avoids a filer gRPC call for every DELETE operation on buckets without Object Lock
	objectLockEnabled, err := s3a.isObjectLockEnabledOnFiler(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			// Bucket does not exist, so no protections to enforce
			return nil
		}
		// For other errors, we can't determine lock status, so we should fail.
		glog.Errorf("enforceObjectLockProtections: failed to check object lock for bucket %s: %v", bucket, err)
		return err
	}
	if !objectLockEnabled {
		// Object Lock is not enabled on this bucket, no protections to enforce
		return nil
	}

	// Get the object entry to check both retention and legal hold
	// For delete operations without versionId, we need to check the latest version
	var entry *filer_pb.Entry

	if versionId != "" {
		// Check specific version
		entry, err = s3a.getObjectEntry(bucket, object, versionId)
	} else {
		// Check latest version for delete marker creation
		entry, err = s3a.getObjectEntry(bucket, object, "")
	}

	if err != nil {
		// If object doesn't exist, it's not under retention or legal hold - this is expected during delete operations
		if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrObjectNotFound) || errors.Is(err, ErrVersionNotFound) || errors.Is(err, ErrLatestVersionNotFound) {
			// Object doesn't exist, so it can't be under retention or legal hold - this is normal
			glog.V(4).Infof("Object %s/%s (versionId: %s) not found during object lock check (expected during delete operations)", bucket, object, versionId)
			return nil
		}
		glog.Warningf("Error retrieving object %s/%s (versionId: %s) for lock check: %v", bucket, object, versionId, err)
		return err
	}

	return s3a.enforceObjectLockOnEntry(request, entry, bucket, object, versionId, governanceBypassAllowed)
}

// isObjectLocked tells a lock from a check that failed: read or transport errors
// say nothing about a lock.
func isObjectLocked(err error) bool {
	return errors.Is(err, ErrComplianceModeActive) || errors.Is(err, ErrGovernanceModeActive) || errors.Is(err, ErrObjectUnderLegalHold)
}

// enforceObjectLockOnEntry reports whether a lock recorded on an entry stops the
// operation. Callers holding the entry already -- one reached without a version id
// of its own, or the one a write is about to replace -- use it directly, so that
// the decision lives in one place.
func (s3a *S3ApiServer) enforceObjectLockOnEntry(request *http.Request, entry *filer_pb.Entry, bucket, object, versionId string, governanceBypassAllowed bool) error {
	// Delete markers are never WORM-protected; a lock recorded on one must
	// not keep it from being removed.
	if isDeleteMarkerEntry(entry) {
		return nil
	}
	retention, retentionActive, err := s3a.getRetentionFromEntry(entry)
	if err != nil {
		glog.Warningf("Error parsing retention for %s/%s (versionId: %s): %v", bucket, object, versionId, err)
		// Continue with legal hold check even if retention parsing fails
	}

	_, legalHoldActive, err := s3a.getLegalHoldFromEntry(entry)
	if err != nil {
		glog.Warningf("Error parsing legal hold for %s/%s (versionId: %s): %v", bucket, object, versionId, err)
		// Continue with retention check even if legal hold parsing fails
	}

	// If object is under legal hold, it cannot be deleted or modified
	if legalHoldActive {
		return ErrObjectUnderLegalHold
	}

	// If object is under retention, check the mode
	if retentionActive && retention != nil {
		if retention.Mode == s3_constants.RetentionModeCompliance {
			return ErrComplianceModeActive
		}

		if retention.Mode == s3_constants.RetentionModeGovernance {
			if !governanceBypassAllowed || !s3a.governanceBypassAllowedOn(request, entry, bucket, object) {
				return ErrGovernanceModeActive
			}
		}
	}

	return nil
}

// ====================================================================
// AVAILABILITY CHECKS
// ====================================================================

// isObjectLockAvailable checks if object lock is available for the bucket
func (s3a *S3ApiServer) isObjectLockAvailable(bucket string) error {
	versioningEnabled, err := s3a.isVersioningEnabled(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return ErrBucketNotFound
		}
		return fmt.Errorf("error checking versioning status: %w", err)
	}

	if !versioningEnabled {
		return fmt.Errorf("object lock requires versioning to be enabled")
	}

	return nil
}

// handleObjectLockAvailabilityCheck handles object lock availability checks for API endpoints
func (s3a *S3ApiServer) handleObjectLockAvailabilityCheck(w http.ResponseWriter, request *http.Request, bucket, handlerName string) bool {
	// Versioning alone is not enough: deletes only honor retention and legal
	// hold on buckets with an Object Lock configuration, which implies versioning.
	enabled, err := s3a.isObjectLockEnabled(bucket)
	if err != nil {
		glog.Errorf("%s: failed to check object lock for bucket %s: %v", handlerName, bucket, err)
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, request, s3err.ErrNoSuchBucket)
		} else {
			s3err.WriteErrorResponse(w, request, s3err.ErrInternalError)
		}
		return false
	}
	if !enabled {
		glog.V(2).Infof("%s: bucket %s has no Object Lock configuration", handlerName, bucket)
		s3err.WriteErrorResponseWithMessage(w, request, s3err.ErrInvalidRequest, "Bucket is missing Object Lock Configuration")
		return false
	}
	return true
}
