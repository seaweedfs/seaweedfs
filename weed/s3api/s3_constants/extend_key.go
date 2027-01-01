package s3_constants

import "strings"

const (
	ExtAmzPrefix                = "Seaweed-X-Amz-"
	ExtAmzOwnerKey              = "Seaweed-X-Amz-Owner"
	ExtAmzAclKey                = "Seaweed-X-Amz-Acl"
	ExtOwnershipKey             = "Seaweed-X-Amz-Ownership"
	ExtOwnershipDeletedKey      = "Seaweed-X-Amz-Ownership-Deleted"
	ExtDefaultStorageClassKey   = "Seaweed-X-Amz-Default-Storage-Class"
	ExtPublicAccessBlockKey     = "Seaweed-X-Amz-Public-Access-Block"
	ExtVersioningKey            = "Seaweed-X-Amz-Versioning"
	ExtVersionIdKey             = "Seaweed-X-Amz-Version-Id"
	ExtDeleteMarkerKey          = "Seaweed-X-Amz-Delete-Marker"
	ExtIsLatestKey              = "Seaweed-X-Amz-Is-Latest"
	ExtETagKey                  = "Seaweed-X-Amz-ETag"
	ExtLatestVersionPrefix      = "Seaweed-X-Amz-Latest-Version-"
	ExtLatestVersionIdKey       = "Seaweed-X-Amz-Latest-Version-Id"
	ExtLatestVersionFileNameKey = "Seaweed-X-Amz-Latest-Version-File-Name"
	ExtAllowEmptyFolders        = "Seaweed-X-Amz-Allow-Empty-Folders"
	// Cached list metadata in .versions directory for single-scan efficiency
	ExtLatestVersionSizeKey         = "Seaweed-X-Amz-Latest-Version-Size"
	ExtLatestVersionETagKey         = "Seaweed-X-Amz-Latest-Version-ETag"
	ExtLatestVersionMtimeKey        = "Seaweed-X-Amz-Latest-Version-Mtime"
	ExtLatestVersionOwnerKey        = "Seaweed-X-Amz-Latest-Version-Owner"
	ExtLatestVersionIsDeleteMarker  = "Seaweed-X-Amz-Latest-Version-Is-Delete-Marker"
	ExtLatestVersionStorageClassKey = "Seaweed-X-Amz-Latest-Version-Storage-Class"
	ExtMultipartObjectKey           = "key"
	ExtMultipartCommitTarget        = "Seaweed-Multipart-Commit-Target"
	ExtMultipartFileMode            = "Seaweed-X-Amz-Multipart-File-Mode"
	ExtMultipartInitiator           = "Seaweed-X-Amz-Multipart-Initiator"
	ExtMultipartDefaultRetention    = "Seaweed-X-Amz-Multipart-Default-Retention"
	// Wall-clock nanoseconds (int64 as decimal string) captured at the
	// moment a versioned entry was demoted from current to noncurrent
	// by a later PUT or delete marker. Read by the s3 lifecycle engine
	// to compute NoncurrentDays due time; zero/missing falls back to
	// the entry's own mtime so legacy data still expires.
	ExtNoncurrentSinceNsKey = "Seaweed-X-Amz-Noncurrent-Since-Ns"

	// Set on a .versions directory when a suspended-versioning write made the
	// base-path null object the current version; cleared whenever a version in
	// the directory becomes current. Unlike an absent latest pointer, which a
	// replica may simply not have received yet, this is an explicit signal.
	ExtNullVersionIsLatestKey = "Seaweed-X-Amz-Null-Version-Is-Latest"

	// Set on a null object that a multipart completion wrote before it retired
	// the latest pointer: the version file the pointer named at that time.
	ExtMultipartDisplacedVersionKey = "Seaweed-X-Amz-Multipart-Displaced-Version"

	// Per-bucket opt-in for the PutObject lifecycle TTL fast path ("true"
	// to enable). When on, an Expiration.Days rule is stamped as a volume
	// TTL at write time instead of being expired by the worker. Off by
	// default: a baked-in TTL can't honor a later policy change (rule
	// removed or lengthened) the way worker-driven expiration does.
	ExtLifecycleTtlFastPathKey = "Seaweed-X-Amz-Lifecycle-Ttl-Fast-Path"

	// The bucket's notification configuration, the XML exactly as it was PUT.
	ExtNotificationConfigurationKey = "Seaweed-X-Amz-Notification-Configuration"

	// S3 checksum storage keys (use x-seaweedfs- prefix to avoid leaking in generic header loop)
	ExtChecksumAlgorithm = "x-seaweedfs-checksum-algorithm"
	ExtChecksumValue     = "x-seaweedfs-checksum-value"
	ExtChecksumType      = "x-seaweedfs-checksum-type"

	// Bucket Policy
	ExtBucketPolicyKey = "Seaweed-X-Amz-Bucket-Policy"

	// Every attribute the s3tables catalog stores on a table bucket, namespace,
	// table or view directory entry starts with this.
	ExtS3TablesPrefix = "s3tables."

	// Object Retention and Legal Hold
	ExtObjectLockModeKey     = "Seaweed-X-Amz-Object-Lock-Mode"
	ExtRetentionUntilDateKey = "Seaweed-X-Amz-Retention-Until-Date"
	ExtLegalHoldKey          = "Seaweed-X-Amz-Legal-Hold"
	ExtObjectLockEnabledKey  = "Seaweed-X-Amz-Object-Lock-Enabled"

	// Object Lock Bucket Configuration (individual components, not XML)
	ExtObjectLockDefaultModeKey  = "Lock-Default-Mode"
	ExtObjectLockDefaultDaysKey  = "Lock-Default-Days"
	ExtObjectLockDefaultYearsKey = "Lock-Default-Years"
)

// Object Lock and Retention Constants
const (
	// Retention modes
	RetentionModeGovernance = "GOVERNANCE"
	RetentionModeCompliance = "COMPLIANCE"

	// Legal hold status
	LegalHoldOn  = "ON"
	LegalHoldOff = "OFF"

	// Object lock enabled status
	ObjectLockEnabled = "Enabled"

	// Bucket versioning status
	VersioningEnabled   = "Enabled"
	VersioningSuspended = "Suspended"
)

// IsGatewayAttribute reports whether an extended attribute holds what the
// gateways decide by: owners, ACLs, policies, bucket settings, tags, locks,
// versions, open uploads and the records of the table catalog. Only the
// gateways and the admin tools write these. Encryption state is not included.
func IsGatewayAttribute(key string) bool {
	switch key {
	case ExtAllowEmptyFolders, // a mount sets it on its bucket
		ExtETagKey: // describes the content, goes when that changes
		return false
	case ExtMultipartObjectKey, ExtMultipartCommitTarget, SeaweedFSUploadHeaders:
		return true
	}
	for _, prefix := range gatewayAttributePrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

var gatewayAttributePrefixes = []string{
	ExtAmzPrefix,
	ExtS3TablesPrefix,
	AmzObjectTaggingPrefix,
	"s3vectors-",
	"s3-", // the owner, the policy and the lifecycle configuration of a bucket
	"Lock-Default-",
}

// LatestVersionFileName returns the name of the file that the latest pointer of a
// .versions folder points to, or "" when it has none that can be a file of that folder.
func LatestVersionFileName(extended map[string][]byte) string {
	if name := string(extended[ExtLatestVersionFileNameKey]); IsValidPathSegment(name) {
		return name
	}
	return ""
}
