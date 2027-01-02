package s3tables

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

const (
	bucketNamePatternStr     = `[a-z0-9-]+`
	tableNamespacePatternStr = `[a-z0-9_.-]+`
	tableNamePatternStr      = `[a-z0-9_-]+`
)

const (
	tableObjectRootDirName = ".objects"
)

// ARNPartitionPatternStr matches any AWS partition, not just the commercial
// one: aws-cn and aws-us-gov ARNs are valid and must reach the handlers.
const ARNPartitionPatternStr = `aws[-a-z0-9]*`

// ARNPrefixPatternStr is the leading, partition-tolerant part of every S3
// Tables ARN. The HTTP router shares it so routes and parsing agree.
const ARNPrefixPatternStr = `arn:` + ARNPartitionPatternStr + `:s3tables`

var (
	bucketARNPattern = regexp.MustCompile(`^` + ARNPrefixPatternStr + `:[^:]*:[^:]*:bucket/(` + bucketNamePatternStr + `)$`)
	tableARNPattern  = regexp.MustCompile(`^` + ARNPrefixPatternStr + `:[^:]*:[^:]*:bucket/(` + bucketNamePatternStr + `)/table/(` + tableNamespacePatternStr + `)/(` + tableNamePatternStr + `)$`)
	tagPattern       = regexp.MustCompile(`^([\p{L}\p{Z}\p{N}_.:/=+\-@]*)$`)
)

// ARN parsing functions

// parseBucketNameFromARN extracts bucket name from table bucket ARN
// ARN format: arn:aws:s3tables:{region}:{account}:bucket/{bucket-name}
func parseBucketNameFromARN(arn string) (string, error) {
	matches := bucketARNPattern.FindStringSubmatch(arn)
	if len(matches) != 2 {
		return "", fmt.Errorf("invalid bucket ARN: %s", arn)
	}
	bucketName := matches[1]
	if !isValidBucketName(bucketName) {
		return "", fmt.Errorf("invalid bucket name in ARN: %s", bucketName)
	}
	return bucketName, nil
}

// ParseBucketNameFromARN is a wrapper to validate bucket ARN for other packages.
func ParseBucketNameFromARN(arn string) (string, error) {
	return parseBucketNameFromARN(arn)
}

// IsValidBucketName is a wrapper to validate a table bucket name for other packages.
func IsValidBucketName(name string) bool {
	return isValidBucketName(name)
}

// parseTableFromARN extracts bucket name, namespace, and table name from ARN
// ARN format: arn:aws:s3tables:{region}:{account}:bucket/{bucket-name}/table/{namespace}/{table-name}
func parseTableFromARN(arn string) (bucketName, namespace, tableName string, err error) {
	matches := tableARNPattern.FindStringSubmatch(arn)
	if len(matches) != 4 {
		return "", "", "", fmt.Errorf("invalid table ARN: %s", arn)
	}

	// Validate bucket name
	bucketName = matches[1]
	if err := validateBucketName(bucketName); err != nil {
		return "", "", "", fmt.Errorf("invalid bucket name in ARN: %v", err)
	}

	namespace, err = validateNamespace([]string{matches[2]})
	if err != nil {
		return "", "", "", fmt.Errorf("invalid namespace in ARN: %v", err)
	}

	// URL decode and validate the table name from the ARN path component
	tableNameUnescaped, err := url.PathUnescape(matches[3])
	if err != nil {
		return "", "", "", fmt.Errorf("invalid table name encoding in ARN: %v", err)
	}
	if _, err := validateTableName(tableNameUnescaped); err != nil {
		return "", "", "", fmt.Errorf("invalid table name in ARN: %v", err)
	}
	return bucketName, namespace, tableNameUnescaped, nil
}

// ParseTableFromARN is a wrapper to parse a table ARN for other packages.
func ParseTableFromARN(arn string) (bucketName, namespace, tableName string, err error) {
	return parseTableFromARN(arn)
}

// Path helpers

// GetTableBucketPath returns the filer path for a table bucket
func GetTableBucketPath(bucketName string) string {
	return path.Join(TablesPath, bucketName)
}

// GetNamespacePath returns the filer path for a namespace
func GetNamespacePath(bucketName, namespace string) string {
	return path.Join(TablesPath, bucketName, namespace)
}

// GetTablePath returns the filer path for a table
func GetTablePath(bucketName, namespace, tableName string) string {
	return path.Join(TablesPath, bucketName, namespace, tableName)
}

// LocationRoot returns the s3:// directory that the location a record of the
// given format stores stands for. A catalog-only table stores the directory
// itself, an Iceberg one a file in the directory's metadata/.
func LocationRoot(format, location string) string {
	rest := strings.TrimPrefix(location, "s3://")
	scheme := location[:len(location)-len(rest)]
	rest = strings.TrimRight(rest, "/")
	if IsCatalogOnlyFormat(format) {
		return scheme + rest
	}
	bucket, key, _ := strings.Cut(rest, "/")
	key = "/" + strings.TrimLeft(key, "/")
	dir, file := key, ""
	if idx := strings.LastIndex(key, "/metadata/"); idx != -1 {
		dir, file = key[:idx], key[idx+len("/metadata/"):]
	}
	if dir == "" && strings.Contains(file, "/") {
		// a namespace has the name metadata
		dir = key
	}
	return scheme + bucket + strings.TrimRight(dir, "/")
}

// TableDataDir is LocationRoot as a filer directory. A renamed table is
// catalog-only, so its data stays at the original location while its catalog
// entry moves; this lets a drop purge the real data instead of the now-empty
// catalog path.
func TableDataDir(format, location string) string {
	return warehouseDir(LocationRoot(format, location))
}

// TableLocation is where the table GetTable answered for keeps its files: the
// directory of its metadata, else the one assigned when it was created
// without a location, else its name path. A bucket root holds every table's
// files, so like CatalogRecordRoot it is never taken as one table's.
func TableLocation(getResp GetTableResponse, bucketName string, namespace []string, tableName string) string {
	location := LocationRoot(getResp.Format, getResp.MetadataLocation)
	if isBucketRoot(location) {
		location = strings.TrimSuffix(getResp.WarehouseLocation, "/")
	}
	if isBucketRoot(location) {
		location = fmt.Sprintf("s3://%s/%s", bucketName, path.Join(flattenNamespace(namespace), tableName))
	}
	return location
}

// isBucketRoot reports whether an s3:// location names no path below its
// bucket, including an empty location.
func isBucketRoot(location string) bool {
	return !strings.Contains(strings.TrimPrefix(location, "s3://"), "/")
}

// ValidateMetadataLocation checks that an s3:// metadata location stays within
// the authorized table bucket and inside the caller's own namespace subtree,
// the boundary per-tenant policies are delegated on. Without the namespace
// check a caller could register a location inside another tenant's data
// directory and DeleteTable would purge it. Empty locations are allowed (the
// catalog derives one). A non-empty location must include a table path so its
// metadata directory is table-specific, not shared at the bucket level.
func ValidateMetadataLocation(format, metadataLocation, bucketName, namespace string) error {
	if metadataLocation == "" {
		return nil
	}
	tablePath, err := validateMetadataLocationShape(metadataLocation, bucketName)
	if err != nil {
		return err
	}
	if len(tablePath) > s3_constants.MaxS3ObjectKeyLength {
		return fmt.Errorf("metadata location must not be longer than %d bytes", s3_constants.MaxS3ObjectKeyLength)
	}
	return validateLocationInNamespace(format, metadataLocation, tablePath, bucketName, namespace)
}

func validateLocationInNamespace(format, metadataLocation, tablePath, bucketName, namespace string) error {
	if !strings.HasPrefix(tablePath, namespace+"/") {
		return fmt.Errorf("metadata location must be within namespace %s", namespace)
	}
	// files at the namespace's own directory would hold every other record's
	if TableDataDir(format, metadataLocation) == GetNamespacePath(bucketName, namespace) {
		return fmt.Errorf("metadata location must be a directory within namespace %s", namespace)
	}
	return nil
}

// validateUpdatedMetadataLocation is ValidateMetadataLocation for an update of
// the record at recordPath, whose stored metadata is current. A location
// outside the record's namespace is accepted only when it keeps the record in
// the directory it already holds its files under and rootShared reports that
// no other record keeps its files there: a rename across namespaces moves the
// record and leaves its files behind, while a record written before locations
// were confined and claimed may share another table's directory. A location
// that moves the record to another directory must lie inside the namespace,
// and the update still refuses one another record claims.
func validateUpdatedMetadataLocation(metadataLocation, bucketName, namespace, recordPath string, current *tableMetadataInternal, rootShared func(root string) (bool, error)) error {
	err := ValidateMetadataLocation(current.Format, metadataLocation, bucketName, namespace)
	if err == nil {
		return nil
	}
	// A malformed location is refused whatever directory it cleans up to.
	tablePath, shapeErr := validateMetadataLocationShape(metadataLocation, bucketName)
	if shapeErr != nil {
		return shapeErr
	}
	// The directory the location itself names, with no fallback: CatalogRecordRoot
	// replaces a directory outside the bucket subtree with the record's warehouse
	// or name path, which would match the current root and let a location no load
	// can resolve skip the namespace check.
	dir := TableDataDir(current.Format, metadataLocation)
	if !strings.HasPrefix(dir, GetTableBucketPath(bucketName)+"/") || dir != current.root(bucketName, recordPath) {
		return err
	}
	// A record from before the length limit keeps its directory in the namespace.
	if validateLocationInNamespace(current.Format, metadataLocation, tablePath, bucketName, namespace) == nil {
		return nil
	}
	if shared, sharedErr := rootShared(dir); sharedErr != nil {
		return sharedErr
	} else if shared {
		return err
	}
	return nil
}

// validateMetadataLocationShape checks what a metadata location must satisfy
// whatever record it belongs to: it names the table bucket and a table path of
// safe segments. It returns that path. An empty location passes.
func validateMetadataLocationShape(metadataLocation, bucketName string) (string, error) {
	if metadataLocation == "" {
		return "", nil
	}
	if utf8.RuneCountInString(metadataLocation) > maxMetadataLocationLength {
		return "", fmt.Errorf("metadata location is longer than %d characters", maxMetadataLocationLength)
	}
	bucket, tablePath, err := parseS3Location(metadataLocation)
	if err != nil {
		return "", err
	}
	if bucket != bucketName {
		return "", fmt.Errorf("metadata location must be within bucket %s", bucketName)
	}
	hasSegment := false
	for _, segment := range strings.Split(tablePath, "/") {
		if segment == "" {
			continue
		}
		if segment == "." || segment == ".." || strings.ContainsAny(segment, "\\\x00") {
			return "", fmt.Errorf("invalid metadata location path")
		}
		hasSegment = true
	}
	if !hasSegment {
		return "", fmt.Errorf("metadata location must include a table path")
	}
	return tablePath, nil
}

// ValidateEncryptionConfiguration admits only the AES256 declaration, under the
// caller's wire name — s3tables sends sseAlgorithm, s3vectors sends sseType. A
// caller-chosen key is never read back by the storage path, so recording one
// would claim protection the data does not get.
func ValidateEncryptionConfiguration(cfg map[string]interface{}, sseField string) error {
	if len(cfg) == 0 {
		return nil
	}
	otherField := "sseAlgorithm"
	if sseField == otherField {
		otherField = "sseType"
	}
	if _, ok := cfg[otherField]; ok {
		return fmt.Errorf("encryptionConfiguration field is %s", sseField)
	}
	value, ok := cfg[sseField].(string)
	if !ok {
		return fmt.Errorf("encryptionConfiguration requires %s", sseField)
	}
	if value != "AES256" {
		return fmt.Errorf("unsupported %s %q", sseField, value)
	}
	if _, ok := cfg["kmsKeyArn"]; ok {
		return fmt.Errorf("kmsKeyArn is not supported")
	}
	if len(cfg) > 1 {
		return fmt.Errorf("encryptionConfiguration takes only %s", sseField)
	}
	return nil
}

// DeclaredBucketEncryption returns the sseAlgorithm a table bucket's record
// declares, for the S3 write path to apply, when the bucket's format leaves
// every file to its clients. An ICEBERG bucket gets "": its catalog reads the
// manifests clients upload straight from the filer, past S3 decryption.
func DeclaredBucketEncryption(entry *filer_pb.Entry) string {
	if !IsTableBucketEntry(entry) {
		return ""
	}
	var metadata tableBucketMetadata
	if json.Unmarshal(entry.Extended[ExtendedKeyMetadata], &metadata) != nil {
		return ""
	}
	return DeclaredEncryption(metadata.Format, metadata.EncryptionConfiguration)
}

// DeclaredEncryption is DeclaredBucketEncryption for a bucket record already
// read: its format and encryption configuration.
func DeclaredEncryption(format string, encryption map[string]interface{}) string {
	if !IsCatalogOnlyFormat(format) {
		return ""
	}
	if algorithm, _ := encryption["sseAlgorithm"].(string); algorithm == "AES256" {
		return algorithm
	}
	return ""
}

func parseS3Location(location string) (bucket, tablePath string, err error) {
	if !strings.HasPrefix(location, "s3://") {
		return "", "", fmt.Errorf("unsupported location: %s", location)
	}
	trimmed := strings.TrimPrefix(location, "s3://")
	trimmed = strings.TrimSuffix(trimmed, "/")
	if trimmed == "" {
		return "", "", fmt.Errorf("invalid location: %s", location)
	}
	parts := strings.SplitN(trimmed, "/", 2)
	bucket = parts[0]
	if bucket == "" {
		return "", "", fmt.Errorf("invalid location bucket: %s", location)
	}
	if len(parts) == 2 {
		tablePath = parts[1]
	}
	return bucket, tablePath, nil
}

// GetTableObjectRootDir returns the root path for table bucket object storage
func GetTableObjectRootDir() string {
	return path.Join(TablesPath, tableObjectRootDirName)
}

// GetTableObjectBucketPath returns the filer path for table bucket object storage
func GetTableObjectBucketPath(bucketName string) string {
	return path.Join(GetTableObjectRootDir(), bucketName)
}

// Metadata structures

type tableBucketMetadata struct {
	Name                    string           `json:"name"`
	CreatedAt               time.Time        `json:"createdAt"`
	OwnerAccountID          string           `json:"ownerAccountId"`
	OwnerIdentity           string           `json:"ownerIdentity,omitempty"` // the identity of that account that created the bucket
	Format                  string           `json:"format,omitempty"`
	EncryptionConfiguration storedEncryption `json:"encryptionConfiguration,omitempty"`
}

// storedEncryption is the configuration in a bucket's record. Older records can
// hold any other fields with it, which are not decoded.
type storedEncryption map[string]interface{}

func (c *storedEncryption) UnmarshalJSON(data []byte) error {
	var known struct {
		SSEAlgorithm, SSEType, KMSKeyArn string
	}
	// data is valid JSON here: the error is for a field that is not a string.
	_ = json.Unmarshal(data, &known)
	*c = storedEncryption{}
	for name, value := range map[string]string{"sseAlgorithm": known.SSEAlgorithm, "sseType": known.SSEType, "kmsKeyArn": known.KMSKeyArn} {
		if value != "" {
			(*c)[name] = value
		}
	}
	return nil
}

// BucketOwnerIdentity returns the identity a table bucket entry records as its
// creator, which also owns the namespaces, tables and views in it.
func BucketOwnerIdentity(extended map[string][]byte) string {
	var metadata tableBucketMetadata
	if json.Unmarshal(extended[ExtendedKeyMetadata], &metadata) != nil {
		return ""
	}
	return metadata.OwnerIdentity
}

// namespaceMetadata stores metadata for a namespace
type namespaceMetadata struct {
	Namespace      []string          `json:"namespace"`
	CreatedAt      time.Time         `json:"createdAt"`
	OwnerAccountID string            `json:"ownerAccountId"`
	Properties     map[string]string `json:"properties,omitempty"`
}

// tableMetadataInternal stores metadata for a table
type tableMetadataInternal struct {
	Name             string         `json:"name"`
	Namespace        string         `json:"namespace"`
	Format           string         `json:"format"`
	CreatedAt        time.Time      `json:"createdAt"`
	ModifiedAt       time.Time      `json:"modifiedAt"`
	OwnerAccountID   string         `json:"ownerAccountId"`
	VersionToken     string         `json:"versionToken"`
	MetadataVersion  int            `json:"metadataVersion"`
	MetadataLocation string         `json:"metadataLocation,omitempty"`
	Metadata         *TableMetadata `json:"metadata,omitempty"`
	// WarehouseLocation is where a table or view created without a location keeps
	// its files. Records written before it existed keep them under their path.
	WarehouseLocation string `json:"warehouseLocation,omitempty"`
}

// maxMetadataLocationLength is the limit of the S3 Tables API.
const maxMetadataLocationLength = 2048

// maxRecordSize bounds the stored record of a table or view: a request of the
// largest size, and room for the fields the catalog adds.
const maxRecordSize = MaxRequestBodySize + 1<<20

// ErrRecordTooLarge is a table or view record over maxRecordSize that was not
// written.
var ErrRecordTooLarge = fmt.Errorf("the metadata takes more than %d bytes in the catalog", maxRecordSize)

// marshalRecord encodes a table or view record that replaces stored. Characters
// of HTML are not escaped, which takes six bytes for each. A record that is over
// the limit already can change as long as its metadata does not grow.
func marshalRecord(record *tableMetadataInternal, stored []byte) ([]byte, error) {
	data, err := marshalUnescaped(record)
	if err != nil || len(data) <= maxRecordSize {
		return data, err
	}
	var current tableMetadataInternal
	if json.Unmarshal(stored, &current) != nil {
		return nil, ErrRecordTooLarge
	}
	before, err := marshalUnescaped(current.Metadata)
	if err != nil {
		return nil, err
	}
	after, err := marshalUnescaped(record.Metadata)
	if err != nil {
		return nil, err
	}
	if len(after) > len(before) {
		return nil, ErrRecordTooLarge
	}
	return data, nil
}

func marshalUnescaped(v any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// IsTableBucketEntry returns true when the entry is marked as a table bucket.
func IsTableBucketEntry(entry *filer_pb.Entry) bool {
	if entry == nil || entry.Extended == nil {
		return false
	}
	_, ok := entry.Extended[ExtendedKeyTableBucket]
	return ok
}

// EntryType returns the entry-type marker for a catalog entry. Tables and views
// share the same on-disk layout; the marker distinguishes them. An absent marker
// means table for back-compat.
func EntryType(extended map[string][]byte) string {
	if extended == nil {
		return EntryTypeTable
	}
	if v, ok := extended[ExtendedKeyEntryType]; ok && len(v) > 0 {
		return string(v)
	}
	return EntryTypeTable
}

// Utility functions

// validateBucketName validates bucket name and returns an error if invalid.
// Bucket names must contain only lowercase letters, numbers, and hyphens.
// Length must be between 3 and 63 characters.
// Must start and end with a letter or digit.
// Reserved prefixes/suffixes are rejected.
func validateBucketName(name string) error {
	if name == "" {
		return fmt.Errorf("bucket name is required")
	}

	if len(name) < 3 || len(name) > 63 {
		return fmt.Errorf("bucket name must be between 3 and 63 characters")
	}

	// Must start and end with a letter or digit
	start := name[0]
	end := name[len(name)-1]
	if !((start >= 'a' && start <= 'z') || (start >= '0' && start <= '9')) {
		return fmt.Errorf("bucket name must start with a letter or digit")
	}
	if !((end >= 'a' && end <= 'z') || (end >= '0' && end <= '9')) {
		return fmt.Errorf("bucket name must end with a letter or digit")
	}

	// Allowed characters: a-z, 0-9, -
	for i := 0; i < len(name); i++ {
		ch := name[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-' {
			continue
		}
		return fmt.Errorf("bucket name can only contain lowercase letters, numbers, and hyphens")
	}

	// Reserved prefixes
	reservedPrefixes := []string{"xn--", "sthree-", "amzn-s3-demo-", "aws"}
	for _, p := range reservedPrefixes {
		if strings.HasPrefix(name, p) {
			return fmt.Errorf("bucket name cannot start with reserved prefix: %s", p)
		}
	}

	// Reserved suffixes
	reservedSuffixes := []string{"-s3alias", "--ol-s3", "--x-s3", "--table-s3"}
	for _, s := range reservedSuffixes {
		if strings.HasSuffix(name, s) {
			return fmt.Errorf("bucket name cannot end with reserved suffix: %s", s)
		}
	}

	return nil
}

// BuildBucketARN builds a bucket ARN with the provided region and account ID.
// If region is empty, the ARN will omit the region field.
func BuildBucketARN(region, accountID, bucketName string) (string, error) {
	if bucketName == "" {
		return "", fmt.Errorf("bucket name is required")
	}
	if err := validateBucketName(bucketName); err != nil {
		return "", err
	}
	if accountID == "" {
		accountID = DefaultAccountID
	}
	return buildARN(region, accountID, fmt.Sprintf("bucket/%s", bucketName)), nil
}

// BuildTableARN builds a table ARN with the provided region and account ID.
func BuildTableARN(region, accountID, bucketName, namespace, tableName string) (string, error) {
	if bucketName == "" {
		return "", fmt.Errorf("bucket name is required")
	}
	if err := validateBucketName(bucketName); err != nil {
		return "", err
	}
	if namespace == "" {
		return "", fmt.Errorf("namespace is required")
	}
	normalizedNamespace, err := validateNamespace([]string{namespace})
	if err != nil {
		return "", err
	}
	if tableName == "" {
		return "", fmt.Errorf("table name is required")
	}
	normalizedTable, err := validateTableName(tableName)
	if err != nil {
		return "", err
	}
	if accountID == "" {
		accountID = DefaultAccountID
	}
	return buildARN(region, accountID, fmt.Sprintf("bucket/%s/table/%s/%s", bucketName, normalizedNamespace, normalizedTable)), nil
}

func buildARN(region, accountID, resourcePath string) string {
	return fmt.Sprintf("arn:%s:s3tables:%s:%s:%s", arnPartitionForRegion(region), region, accountID, resourcePath)
}

// arnPartitionForRegion returns the ARN partition a region belongs to, so an
// ARN this handler emits round-trips through a client in that partition.
func arnPartitionForRegion(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(region, "us-gov-"):
		return "aws-us-gov"
	case strings.HasPrefix(region, "us-iso-"):
		return "aws-iso"
	case strings.HasPrefix(region, "us-isob-"):
		return "aws-iso-b"
	case strings.HasPrefix(region, "eu-isoe-"):
		return "aws-iso-e"
	case strings.HasPrefix(region, "us-isof-"):
		return "aws-iso-f"
	case strings.HasPrefix(region, "eusc-"):
		return "aws-eusc"
	default:
		return "aws"
	}
}

// ValidateTags validates tags for S3 Tables.
func ValidateTags(tags map[string]string) error {
	return ValidateTagsWithLimit(tags, 10)
}

// ValidateTagsWithLimit validates a tag set that may hold up to maxTags tags.
func ValidateTagsWithLimit(tags map[string]string, maxTags int) error {
	if len(tags) > maxTags {
		return fmt.Errorf("validate tags: %d tags more than %d", len(tags), maxTags)
	}
	for k, v := range tags {
		if len(k) == 0 {
			return fmt.Errorf("validate tags: empty tag key")
		}
		if utf8.RuneCountInString(k) > 128 {
			return fmt.Errorf("validate tags: tag key longer than 128")
		}
		if !tagPattern.MatchString(k) {
			return fmt.Errorf("validate tags key %s error, incorrect key", k)
		}
		if utf8.RuneCountInString(v) > 256 {
			return fmt.Errorf("validate tags: tag value longer than 256")
		}
		if !tagPattern.MatchString(v) {
			return fmt.Errorf("validate tags value %s error, incorrect value", v)
		}
	}
	return nil
}

// isValidBucketName validates bucket name characters (kept for compatibility)
// Deprecated: use validateBucketName instead
func isValidBucketName(name string) bool {
	return validateBucketName(name) == nil
}

// generateVersionToken generates a unique, unpredictable version token
func generateVersionToken() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		// Fallback to timestamp if crypto/rand fails
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// splitPath splits a path into directory and name components using stdlib
func splitPath(p string) (dir, name string) {
	dir = path.Dir(p)
	name = path.Base(p)
	return
}

func validateNamespacePart(name string) error {
	if len(name) < 1 || len(name) > 255 {
		return fmt.Errorf("namespace name must be between 1 and 255 characters")
	}

	// Prevent path traversal and multi-segment paths
	if name == "." || name == ".." {
		return fmt.Errorf("namespace name cannot be '.' or '..'")
	}
	if strings.Contains(name, "/") {
		return fmt.Errorf("namespace name cannot contain '/'")
	}

	// Must start and end with a letter or digit
	start := name[0]
	end := name[len(name)-1]
	if !((start >= 'a' && start <= 'z') || (start >= '0' && start <= '9')) {
		return fmt.Errorf("namespace name must start with a letter or digit")
	}
	if !((end >= 'a' && end <= 'z') || (end >= '0' && end <= '9')) {
		return fmt.Errorf("namespace name must end with a letter or digit")
	}

	// Allowed characters: a-z, 0-9, _, - (hyphen interior; start/end checked above)
	for _, ch := range name {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' {
			continue
		}
		return fmt.Errorf("invalid namespace name: only 'a-z', '0-9', '_', and '-' are allowed")
	}

	// Reserved prefix
	if strings.HasPrefix(name, "aws") {
		return fmt.Errorf("namespace name cannot start with reserved prefix 'aws'")
	}

	return nil
}

func normalizeNamespace(namespace []string) ([]string, error) {
	if len(namespace) == 0 {
		return nil, fmt.Errorf("namespace is required")
	}

	parts := namespace
	if len(namespace) == 1 {
		parts = strings.Split(namespace[0], ".")
	}

	normalized := make([]string, 0, len(parts))
	for _, part := range parts {
		if err := validateNamespacePart(part); err != nil {
			return nil, err
		}
		normalized = append(normalized, part)
	}
	return normalized, nil
}

// validateNamespace validates namespace identifiers and returns an internal namespace key.
// A single dotted namespace value is interpreted as multi-level namespace for compatibility
// with path-style APIs, for example "analytics.daily" => ["analytics", "daily"].
func validateNamespace(namespace []string) (string, error) {
	parts, err := normalizeNamespace(namespace)
	if err != nil {
		return "", err
	}
	return flattenNamespace(parts), nil
}

// ParseNamespace parses a namespace string into namespace parts.
func ParseNamespace(namespace string) ([]string, error) {
	return normalizeNamespace([]string{namespace})
}

// validateTableName validates a table name
func validateTableName(name string) (string, error) {
	if len(name) < 1 || len(name) > 255 {
		return "", fmt.Errorf("table name must be between 1 and 255 characters")
	}
	if name == "." || name == ".." || strings.Contains(name, "/") {
		return "", fmt.Errorf("invalid table name: cannot be '.', '..' or contain '/'")
	}

	// First character must be a letter or digit
	start := name[0]
	if !((start >= 'a' && start <= 'z') || (start >= '0' && start <= '9')) {
		return "", fmt.Errorf("table name must start with a letter or digit")
	}

	// Allowed characters: a-z, 0-9, _, - (start checked above)
	for _, ch := range name {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' {
			continue
		}
		return "", fmt.Errorf("invalid table name: only 'a-z', '0-9', '_', and '-' are allowed")
	}
	return name, nil
}

// ValidateTableName is a wrapper to validate table name for other packages.
func ValidateTableName(name string) (string, error) {
	return validateTableName(name)
}

// flattenNamespace joins namespace elements into a single string (using dots as per AWS S3 Tables)
func flattenNamespace(namespace []string) string {
	if len(namespace) == 0 {
		return ""
	}
	return strings.Join(namespace, ".")
}

func expandNamespace(namespace string) []string {
	if namespace == "" {
		return nil
	}
	parts, err := ParseNamespace(namespace)
	if err != nil {
		return []string{namespace}
	}
	return parts
}
