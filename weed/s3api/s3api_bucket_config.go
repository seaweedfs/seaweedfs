package s3api

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/cors"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lifecycle_xml"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// BucketConfig represents cached bucket configuration. Only fields parsed
// from the bucket's filer entry are retained — not the entry itself — so a
// cached config stays small; the write path (updateBucketConfig) re-reads
// the entry from the filer.
type BucketConfig struct {
	Name             string
	Versioning       string // "Enabled", "Suspended", or ""
	Ownership        string
	OwnershipDeleted bool // DeleteBucketOwnershipControls removed it; GET reports none
	// DefaultStorageClass is set by PutBucketDefaultStorageClass; "" means STANDARD.
	DefaultStorageClass string
	ACL                 []byte
	Owner               string
	IdentityId          string // identity that created the bucket
	Crtime              int64  // bucket creation time, unix seconds
	Inode               uint64 // tells the bucket from one made under the same name
	IsPublicRead        bool   // Cached flag to avoid JSON parsing on every request
	CORS                *cors.CORSConfiguration
	ObjectLockConfig    *ObjectLockConfiguration      // Cached parsed Object Lock configuration
	BucketPolicy        *policy_engine.PolicyDocument // Cached bucket policy for performance
	// LifecycleTTL answers "what volume TTL should this PutObject get?"
	// using only fast-path-safe predicates (prefix + size; tags excluded
	// because they're mutable post-PUT). nil = no TTL applies (fast path
	// not enabled on the bucket, no lifecycle config, versioned bucket,
	// or only ineligible rules). The fast path is opt-in per bucket. The
	// lifecycle worker reads bucket entries directly off the meta-log
	// rather than this cache.
	LifecycleTTL *LifecycleTTLResolver
	// LifecycleXML is the stored lifecycle configuration as served by
	// GetBucketLifecycle, with its companion transition minimum object size.
	LifecycleXML               []byte
	LifecycleTransitionMinSize string
	Tags                       map[string]string              // parsed from entry content
	Encryption                 *s3_pb.EncryptionConfiguration // parsed from entry content
	DeclaredEncryption         *s3_pb.EncryptionConfiguration // declared by a table bucket's record
	LastModified               time.Time
	PublicAccessBlock          *PublicAccessBlockConfiguration
	// NotificationXML is the stored notification configuration as served by
	// GetBucketNotificationConfiguration; Notification is its parsed form.
	NotificationXML []byte
	Notification    *s3notification.Configuration
}

// bucketCacheCapacity bounds the per-bucket caches (bucket config cache,
// bucket registry, and their negative caches). Only the hot working set
// stays resident; evicted buckets reload from the filer on next access.
const bucketCacheCapacity = 65536

// BucketConfigCache provides caching for bucket configurations
// Cache entries are automatically updated/invalidated through metadata subscription events,
// so TTL serves as a safety fallback rather than the primary consistency mechanism.
// Both caches are size-capped LRUs so a gateway serving millions of buckets
// only keeps its hot working set resident.
type BucketConfigCache struct {
	cache         *lru.Cache[string, *BucketConfig]
	negativeCache *lru.Cache[string, time.Time] // Cache for non-existent buckets
	ttl           time.Duration                 // Safety fallback TTL; real-time consistency maintained via events
	negativeTTL   time.Duration                 // TTL for negative cache entries
}

// BucketMetadata represents the complete metadata for a bucket
type BucketMetadata struct {
	Tags       map[string]string              `json:"tags,omitempty"`
	CORS       *cors.CORSConfiguration        `json:"cors,omitempty"`
	Encryption *s3_pb.EncryptionConfiguration `json:"encryption,omitempty"`
	// Future extensions can be added here:
	// Versioning    *s3_pb.VersioningConfiguration   `json:"versioning,omitempty"`
	// Lifecycle     *s3_pb.LifecycleConfiguration    `json:"lifecycle,omitempty"`
	// Notification  *s3_pb.NotificationConfiguration `json:"notification,omitempty"`
	// Replication   *s3_pb.ReplicationConfiguration  `json:"replication,omitempty"`
	// Analytics     *s3_pb.AnalyticsConfiguration    `json:"analytics,omitempty"`
	// Logging       *s3_pb.LoggingConfiguration      `json:"logging,omitempty"`
	// Website       *s3_pb.WebsiteConfiguration      `json:"website,omitempty"`
	// RequestPayer  *s3_pb.RequestPayerConfiguration `json:"requestPayer,omitempty"`
	// PublicAccess  *s3_pb.PublicAccessConfiguration `json:"publicAccess,omitempty"`
}

// NewBucketMetadata creates a new BucketMetadata with default values
func NewBucketMetadata() *BucketMetadata {
	return &BucketMetadata{
		Tags: make(map[string]string),
	}
}

// IsEmpty returns true if the metadata has no configuration set
func (bm *BucketMetadata) IsEmpty() bool {
	return len(bm.Tags) == 0 && bm.CORS == nil && bm.Encryption == nil
}

// HasEncryption returns true if bucket has encryption configuration
func (bm *BucketMetadata) HasEncryption() bool {
	return bm.Encryption != nil
}

// HasCORS returns true if bucket has CORS configuration
func (bm *BucketMetadata) HasCORS() bool {
	return bm.CORS != nil
}

// HasTags returns true if bucket has tags
func (bm *BucketMetadata) HasTags() bool {
	return len(bm.Tags) > 0
}

// NewBucketConfigCache creates a new bucket configuration cache
// TTL can be set to a longer duration since cache consistency is maintained
// through real-time metadata subscription events rather than TTL expiration
func NewBucketConfigCache(ttl time.Duration) *BucketConfigCache {
	negativeTTL := ttl / 4 // Negative cache TTL is shorter than positive cache
	if negativeTTL < 30*time.Second {
		negativeTTL = 30 * time.Second // Minimum 30 seconds for negative cache
	}

	cache, _ := lru.New[string, *BucketConfig](bucketCacheCapacity)
	negativeCache, _ := lru.New[string, time.Time](bucketCacheCapacity)
	return &BucketConfigCache{
		cache:         cache,
		negativeCache: negativeCache,
		ttl:           ttl,
		negativeTTL:   negativeTTL,
	}
}

// Get retrieves bucket configuration from cache
func (bcc *BucketConfigCache) Get(bucket string) (*BucketConfig, bool) {
	config, exists := bcc.cache.Get(bucket)
	if !exists {
		return nil, false
	}

	// Check if cache entry is expired (safety fallback; entries are normally updated via events)
	if time.Since(config.LastModified) > bcc.ttl {
		return nil, false
	}

	return config, true
}

// Set stores bucket configuration in cache
func (bcc *BucketConfigCache) Set(bucket string, config *BucketConfig) {
	config.LastModified = time.Now()
	bcc.cache.Add(bucket, config)
}

// Contains reports whether the bucket is resident in the cache, regardless of TTL
func (bcc *BucketConfigCache) Contains(bucket string) bool {
	return bcc.cache.Contains(bucket)
}

// Remove removes bucket configuration from cache
func (bcc *BucketConfigCache) Remove(bucket string) {
	bcc.cache.Remove(bucket)
}

// Clear clears all cached configurations
func (bcc *BucketConfigCache) Clear() {
	bcc.cache.Purge()
	bcc.negativeCache.Purge()
}

// IsNegativelyCached checks if a bucket is in the negative cache (doesn't exist)
func (bcc *BucketConfigCache) IsNegativelyCached(bucket string) bool {
	if cachedTime, exists := bcc.negativeCache.Get(bucket); exists {
		// Check if the negative cache entry is still valid
		if time.Since(cachedTime) < bcc.negativeTTL {
			return true
		}
		// Entry expired, remove it
		bcc.negativeCache.Remove(bucket)
	}
	return false
}

// SetNegativeCache marks a bucket as non-existent in the negative cache. The name is
// copied, as it can be a part of a request, and one too long for a bucket is left out.
func (bcc *BucketConfigCache) SetNegativeCache(bucket string) {
	if len(bucket) <= s3_constants.MaxBucketNameLength {
		bcc.negativeCache.Add(strings.Clone(bucket), time.Now())
	}
}

// RemoveNegativeCache removes a bucket from the negative cache
func (bcc *BucketConfigCache) RemoveNegativeCache(bucket string) {
	bcc.negativeCache.Remove(bucket)
}

// unreadableBucketPolicy is in effect while the stored policy of a bucket cannot
// be read: what that one denies is not known.
var unreadableBucketPolicy = policy_engine.PolicyDocument{
	Version: policy_engine.PolicyVersion2012_10_17,
	Statement: []policy_engine.PolicyStatement{{
		Effect:    policy_engine.PolicyEffectDeny,
		Principal: policy_engine.NewPolicyPrincipalPtr("*"),
		Action:    policy_engine.NewStringOrStringSlice("*"),
		Resource:  policy_engine.NewStringOrStringSlicePtr("*"),
	}},
}

// loadBucketPolicyFromExtended loads and parses bucket policy from entry extended attributes
func loadBucketPolicyFromExtended(entry *filer_pb.Entry, bucket string) *policy_engine.PolicyDocument {
	if entry.Extended == nil {
		return nil
	}

	policyJSON, exists := entry.Extended[BUCKET_POLICY_METADATA_KEY]
	if !exists || len(policyJSON) == 0 {
		glog.V(4).Infof("loadBucketPolicyFromExtended: no bucket policy found for bucket %s", bucket)
		return nil
	}

	policyDoc, err := policy_engine.ParsePolicy(string(policyJSON))
	if err == nil {
		_, err = policy_engine.CompilePolicy(policyDoc)
	}
	if err != nil {
		glog.Errorf("bucket policy for %s cannot be read, denying everything until an admin replaces or deletes it: %v", bucket, err)
		return &unreadableBucketPolicy
	}

	glog.V(3).Infof("loadBucketPolicyFromExtended: loaded bucket policy for bucket %s", bucket)
	return policyDoc
}

// getBucketConfig retrieves bucket configuration with caching
func (s3a *S3ApiServer) getBucketConfig(bucket string) (*BucketConfig, s3err.ErrorCode) {
	// Check negative cache first
	if s3a.bucketConfigCache.IsNegativelyCached(bucket) {
		return nil, s3err.ErrNoSuchBucket
	}

	// Try positive cache
	if config, found := s3a.bucketConfigCache.Get(bucket); found {
		return config, s3err.ErrNone
	}

	// Try to get from filer
	var c *bucketCopy
	var config *BucketConfig
	backfill := s3a.bucketPolicyIAMManager() != nil
	err := s3a.loadBucket(bucket, func(newest *bucketCopy) {
		c = newest
		if c == nil {
			s3a.bucketConfigCache.SetNegativeCache(bucket)
			return
		}
		config = s3a.newBucketConfigFromEntry(bucket, c.entry)
		if !backfill {
			s3a.bucketConfigCache.Set(bucket, config)
		}
	})
	if err != nil {
		glog.Errorf("getBucketConfig: failed to get bucket entry for %s: %v", bucket, err)
		return nil, s3err.ErrInternalError
	}
	if c == nil {
		return nil, s3err.ErrNoSuchBucket
	}

	// A cold load is the first time this gateway learns the bucket's policy
	// exists, and the metadata subscription only mirrors changes - a policy
	// that predates the IAM integration would otherwise never reach the
	// advanced-IAM mirror and its grants would not bind on the IAM path.
	// Synchronous: the IAM auth path primes the bucket through here before
	// evaluating the mirror, so the backfill has to land first - a one-time
	// cost on the load that discovers the policy.
	if backfill {
		if !s3a.ensureBucketPolicyInIAM(bucket, c) && config.BucketPolicy == nil {
			// The policy of a former bucket may be left. The next request tries again.
			return config, s3err.ErrNone
		}
		config = s3a.cacheBackfilledBucketConfig(bucket, c, config)
	}

	return config, s3err.ErrNone
}

// cacheBackfilledBucketConfig caches config, which was built from c, or what
// replaced it since.
func (s3a *S3ApiServer) cacheBackfilledBucketConfig(bucket string, c *bucketCopy, config *BucketConfig) *BucketConfig {
	defer s3a.bucketCopies.lock(bucket)()
	newest := s3a.bucketCopies.get(bucket)
	if newest == nil || newest.entry == nil {
		return config
	}
	if newest != c {
		config = s3a.newBucketConfigFromEntry(bucket, newest.entry)
	}
	s3a.bucketConfigCache.Set(bucket, config)
	return config
}

// aclsDisabled reports whether BucketOwnerEnforced is set, which leaves the ACLs
// of the bucket and of its objects without effect. A bucket that has no
// ownership controls recorded keeps accepting ACLs.
func (config *BucketConfig) aclsDisabled() bool {
	return config.Ownership != "" && s3_constants.EffectiveOwnership(config.Ownership) == s3_constants.OwnershipBucketOwnerEnforced
}

// aclOwner returns the account that owns the bucket, or the one that a bucket
// without a recorded owner has.
func (config *BucketConfig) aclOwner() string {
	if config.Owner == "" {
		return AccountAdmin.Id
	}
	return config.Owner
}

// newBucketConfigFromEntry builds a BucketConfig from the bucket's filer
// entry, parsing Entry.Extended / Entry.Content into the cached fields
// (versioning flag, ACL, owner, object lock, bucket policy, CORS, tags,
// encryption, lifecycle TTL resolver). It is the single source of truth for
// that mapping; the read path (getBucketConfig), the write path
// (updateBucketConfig), and the meta-log subscription cache refresher all
// funnel through here so a missed field can't silently keep stale data —
// e.g. a stale LifecycleTTL after a Put/DeleteBucketLifecycle would keep
// stamping the old policy's irreversible volume TTL onto new writes.
func (s3a *S3ApiServer) newBucketConfigFromEntry(bucket string, entry *filer_pb.Entry) *BucketConfig {
	config := &BucketConfig{
		Name: bucket,
	}
	if entry == nil {
		return config
	}

	if entry.Attributes != nil {
		config.Inode = filer.FromPbEntry(s3a.bucketRoot(bucket), entry).ShownInode()
		config.Crtime = entry.Attributes.Crtime
	}

	if entry.Extended != nil {
		if versioning, exists := entry.Extended[s3_constants.ExtVersioningKey]; exists {
			config.Versioning = string(versioning)
		}
		if ownership, exists := entry.Extended[s3_constants.ExtOwnershipKey]; exists {
			config.Ownership = string(ownership)
		}
		config.OwnershipDeleted = len(entry.Extended[s3_constants.ExtOwnershipDeletedKey]) > 0
		config.DefaultStorageClass = string(entry.Extended[s3_constants.ExtDefaultStorageClassKey])
		config.PublicAccessBlock = storedPublicAccessBlock(bucket, entry.Extended)
		if acl, exists := entry.Extended[s3_constants.ExtAmzAclKey]; exists {
			config.ACL = acl
			// Parse ACL once and cache public-read status.
			config.IsPublicRead = !config.aclsDisabled() && !config.PublicAccessBlock.ignoresPublicAcls() && parseAndCachePublicReadStatus(acl)
		}
		config.Owner = bucketOwnerAccountId(s3a.iam, entry)
		if identityId, exists := entry.Extended[s3_constants.AmzIdentityId]; exists {
			config.IdentityId = string(identityId)
		}
		if objectLockConfig, found := LoadObjectLockConfigurationFromExtended(entry); found {
			config.ObjectLockConfig = objectLockConfig
		}
		config.BucketPolicy = loadBucketPolicyFromExtended(entry, bucket)
		if algorithm := s3tables.DeclaredBucketEncryption(entry); algorithm != "" {
			config.DeclaredEncryption = &s3_pb.EncryptionConfiguration{SseAlgorithm: algorithm}
		}

		if lifecycleXML, exists := entry.Extended[bucketLifecycleConfigurationXMLKey]; exists && len(lifecycleXML) > 0 {
			config.LifecycleXML = lifecycleXML
			config.LifecycleTransitionMinSize = string(entry.Extended[bucketLifecycleTransitionMinimumObjectSizeKey])
		}

		if notificationXML := entry.Extended[s3_constants.ExtNotificationConfigurationKey]; len(notificationXML) > 0 {
			config.NotificationXML = notificationXML
			if parsed, err := s3notification.ParseConfiguration(notificationXML); err == nil {
				config.Notification = parsed
			} else {
				glog.V(1).Infof("newBucketConfigFromEntry: bucket %s notification xml parse: %v", bucket, err)
			}
		}

		// The lifecycle TTL fast path is opt-in per bucket: a volume TTL
		// stamped at write time can't honor a later policy change (rule
		// removed or lengthened) the way worker-driven expiration does,
		// so it stays off unless explicitly enabled. Skip the XML parse
		// entirely when off. nil on parse error so the PUT path falls
		// through to "no TTL" rather than rejecting writes.
		if bytes.Equal(entry.Extended[s3_constants.ExtLifecycleTtlFastPathKey], []byte("true")) && len(config.LifecycleXML) > 0 {
			if rules, err := lifecycle_xml.ParseCanonical(config.LifecycleXML); err == nil {
				// Object Lock requires versioning, so an ObjectLockConfig
				// implies the bucket is versioned even when the explicit
				// Versioning header was never written. BucketIsVersioned
				// in this file uses the same OR — keep them aligned.
				versioned := config.Versioning == s3_constants.VersioningEnabled ||
					config.Versioning == s3_constants.VersioningSuspended ||
					config.ObjectLockConfig != nil
				config.LifecycleTTL = NewLifecycleTTLResolver(rules, versioned)
			} else {
				glog.V(1).Infof("newBucketConfigFromEntry: bucket %s lifecycle xml parse: %v", bucket, err)
			}
		}
	}

	// Parse tags, CORS, and encryption from the entry's Content field.
	if len(entry.Content) > 0 {
		var protoMetadata s3_pb.BucketMetadata
		if err := proto.Unmarshal(entry.Content, &protoMetadata); err != nil {
			glog.Errorf("newBucketConfigFromEntry: failed to unmarshal metadata for bucket %s: %v", bucket, err)
		} else {
			config.Tags = protoMetadata.Tags
			config.CORS = corsConfigFromProto(protoMetadata.Cors)
			config.Encryption = protoMetadata.Encryption
		}
	}

	return config
}

// updateBucketConfig updates bucket configuration and invalidates cache.
// It reads the bucket entry fresh from the filer so the patch diff is
// computed against current state rather than a possibly stale cached copy.
func (s3a *S3ApiServer) updateBucketConfig(bucket string, updateFn func(*BucketConfig) error) s3err.ErrorCode {
	entry, err := s3a.getBucketEntry(bucket)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return s3err.ErrNoSuchBucket
		}
		glog.Errorf("updateBucketConfig: failed to get bucket entry for %s: %v", bucket, err)
		return s3err.ErrInternalError
	}

	config := s3a.newBucketConfigFromEntry(bucket, entry)
	loadedPAB := config.PublicAccessBlock
	loadedPABXML, _ := xml.Marshal(loadedPAB)

	// Apply update function
	if err := updateFn(config); err != nil {
		glog.Errorf("updateBucketConfig: update function failed for bucket %s: %v", bucket, err)
		return s3err.ErrInternalError
	}

	oldExt := entry.GetExtended()
	newExt := make(map[string][]byte, len(oldExt))
	for k, v := range oldExt {
		newExt[k] = v
	}
	if err := applyBucketConfigToExtended(config, newExt); err != nil {
		glog.Errorf("updateBucketConfig: failed to serialize config for bucket %s: %v", bucket, err)
		return s3err.ErrInternalError
	}
	// Keep the stored bytes, readable or not, unless updateFn changed the setting.
	if loadedPAB != nil && config.PublicAccessBlock == loadedPAB && bytes.Equal(newExt[s3_constants.ExtPublicAccessBlockKey], loadedPABXML) {
		newExt[s3_constants.ExtPublicAccessBlockKey] = oldExt[s3_constants.ExtPublicAccessBlockKey]
	}

	// Patch only the changed/removed extended keys, leaving Entry.content
	// untouched so a concurrent content write (e.g. encryption) is preserved.
	set := make(map[string][]byte)
	for k, v := range newExt {
		if ov, ok := oldExt[k]; !ok || !bytes.Equal(ov, v) {
			set[k] = v
		}
	}
	var del []string
	for k := range oldExt {
		if _, ok := newExt[k]; !ok {
			del = append(del, k)
		}
	}
	glog.V(3).Infof("updateBucketConfig: patching %d/%d extended keys for bucket %s", len(set), len(del), bucket)
	if err := s3a.patchBucketEntry(bucket, &filer_pb.ObjectMutation{SetExtended: set, DeleteExtended: del}); err != nil {
		// The patch may have been stored all the same.
		s3a.rereadBucket(bucket, 0)
		if isBucketNotFoundErr(err) {
			return s3err.ErrNoSuchBucket
		}
		glog.Errorf("updateBucketConfig: failed to patch bucket entry for %s: %v", bucket, err)
		return s3err.ErrInternalError
	}

	// Invalidate rather than cache the updated config: it may be stale relative
	// to a concurrent write. The next read re-fetches the merged entry.
	var replacedNs int64
	if len(set) > 0 || len(del) > 0 {
		replacedNs = entry.CommitTsNs
	}
	s3a.rereadBucket(bucket, replacedNs)

	return s3err.ErrNone
}

// applyBucketConfigToExtended maps the persisted BucketConfig fields onto an
// extended-attribute map; keys not derived from BucketConfig are left alone.
func applyBucketConfigToExtended(config *BucketConfig, ext map[string][]byte) error {
	setOrDelete := func(key string, value []byte) {
		if len(value) > 0 {
			ext[key] = value
		} else {
			delete(ext, key)
		}
	}
	setOrDelete(s3_constants.ExtVersioningKey, []byte(config.Versioning))
	setOrDelete(s3_constants.ExtOwnershipKey, []byte(config.Ownership))
	setOrDelete(s3_constants.ExtDefaultStorageClassKey, []byte(config.DefaultStorageClass))
	if config.OwnershipDeleted && config.Ownership == "" {
		ext[s3_constants.ExtOwnershipDeletedKey] = []byte("true")
	} else {
		delete(ext, s3_constants.ExtOwnershipDeletedKey)
	}
	if config.PublicAccessBlock != nil {
		data, err := xml.Marshal(config.PublicAccessBlock)
		if err != nil {
			return err
		}
		ext[s3_constants.ExtPublicAccessBlockKey] = data
	} else {
		delete(ext, s3_constants.ExtPublicAccessBlockKey)
	}
	setOrDelete(s3_constants.ExtAmzAclKey, config.ACL)
	setOrDelete(s3_constants.ExtAmzOwnerKey, []byte(config.Owner))
	setOrDelete(bucketLifecycleConfigurationXMLKey, config.LifecycleXML)
	setOrDelete(s3_constants.ExtNotificationConfigurationKey, config.NotificationXML)
	if len(config.LifecycleXML) > 0 && config.LifecycleTransitionMinSize != "" {
		ext[bucketLifecycleTransitionMinimumObjectSizeKey] = []byte(config.LifecycleTransitionMinSize)
	} else {
		delete(ext, bucketLifecycleTransitionMinimumObjectSizeKey)
	}
	// Object Lock, once enabled, is never deleted; a nil config leaves any
	// existing keys untouched.
	if config.ObjectLockConfig != nil {
		return StoreObjectLockConfigurationInExtended(&filer_pb.Entry{Extended: ext}, config.ObjectLockConfig)
	}
	return nil
}

// patchBucketEntry applies a field-level PATCH_EXTENDED mutation to the bucket's
// entry via ObjectTransaction, routed to the bucket's owner filer so its per-path
// lock serializes concurrent config writes cluster-wide rather than racing
// whole-entry rewrites. The transaction requires the bucket entry to exist: a
// PATCH on an absent entry is otherwise a silent no-op, which would acknowledge
// a config write that never landed. An empty mutation still ships so the
// existence condition runs on its own.
func (s3a *S3ApiServer) patchBucketEntry(bucket string, m *filer_pb.ObjectMutation) error {
	dir := s3a.option.BucketsPath
	bucketPath := dir + "/" + bucket
	req := &filer_pb.ObjectTransactionRequest{
		LockKey:   bucketPath,
		RouteKey:  objectWriteRouteKeyPrefix + bucketPath,
		Condition: clause(filer_pb.WriteCondition_IF_EXISTS),
	}
	if m != nil && (len(m.SetExtended) > 0 || len(m.DeleteExtended) > 0 || m.SetContent) {
		m.Type = filer_pb.ObjectMutation_PATCH_EXTENDED
		m.Directory = dir
		m.Name = bucket
		req.Mutations = []*filer_pb.ObjectMutation{m}
	}
	respErr := func(resp *filer_pb.ObjectTransactionResponse, err error) error {
		if err != nil {
			return err
		}
		// The only precondition on this request is the bucket's own existence,
		// so a failed condition is a missing bucket, not a policy violation.
		if resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED || resp.Error == "precondition failed" {
			return fmt.Errorf("patch bucket %s: %w", bucket, filer_pb.ErrNotFound)
		}
		if resp.Error != "" {
			return fmt.Errorf("patch bucket %s: %s", bucket, resp.Error)
		}
		return nil
	}
	if s3a.objectWriteLockClient != nil {
		if owner := s3a.objectWriteLockClient.PrimaryForKey(req.RouteKey); owner != "" {
			return respErr(s3a.objectTxnOnFiler(context.Background(), owner, req))
		}
	}
	return s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return respErr(client.ObjectTransaction(context.Background(), req))
	})
}

// maxBucketEntryAttempts is how often updateBucketEntry tries. Each time that it fails
// another change was stored, so this is about how many of them can come at the same
// moment. Terraform sends up to ten.
const maxBucketEntryAttempts = 30

// updateBucketEntry applies change to the bucket's entry and stores it. The write
// lands only over the entry that change was given, so a bucket setting written
// since is not lost. After a conflict the entry is read from the owner filer,
// which refused the write: another filer may not have the newer setting yet.
// Once ctx ends no further write is sent.
func (s3a *S3ApiServer) updateBucketEntry(ctx context.Context, bucket string, change func(entry *filer_pb.Entry) error) error {
	// .system and the like are no buckets, as for getBucketEntry.
	if strings.HasPrefix(bucket, ".") {
		return ErrBucketNotFound
	}
	var owner pb.ServerAddress
	for attempt := 1; ; attempt++ {
		entry, err := s3a.lookupEntryPreferringOwner(owner, s3a.bucketRoot(bucket), bucket)
		if err == nil {
			if err := ctx.Err(); err != nil {
				return err
			}
			expected := proto.Clone(entry).(*filer_pb.Entry)
			if err := change(entry); err != nil {
				return err
			}
			var resp *filer_pb.UpdateEntryResponse
			if resp, err = s3a.conditionalUpdateEntry(ctx, s3a.bucketRoot(bucket), entry, expected); err == nil {
				s3a.installBucketWrite(bucket, expected, entry, resp.GetMetadataEvent())
				return nil
			}
			if status.Code(err) != codes.FailedPrecondition {
				s3a.rereadBucket(bucket, 0) // it may have been stored all the same
			}
		}
		if status.Code(err) == codes.FailedPrecondition && attempt < maxBucketEntryAttempts {
			owner = s3a.bucketWriteOwner(bucket)
			// Those that failed together would read and fail together again.
			time.Sleep(rand.N(time.Duration(attempt) * time.Millisecond))
			continue
		}
		if err != nil && isBucketNotFoundErr(err) {
			return fmt.Errorf("%w: %v", ErrBucketNotFound, err)
		}
		return err
	}
}

// updateBucketACLSettings applies change to the ACL, the owner and the ownership
// setting of a bucket. Whether one of them can be set depends on the others, so
// change decides on the stored ones, and what it sets lands only over those.
func (s3a *S3ApiServer) updateBucketACLSettings(ctx context.Context, bucket string, change func(config *BucketConfig) s3err.ErrorCode) s3err.ErrorCode {
	err := s3a.updateBucketEntry(ctx, bucket, func(entry *filer_pb.Entry) error {
		config := s3a.newBucketConfigFromEntry(bucket, entry)
		if errCode := change(config); errCode != s3err.ErrNone {
			return s3ErrorCode(errCode)
		}
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		for key, value := range map[string][]byte{
			s3_constants.ExtAmzAclKey:    config.ACL,
			s3_constants.ExtAmzOwnerKey:  []byte(config.Owner),
			s3_constants.ExtOwnershipKey: []byte(config.Ownership),
		} {
			if len(value) > 0 {
				entry.Extended[key] = value
			} else {
				delete(entry.Extended, key)
			}
		}
		if config.Ownership != "" {
			delete(entry.Extended, s3_constants.ExtOwnershipDeletedKey)
		}
		return nil
	})
	var refused s3ErrorCode
	switch {
	case err == nil:
		return s3err.ErrNone
	case errors.As(err, &refused):
		return s3err.ErrorCode(refused)
	case errors.Is(err, ErrBucketNotFound):
		return s3err.ErrNoSuchBucket
	default:
		glog.Errorf("update the ACL settings of bucket %s: %v", bucket, err)
		return s3err.ErrInternalError
	}
}

// isVersioningEnabled checks if versioning is enabled for a bucket (with caching)
func (s3a *S3ApiServer) isVersioningEnabled(bucket string) (bool, error) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		if errCode == s3err.ErrNoSuchBucket {
			return false, filer_pb.ErrNotFound
		}
		return false, fmt.Errorf("failed to get bucket config: %v", errCode)
	}

	// Versioning is enabled if explicitly set to "Enabled" OR if object lock is enabled
	// (since object lock requires versioning to be enabled)
	return config.Versioning == s3_constants.VersioningEnabled || config.ObjectLockConfig != nil, nil
}

// isVersioningConfigured checks if versioning has been configured (either Enabled or Suspended)
func (s3a *S3ApiServer) isVersioningConfigured(bucket string) (bool, error) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		if errCode == s3err.ErrNoSuchBucket {
			return false, filer_pb.ErrNotFound
		}
		return false, fmt.Errorf("failed to get bucket config: %v", errCode)
	}

	// Versioning is configured if explicitly set to either "Enabled" or "Suspended"
	// OR if object lock is enabled (which forces versioning)
	return config.Versioning != "" || config.ObjectLockConfig != nil, nil
}

// checkVersionIdConfigured reports ErrInvalidArgument when versionId names a
// specific version on a bucket that has never had versioning configured. The
// implicit "null" version of pre-versioning objects stays addressable.
func (s3a *S3ApiServer) checkVersionIdConfigured(bucket, versionId string) s3err.ErrorCode {
	if versionId == "" || versionId == "null" {
		return s3err.ErrNone
	}
	configured, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		// Missing buckets and lookup failures are answered by the handler path.
		return s3err.ErrNone
	}
	if !configured {
		return s3err.ErrInvalidArgument
	}
	return s3err.ErrNone
}

// isObjectLockEnabled checks if Object Lock is enabled for a bucket (with caching)
func (s3a *S3ApiServer) isObjectLockEnabled(bucket string) (bool, error) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		if errCode == s3err.ErrNoSuchBucket {
			return false, filer_pb.ErrNotFound
		}
		return false, fmt.Errorf("failed to get bucket config: %v", errCode)
	}

	return config.ObjectLockConfig != nil, nil
}

// isObjectLockEnabledOnFiler is isObjectLockEnabled for a caller that removes or
// replaces data for good. The cache learns of changes from events, which can be
// far behind, so the filer has to confirm that the bucket has no Object Lock.
func (s3a *S3ApiServer) isObjectLockEnabledOnFiler(bucket string) (bool, error) {
	enabled, err := s3a.isObjectLockEnabled(bucket)
	if enabled || err != nil {
		return enabled, err
	}
	s3a.bucketCopies.init()
	if _, ok := s3a.bucketCopies.unlocked.Get(bucket); ok { // Contains counts expired ones, too
		return false, nil
	}
	entry, err := s3a.readBucketEntry(bucket)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return false, fmt.Errorf("read bucket %s: %w", bucket, err)
	}
	if _, enabled = LoadObjectLockConfigurationFromExtended(entry); !enabled {
		s3a.bucketCopies.unlocked.Add(bucket, struct{}{})
		return false, nil
	}
	return true, s3a.loadBucket(bucket, nil)
}

// getVersioningState returns the detailed versioning state for a bucket
func (s3a *S3ApiServer) getVersioningState(bucket string) (string, error) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		if errCode == s3err.ErrNoSuchBucket {
			// Signal to callers that the bucket does not exist so they can
			// decide whether to auto-create it (e.g., in PUT handlers).
			return "", filer_pb.ErrNotFound
		}
		glog.Errorf("getVersioningState: failed to get bucket config for %s: %v", bucket, errCode)
		return "", fmt.Errorf("failed to get bucket config: %v", errCode)
	}

	// If object lock is enabled, versioning must be enabled regardless of explicit setting
	if config.ObjectLockConfig != nil {
		return s3_constants.VersioningEnabled, nil
	}

	// Return the explicit versioning status (empty string means never configured)
	return config.Versioning, nil
}

// getBucketVersioningStatus returns the versioning status for a bucket
func (s3a *S3ApiServer) getBucketVersioningStatus(bucket string) (string, s3err.ErrorCode) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		return "", errCode
	}

	// Return exactly what's stored - empty string means versioning was never configured
	// This matches AWS S3 behavior where new buckets have no Status field in GetBucketVersioning response
	return config.Versioning, s3err.ErrNone
}

// setBucketVersioningStatus sets the versioning status for a bucket
func (s3a *S3ApiServer) setBucketVersioningStatus(bucket, status string) s3err.ErrorCode {
	errCode := s3a.updateBucketConfig(bucket, func(config *BucketConfig) error {
		config.Versioning = status
		return nil
	})
	return errCode
}

// getBucketOwnership returns the ownership setting for a bucket
func (s3a *S3ApiServer) getBucketOwnership(bucket string) (string, s3err.ErrorCode) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		return "", errCode
	}
	if config.OwnershipDeleted && config.Ownership == "" {
		return "", s3err.OwnershipControlsNotFoundError
	}

	return s3_constants.EffectiveOwnership(config.Ownership), s3err.ErrNone
}

// setBucketOwnership sets the ownership setting for a bucket. BucketOwnerEnforced
// disables ACLs. As in S3, that of the bucket must not give others access any
// more then: this is not the way to take it from them.
func (s3a *S3ApiServer) setBucketOwnership(ctx context.Context, bucket, ownership string) s3err.ErrorCode {
	return s3a.updateBucketACLSettings(ctx, bucket, func(config *BucketConfig) s3err.ErrorCode {
		if ownership == s3_constants.OwnershipBucketOwnerEnforced && !config.aclsDisabled() && grantsOthers(parseAclGrants(config.ACL), config.aclOwner()) {
			return s3err.ErrInvalidBucketAclWithObjectOwnership
		}
		config.Ownership = ownership
		return s3err.ErrNone
	})
}

// getCORSConfiguration retrieves CORS configuration with caching
func (s3a *S3ApiServer) getCORSConfiguration(bucket string) (*cors.CORSConfiguration, s3err.ErrorCode) {
	config, errCode := s3a.getBucketConfig(bucket)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}

	return config.CORS, s3err.ErrNone
}

// updateCORSConfiguration updates the CORS configuration for a bucket
func (s3a *S3ApiServer) updateCORSConfiguration(bucket string, corsConfig *cors.CORSConfiguration) s3err.ErrorCode {
	// Update using structured API
	// Note: UpdateBucketCORS -> UpdateBucketMetadata
	// already invalidates the cache synchronously after successful update
	err := s3a.UpdateBucketCORS(bucket, corsConfig)
	if err != nil {
		if isBucketNotFoundErr(err) {
			return s3err.ErrNoSuchBucket
		}
		glog.Errorf("updateCORSConfiguration: failed to update CORS config for bucket %s: %v", bucket, err)
		return s3err.ErrInternalError
	}

	return s3err.ErrNone
}

// removeCORSConfiguration removes the CORS configuration for a bucket
func (s3a *S3ApiServer) removeCORSConfiguration(bucket string) s3err.ErrorCode {
	// Update using structured API
	// Note: ClearBucketCORS -> UpdateBucketMetadata
	// already invalidates the cache synchronously after successful update
	err := s3a.ClearBucketCORS(bucket)
	if err != nil {
		if isBucketNotFoundErr(err) {
			return s3err.ErrNoSuchBucket
		}
		glog.Errorf("removeCORSConfiguration: failed to remove CORS config for bucket %s: %v", bucket, err)
		return s3err.ErrInternalError
	}

	return s3err.ErrNone
}

// Conversion functions between CORS types and protobuf types

// corsRuleToProto converts a CORS rule to protobuf format
func corsRuleToProto(rule cors.CORSRule) *s3_pb.CORSRule {
	return &s3_pb.CORSRule{
		AllowedHeaders: rule.AllowedHeaders,
		AllowedMethods: rule.AllowedMethods,
		AllowedOrigins: rule.AllowedOrigins,
		ExposeHeaders:  rule.ExposeHeaders,
		MaxAgeSeconds:  int32(getMaxAgeSecondsValue(rule.MaxAgeSeconds)),
		Id:             rule.ID,
	}
}

// corsRuleFromProto converts a protobuf CORS rule to standard format
func corsRuleFromProto(protoRule *s3_pb.CORSRule) cors.CORSRule {
	var maxAge *int
	// Always create the pointer if MaxAgeSeconds is >= 0
	// This prevents nil pointer dereferences in tests and matches AWS behavior
	if protoRule.MaxAgeSeconds >= 0 {
		age := int(protoRule.MaxAgeSeconds)
		maxAge = &age
	}
	// Only leave maxAge as nil if MaxAgeSeconds was explicitly set to a negative value

	return cors.CORSRule{
		AllowedHeaders: protoRule.AllowedHeaders,
		AllowedMethods: protoRule.AllowedMethods,
		AllowedOrigins: protoRule.AllowedOrigins,
		ExposeHeaders:  protoRule.ExposeHeaders,
		MaxAgeSeconds:  maxAge,
		ID:             protoRule.Id,
	}
}

// corsConfigToProto converts CORS configuration to protobuf format
func corsConfigToProto(config *cors.CORSConfiguration) *s3_pb.CORSConfiguration {
	if config == nil {
		return nil
	}

	protoRules := make([]*s3_pb.CORSRule, len(config.CORSRules))
	for i, rule := range config.CORSRules {
		protoRules[i] = corsRuleToProto(rule)
	}

	return &s3_pb.CORSConfiguration{
		CorsRules: protoRules,
	}
}

// corsConfigFromProto converts protobuf CORS configuration to standard format
func corsConfigFromProto(protoConfig *s3_pb.CORSConfiguration) *cors.CORSConfiguration {
	if protoConfig == nil {
		return nil
	}

	rules := make([]cors.CORSRule, len(protoConfig.CorsRules))
	for i, protoRule := range protoConfig.CorsRules {
		rules[i] = corsRuleFromProto(protoRule)
	}

	return &cors.CORSConfiguration{
		CORSRules: rules,
	}
}

// getMaxAgeSecondsValue safely extracts max age seconds value; -1 stores an unset MaxAgeSeconds
func getMaxAgeSecondsValue(maxAge *int) int {
	if maxAge == nil {
		return -1
	}
	return *maxAge
}

// parseAndCachePublicReadStatus parses the ACL and caches the public-read status
func parseAndCachePublicReadStatus(acl []byte) bool {
	return isPublicReadGrants(parseAclGrants(acl))
}

// getBucketMetadata retrieves bucket metadata as a structured object with caching
func (s3a *S3ApiServer) getBucketMetadata(bucket string) (*BucketMetadata, error) {
	if s3a.bucketConfigCache != nil {
		// Check negative cache first
		if s3a.bucketConfigCache.IsNegativelyCached(bucket) {
			return nil, fmt.Errorf("bucket directory not found %s", bucket)
		}

		// Build from the cached parsed config; copy the tags so callers
		// can't mutate the cached map.
		if config, found := s3a.bucketConfigCache.Get(bucket); found {
			metadata := NewBucketMetadata()
			for k, v := range config.Tags {
				metadata.Tags[k] = v
			}
			metadata.CORS = config.CORS
			metadata.Encryption = config.Encryption
			return metadata, nil
		}
	}

	// Load directly from filer
	return s3a.loadBucketMetadataFromFiler(bucket)
}

// loadBucketMetadataFromFiler loads bucket metadata directly from the filer
func (s3a *S3ApiServer) loadBucketMetadataFromFiler(bucket string) (*BucketMetadata, error) {
	if err := checkBucketPathName(bucket); err != nil {
		return nil, err
	}

	// Get bucket directory entry to access its content
	var entry *filer_pb.Entry
	err := s3a.loadBucket(bucket, func(c *bucketCopy) {
		if c != nil {
			entry = c.entry
		} else if s3a.bucketConfigCache != nil {
			s3a.bucketConfigCache.SetNegativeCache(bucket)
		}
	})
	if err == nil && entry == nil {
		err = filer_pb.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("error retrieving bucket directory %s: %w", bucket, err)
	}

	return bucketMetadataOf(bucket, entry)
}

// bucketMetadataOf returns the metadata that a bucket's entry holds in its content.
func bucketMetadataOf(bucket string, entry *filer_pb.Entry) (*BucketMetadata, error) {
	if len(entry.Content) == 0 {
		return NewBucketMetadata(), nil
	}

	// Unmarshal metadata from protobuf
	var protoMetadata s3_pb.BucketMetadata
	if err := proto.Unmarshal(entry.Content, &protoMetadata); err != nil {
		glog.Errorf("getBucketMetadata: failed to unmarshal protobuf metadata for bucket %s: %v", bucket, err)
		return nil, fmt.Errorf("failed to unmarshal bucket metadata for %s: %w", bucket, err)
	}

	// Convert protobuf CORS to standard CORS
	corsConfig := corsConfigFromProto(protoMetadata.Cors)

	// Create and return structured metadata
	metadata := &BucketMetadata{
		Tags:       protoMetadata.Tags,
		CORS:       corsConfig,
		Encryption: protoMetadata.Encryption,
	}

	return metadata, nil
}

// marshal returns the metadata as a bucket's entry holds it, in its content.
func (metadata *BucketMetadata) marshal() ([]byte, error) {
	metadataBytes, err := proto.Marshal(&s3_pb.BucketMetadata{
		Tags:       metadata.Tags,
		Cors:       corsConfigToProto(metadata.CORS),
		Encryption: metadata.Encryption,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal bucket metadata to protobuf: %w", err)
	}
	return metadataBytes, nil
}

// checkBucketPathName refuses a name that leads out of the directory of the buckets.
func checkBucketPathName(bucket string) error {
	if bucket == "" || bucket == "." || strings.ContainsAny(bucket, `/\~`) || strings.Contains(bucket, "..") {
		return fmt.Errorf("invalid bucket name: %s", bucket)
	}
	return nil
}

// New structured API functions using BucketMetadata

// GetBucketMetadata retrieves complete bucket metadata as a structured object
func (s3a *S3ApiServer) GetBucketMetadata(bucket string) (*BucketMetadata, error) {
	return s3a.getBucketMetadata(bucket)
}

// UpdateBucketMetadata changes the tags, the CORS or the encryption configuration of a
// bucket, which are stored together. The write lands only over those that update was
// given, so what another request changes at the same time is not lost.
func (s3a *S3ApiServer) UpdateBucketMetadata(bucket string, update func(*BucketMetadata) error) error {
	if err := checkBucketPathName(bucket); err != nil {
		return err
	}
	return s3a.updateBucketEntry(context.Background(), bucket, func(entry *filer_pb.Entry) error {
		metadata, err := bucketMetadataOf(bucket, entry)
		if err != nil {
			return fmt.Errorf("failed to get current bucket metadata: %w", err)
		}
		if err := update(metadata); err != nil {
			return fmt.Errorf("failed to apply metadata update: %w", err)
		}
		entry.Content, err = metadata.marshal()
		return err
	})
}

// Helper functions for specific metadata operations using structured API

// UpdateBucketTags sets bucket tags using the structured API
func (s3a *S3ApiServer) UpdateBucketTags(bucket string, tags map[string]string) error {
	return s3a.UpdateBucketMetadata(bucket, func(metadata *BucketMetadata) error {
		metadata.Tags = tags
		return nil
	})
}

// UpdateBucketCORS sets bucket CORS configuration using the structured API
func (s3a *S3ApiServer) UpdateBucketCORS(bucket string, corsConfig *cors.CORSConfiguration) error {
	return s3a.UpdateBucketMetadata(bucket, func(metadata *BucketMetadata) error {
		metadata.CORS = corsConfig
		return nil
	})
}

// UpdateBucketEncryption sets bucket encryption configuration using the structured API
func (s3a *S3ApiServer) UpdateBucketEncryption(bucket string, encryptionConfig *s3_pb.EncryptionConfiguration) error {
	return s3a.UpdateBucketMetadata(bucket, func(metadata *BucketMetadata) error {
		metadata.Encryption = encryptionConfig
		return nil
	})
}

// ClearBucketTags removes all bucket tags using the structured API
func (s3a *S3ApiServer) ClearBucketTags(bucket string) error {
	return s3a.UpdateBucketMetadata(bucket, func(metadata *BucketMetadata) error {
		metadata.Tags = make(map[string]string)
		return nil
	})
}

// ClearBucketCORS removes bucket CORS configuration using the structured API
func (s3a *S3ApiServer) ClearBucketCORS(bucket string) error {
	return s3a.UpdateBucketMetadata(bucket, func(metadata *BucketMetadata) error {
		metadata.CORS = nil
		return nil
	})
}

// ClearBucketEncryption removes bucket encryption configuration using the structured API
func (s3a *S3ApiServer) ClearBucketEncryption(bucket string) error {
	return s3a.UpdateBucketMetadata(bucket, func(metadata *BucketMetadata) error {
		metadata.Encryption = nil
		return nil
	})
}
