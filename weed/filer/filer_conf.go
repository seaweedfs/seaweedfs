package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/viant/ptrie"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	jsonpb "google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	DirectoryEtcRoot      = "/etc/"
	DirectoryEtcSeaweedFS = "/etc/seaweedfs"
	DirectoryEtcRemote    = "/etc/remote"
	SyncCursorDir         = DirectoryEtcSeaweedFS + "/filer_sync"
	FilerConfName         = "filer.conf"
	IamConfigDirectory    = "/etc/iam"
	IamIdentityFile       = "identity.json"
	IamPoliciesFile       = "policies.json"

	// IamPolicyMigratedKey is an extended attribute of the file of a policy, as it was made
	// for a policy of IamPoliciesFile. Whoever writes the file after that takes it away.
	IamPolicyMigratedKey = "Seaweed-Iam-Policy-Migrated"
)

// FilerConfVersion is stamped into every configuration this build writes.
// Version 0 predates worm presence and version 1 predates fsync presence: both
// were written with EmitUnpopulated, so every rule carries an explicit false
// that meant nothing. Reading one back as an override would silently lift the
// setting off nested paths, so a false from an older version is dropped to unset.
const FilerConfVersion = 2

// A live FilerConf publishes whole tries on reload. Build or edit rules only
// on a private configuration, never on one being read by the filer.
type FilerConf struct {
	rules *atomic.Pointer[StorageRules]
}

// StorageRules is a read-only view of one generation of filer.conf.
type StorageRules struct {
	trie ptrie.Trie[*filer_pb.FilerConf_PathConf]
}

// Snapshot keeps related lookups on the same rules across filer reloads.
func (fc *FilerConf) Snapshot() StorageRules {
	return *fc.rules.Load()
}

func ReadFilerConf(filerGrpcAddress pb.ServerAddress, grpcDialOption grpc.DialOption, masterClient *wdclient.MasterClient, tokenSource ...security.FilerTokenSource) (*FilerConf, error) {
	return ReadFilerConfFromFilers([]pb.ServerAddress{filerGrpcAddress}, grpcDialOption, masterClient, tokenSource...)
}

// ReadFilerConfFromFilers reads filer configuration with multi-filer failover support.
// An optional token source authenticates the logical client per RPC; nil keeps
// the existing anonymous behavior for callers that do not hold a filer key.
func ReadFilerConfFromFilers(filerGrpcAddresses []pb.ServerAddress, grpcDialOption grpc.DialOption, masterClient *wdclient.MasterClient, tokenSource ...security.FilerTokenSource) (*FilerConf, error) {
	var data []byte
	var source security.FilerTokenSource
	if len(tokenSource) > 0 {
		source = tokenSource[0]
	}
	if err := pb.WithOneOfGrpcFilerClients(false, filerGrpcAddresses, grpcDialOption, source, func(client filer_pb.SeaweedFilerClient) error {
		if masterClient != nil {
			var buf bytes.Buffer
			if err := ReadEntry(masterClient, client, DirectoryEtcSeaweedFS, FilerConfName, &buf); err != nil {
				return err
			}
			data = buf.Bytes()
			return nil
		}
		content, err := ReadInsideFiler(context.Background(), client, DirectoryEtcSeaweedFS, FilerConfName)
		if err != nil {
			return err
		}
		data = content
		return nil
	}); err != nil && err != filer_pb.ErrNotFound {
		return nil, fmt.Errorf("read %s/%s: %w", DirectoryEtcSeaweedFS, FilerConfName, err)
	}

	fc := NewFilerConf()
	if len(data) > 0 {
		if err := fc.LoadFromBytes(data); err != nil {
			return nil, fmt.Errorf("parse %s/%s: %v", DirectoryEtcSeaweedFS, FilerConfName, err)
		}
	}
	return fc, nil
}

func NewFilerConf() (fc *FilerConf) {
	return &FilerConf{rules: newStorageRules(ptrie.New[*filer_pb.FilerConf_PathConf]())}
}

func newStorageRules(trie ptrie.Trie[*filer_pb.FilerConf_PathConf]) *atomic.Pointer[StorageRules] {
	rules := new(atomic.Pointer[StorageRules])
	rules.Store(&StorageRules{trie})
	return rules
}

func (fc *FilerConf) loadFromFiler(filer *Filer) (err error) {
	filerConfPath := util.NewFullPath(DirectoryEtcSeaweedFS, FilerConfName)
	entry, err := filer.FindEntry(context.Background(), filerConfPath)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			return nil
		}
		glog.Errorf("read filer conf entry %s: %v", filerConfPath, err)
		return
	}

	if len(entry.Content) > 0 {
		return fc.LoadFromBytes(entry.Content)
	}

	return fc.loadFromChunks(filer, entry.Content, entry.GetChunks(), entry.Size())
}

func (fc *FilerConf) loadFromChunks(filer *Filer, content []byte, chunks []*filer_pb.FileChunk, size uint64) (err error) {
	if len(content) == 0 {
		content, err = filer.readEntry(chunks, size)
		if err != nil {
			glog.Errorf("read filer conf content: %v", err)
			return
		}
	}

	return fc.LoadFromBytes(content)
}

func (fc *FilerConf) LoadFromBytes(data []byte) (err error) {
	conf := &filer_pb.FilerConf{}

	if err := jsonpb.Unmarshal(data, conf); err != nil {
		return err
	}

	return fc.doLoadConf(conf)
}

func (fc *FilerConf) doLoadConf(conf *filer_pb.FilerConf) (err error) {
	for _, location := range conf.Locations {
		if location.LocationPrefix == "" {
			// The trie panics on an empty key. Every filer and mount reads this
			// file, so a rule somebody left the prefix out of would end them all.
			glog.Errorf("%s: skip a rule without a locationPrefix: %v", FilerConfName, location)
			continue
		}
		if conf.Version < 1 && location.Worm != nil && !*location.Worm {
			location.Worm = nil
		}
		if conf.Version < 2 && location.Fsync != nil && !*location.Fsync {
			location.Fsync = nil
		}
		err = fc.SetLocationConf(location)
		if err != nil {
			// this is not recoverable
			return nil
		}
	}
	return nil
}

func (fc *FilerConf) GetLocationConf(locationPrefix string) (locConf *filer_pb.FilerConf_PathConf, found bool) {
	return fc.Snapshot().trie.Get([]byte(locationPrefix))
}

func (fc *FilerConf) SetLocationConf(locConf *filer_pb.FilerConf_PathConf) (err error) {
	err = fc.Snapshot().trie.Put([]byte(locConf.LocationPrefix), locConf)
	if err != nil {
		glog.Errorf("put location prefix: %v", err)
	}
	return
}

func (fc *FilerConf) AddLocationConf(locConf *filer_pb.FilerConf_PathConf) (err error) {
	rules := fc.Snapshot()
	existingConf, found := rules.trie.Get([]byte(locConf.LocationPrefix))
	if found {
		mergePathConf(existingConf, locConf)
		locConf = existingConf
	}
	err = rules.trie.Put([]byte(locConf.LocationPrefix), locConf)
	if err != nil {
		glog.Errorf("put location prefix: %v", err)
	}
	return
}

func (fc *FilerConf) DeleteLocationConf(locationPrefix string) {
	rules := ptrie.New[*filer_pb.FilerConf_PathConf]()
	fc.Snapshot().trie.Walk(func(key []byte, value *filer_pb.FilerConf_PathConf) bool {
		if string(key) == locationPrefix {
			return true
		}
		key = bytes.Clone(key)
		_ = rules.Put(key, value)
		return true
	})
	// Replace only the trie here, not the one held by a shallow copy.
	fc.rules = newStorageRules(rules)
}

// ReadFilerConfFromClient reads filer.conf through filerClient, streaming it
// from its chunks when it is not stored inline. A missing file is an empty conf.
func ReadFilerConfFromClient(ctx context.Context, filerClient filer_pb.FilerClient, lookup wdclient.HasLookupFileIdFunction) (*FilerConf, error) {
	fc := NewFilerConf()
	confPath := util.NewFullPath(DirectoryEtcSeaweedFS, FilerConfName)
	entry, _, _, err := filer_pb.GetEntry(ctx, filerClient, confPath)
	if errors.Is(err, filer_pb.ErrNotFound) || err == nil && entry == nil {
		return fc, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", confPath, err)
	}
	content := entry.Content
	if len(content) == 0 && len(entry.GetChunks()) > 0 {
		var buf bytes.Buffer
		if err := StreamContent(lookup, &buf, entry.GetChunks(), 0, int64(FileSize(entry))); err != nil {
			return nil, fmt.Errorf("read %s: %w", confPath, err)
		}
		content = buf.Bytes()
	}
	if len(content) > 0 {
		if err := fc.LoadFromBytes(content); err != nil {
			return nil, fmt.Errorf("parse %s: %w", confPath, err)
		}
	}
	return fc, nil
}

// WormEnforced reports whether a WORM rule still protects the entry at path
// that became write-once at enforcedAtTsNs.
func (fc *FilerConf) WormEnforced(path string, enforcedAtTsNs int64) bool {
	if enforcedAtTsNs == 0 {
		return false
	}
	return fc.Snapshot().WormEnforced(path, enforcedAtTsNs)
}

func (rules StorageRules) WormEnforced(path string, enforcedAtTsNs int64) bool {
	if enforcedAtTsNs == 0 {
		return false
	}
	rule := rules.MatchStorageRule(path)
	if !rule.GetWorm() {
		return false
	}
	if rule.WormRetentionTimeSeconds == 0 {
		return true
	}
	return time.Since(time.Unix(0, enforcedAtTsNs)).Seconds() < float64(rule.WormRetentionTimeSeconds)
}

// WormFrom returns the length from which on a parent of path, or path, can be
// under a WORM rule, and false if none is.
func (rules StorageRules) WormFrom(path string) (length int, found bool) {
	rules.trie.MatchPrefix([]byte(path), func(_ []byte, rule *filer_pb.FilerConf_PathConf) bool {
		if n := len(rule.LocationPrefix); rule.GetWorm() && (!found || n < length) {
			length, found = n, true
		}
		return true
	})
	return length, found
}

// IntersectsWorm reports whether a WORM rule covers dir or anything below it.
func (fc *FilerConf) IntersectsWorm(dir string) bool {
	return fc.Snapshot().IntersectsWorm(dir)
}

func (rules StorageRules) IntersectsWorm(dir string) bool {
	prefix := strings.TrimRight(dir, "/") + "/"
	if rules.MatchStorageRule(prefix).GetWorm() {
		return true
	}
	for _, rule := range rules.toProto().Locations {
		if rule.GetWorm() && strings.HasPrefix(rule.LocationPrefix, prefix) {
			return true
		}
	}
	return false
}

// emptyPathConf is a singleton for paths with no matching rules
// Callers must NOT mutate the returned value
var emptyPathConf = &filer_pb.FilerConf_PathConf{}

func (fc *FilerConf) MatchStorageRule(path string) *filer_pb.FilerConf_PathConf {
	return fc.Snapshot().MatchStorageRule(path)
}

func (rules StorageRules) MatchStorageRule(path string) (pathConf *filer_pb.FilerConf_PathConf) {
	// Convert once to avoid allocation in multi-match case
	pathBytes := []byte(path)

	// Fast path: check if any rules match before allocating
	// This avoids allocation for paths with no configured rules (common case)
	var firstMatch *filer_pb.FilerConf_PathConf
	matchCount := 0

	rules.trie.MatchPrefix(pathBytes, func(key []byte, value *filer_pb.FilerConf_PathConf) bool {
		matchCount++
		if matchCount == 1 {
			firstMatch = value
			return true // continue to check for more matches
		}
		// Stop after 2 matches - we only need to know if there are multiple
		return false
	})

	// No rules match - return singleton (callers must NOT mutate)
	if matchCount == 0 {
		return emptyPathConf
	}

	// Single rule matches - return directly (callers must NOT mutate)
	if matchCount == 1 {
		return firstMatch
	}

	// Multiple rules match - need to merge (allocate new)
	pathConf = &filer_pb.FilerConf_PathConf{}
	rules.trie.MatchPrefix(pathBytes, func(key []byte, value *filer_pb.FilerConf_PathConf) bool {
		mergePathConf(pathConf, value)
		return true
	})
	return pathConf
}

// ClonePathConf creates a mutable copy of an existing PathConf.
// Use this when you need to modify a config (e.g., before calling SetLocationConf).
//
// IMPORTANT: Keep in sync with filer_pb.FilerConf_PathConf fields.
// When adding new fields to the protobuf, update this function accordingly.
func ClonePathConf(src *filer_pb.FilerConf_PathConf) *filer_pb.FilerConf_PathConf {
	if src == nil {
		return &filer_pb.FilerConf_PathConf{}
	}
	var filerCopies *uint32
	if src.FilerCopies != nil {
		filerCopies = proto.Uint32(*src.FilerCopies)
	}
	var fsync, worm *bool
	if src.Fsync != nil {
		fsync = proto.Bool(*src.Fsync)
	}
	if src.Worm != nil {
		worm = proto.Bool(*src.Worm)
	}
	return &filer_pb.FilerConf_PathConf{
		LocationPrefix:           src.LocationPrefix,
		Collection:               src.Collection,
		Replication:              src.Replication,
		Ttl:                      src.Ttl,
		DiskType:                 src.DiskType,
		Fsync:                    fsync,
		VolumeGrowthCount:        src.VolumeGrowthCount,
		ReadOnly:                 src.ReadOnly,
		MaxFileNameLength:        src.MaxFileNameLength,
		DataCenter:               src.DataCenter,
		Rack:                     src.Rack,
		DataNode:                 src.DataNode,
		DisableChunkDeletion:     src.DisableChunkDeletion,
		Worm:                     worm,
		WormGracePeriodSeconds:   src.WormGracePeriodSeconds,
		WormRetentionTimeSeconds: src.WormRetentionTimeSeconds,
		FilerCopies:              filerCopies,
		ReadOnlyLocked:           src.ReadOnlyLocked,
	}
}

// ApplyBucketQuotaReadOnly sets read-only when usedSize exceeds quota and clears it
// once back under, reporting whether the flag changed. Without a quota, or with a lock
// that an operator has set, nothing changes.
func (fc *FilerConf) ApplyBucketQuotaReadOnly(locationPrefix string, usedSize, quota float64) (readOnly, changed bool) {
	rule := fc.MatchStorageRule(locationPrefix)
	if quota <= 0 || rule.ReadOnlyLocked {
		return rule.ReadOnly, false
	}

	locConf := ClonePathConf(rule)
	locConf.LocationPrefix = locationPrefix
	wasReadOnly := locConf.ReadOnly

	if wasReadOnly {
		if usedSize < quota {
			locConf.ReadOnly = false
		}
	} else {
		if usedSize > quota {
			locConf.ReadOnly = true
		}
	}

	if locConf.ReadOnly == wasReadOnly {
		return wasReadOnly, false
	}
	fc.SetLocationConf(locConf)
	return locConf.ReadOnly, true
}

// ReadOnlyOnlyAt reports whether the rule at locationPrefix is the only one that
// makes path read-only.
func (rules StorageRules) ReadOnlyOnlyAt(path, locationPrefix string) (only bool) {
	rules.trie.MatchPrefix([]byte(path), func(_ []byte, rule *filer_pb.FilerConf_PathConf) bool {
		if !rule.ReadOnly {
			return true
		}
		only = rule.LocationPrefix == locationPrefix
		return only
	})
	return only
}

// ClearReadOnly clears the read-only flag on the rule at exactly locationPrefix,
// reporting whether the flag was set. This is the explicit unlock for a flag that
// ApplyBucketQuotaReadOnly can no longer clear once the quota is gone, and not for
// a lock that an operator has set.
func (fc *FilerConf) ClearReadOnly(locationPrefix string) (changed bool) {
	locConf, found := fc.GetLocationConf(locationPrefix)
	if !found || !locConf.ReadOnly || locConf.ReadOnlyLocked {
		return false
	}
	locConf.ReadOnly = false
	fc.SetLocationConf(locConf)
	return true
}

// ClearBucketReadOnly lifts the read-only flag that quota enforcement may have
// left on the bucket's path rule, saving the updated configuration back to the
// filer. It reports whether anything was cleared.
func ClearBucketReadOnly(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketsPath, bucketName string) (changed bool, err error) {
	err = UpdateFilerConf(ctx, client, nil, func(fc *FilerConf) (bool, error) {
		// join the rule key exactly as s3.bucket.quota.enforce writes it, so the
		// exact-match lookup finds the rule even for a non-canonical bucketsPath
		changed = fc.ClearReadOnly(bucketsPath + "/" + bucketName + "/")
		return changed, nil
	})
	return changed && err == nil, err
}

// ClearReadOnlyWithoutQuota lifts the read-only flag that quota enforcement has
// just saved from the buckets that have no quota any more, and returns those.
// Whoever removed the quota meanwhile looked for the flag before it was there,
// and enforcement leaves a bucket without a quota alone, so it would stay.
func ClearReadOnlyWithoutQuota(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketsPath string, bucketNames []string) (cleared []string, err error) {
	var errs []error
	for _, bucketName := range bucketNames {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: bucketsPath, Name: bucketName})
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			errs = append(errs, fmt.Errorf("read the quota of bucket %s: %w", bucketName, err))
			continue
		}
		if err == nil && resp.Entry.Quota > 0 {
			continue
		}
		changed, err := ClearBucketReadOnly(ctx, client, bucketsPath, bucketName)
		if err != nil {
			errs = append(errs, fmt.Errorf("unlock bucket %s, whose quota was removed: %w", bucketName, err))
			continue
		}
		if changed {
			cleared = append(cleared, bucketName)
		}
	}
	return cleared, errors.Join(errs...)
}

// filerConfSaveAttempts bounds how often a change of filer.conf starts over.
const filerConfSaveAttempts = 30

// UpdateFilerConf applies update to filer.conf and saves it if update reports a
// change. When somebody else saved or deleted the file in between, it starts
// over from what is there now instead of overwriting it. A file held only in
// chunks is read through masterClient, and refused if that is nil.
func UpdateFilerConf(ctx context.Context, client filer_pb.SeaweedFilerClient, masterClient *wdclient.MasterClient, update func(fc *FilerConf) (changed bool, err error)) error {
	for attempt := 1; ; attempt++ {
		snap, err := readFilerConfSnapshot(ctx, client, masterClient)
		if err != nil {
			return err
		}
		if changed, err := update(snap.fc); err != nil || !changed {
			return err
		}
		err = saveFilerConfConditionally(ctx, client, snap)
		code := status.Code(err)
		if !errors.Is(err, filer_pb.ErrPreconditionFailed) && code != codes.FailedPrecondition && code != codes.NotFound {
			return err
		}
		if attempt == filerConfSaveAttempts {
			return fmt.Errorf("gave up after %d attempts, the file keeps changing or the filers hold different copies of it: %w", attempt, err)
		}
		// A conflict means that another save landed. A filer with its own store
		// may still have to receive that save, so wait a little longer each time.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 10 * time.Millisecond):
		}
	}
}

// filerConfSnapshot is a read of filer.conf plus enough of the entry (or its
// absence) to make a follow-up write conditional via
// saveFilerConfConditionally, instead of blindly overwriting whatever is
// there by the time the write happens.
type filerConfSnapshot struct {
	fc    *FilerConf
	entry *filer_pb.Entry // nil if filer.conf did not exist at read time
}

// readFilerConfSnapshot reads filer.conf. One held only in chunks is read
// through masterClient; without that it is refused with ErrDataInChunks, for a
// caller would save its change over rules it has not seen.
func readFilerConfSnapshot(ctx context.Context, client filer_pb.SeaweedFilerClient, masterClient *wdclient.MasterClient) (*filerConfSnapshot, error) {
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
		Directory: DirectoryEtcSeaweedFS,
		Name:      FilerConfName,
	})
	fc := NewFilerConf()
	if errors.Is(err, filer_pb.ErrNotFound) {
		return &filerConfSnapshot{fc: fc}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s/%s: %w", DirectoryEtcSeaweedFS, FilerConfName, err)
	}
	content := resp.Entry.Content
	if err = checkDataInsideFiler(resp.Entry); err != nil {
		var buf bytes.Buffer
		if masterClient != nil {
			var streamFn DoStreamContent
			if streamFn, err = PrepareStreamContentWithThrottler(ctx, masterClient, JwtForVolumeServer, resp.Entry.GetChunks(), 0, int64(FileSize(resp.Entry)), 0); err == nil {
				err = streamFn(&buf)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("read %s/%s: %w", DirectoryEtcSeaweedFS, FilerConfName, err)
		}
		content = buf.Bytes()
	}
	if len(content) > 0 {
		if err := fc.LoadFromBytes(content); err != nil {
			return nil, fmt.Errorf("parse %s/%s: %v", DirectoryEtcSeaweedFS, FilerConfName, err)
		}
	}
	return &filerConfSnapshot{fc: fc, entry: resp.Entry}, nil
}

// saveFilerConfConditionally writes snap.fc back to filer.conf, conditioned
// on nothing having created or modified the file since snap was read. The
// filer evaluates the condition under its per-path lock, so a racing writer
// fails the precondition instead of silently losing its change.
//
// The condition is an exact content check: IF_ETAG_MATCH against the ETag the
// filer itself names the entry by, which mtime's one-second resolution cannot
// match. That ETag is there without a stamped MD5 too, as for a filer.conf a
// mount wrote in chunks.
func saveFilerConfConditionally(ctx context.Context, client filer_pb.SeaweedFilerClient, snap *filerConfSnapshot) error {
	var buf bytes.Buffer
	if err := snap.fc.ToText(&buf); err != nil {
		return err
	}
	content := buf.Bytes()
	contentMd5 := util.Md5(content)

	if snap.entry == nil {
		err := filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: DirectoryEtcSeaweedFS,
			Entry: &filer_pb.Entry{
				Name:        FilerConfName,
				IsDirectory: false,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    time.Now().Unix(),
					Crtime:   time.Now().Unix(),
					FileMode: uint32(0644),
					FileSize: uint64(len(content)),
					Md5:      contentMd5,
				},
				Content: content,
			},
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS},
			}},
		})
		if err != nil {
			return fmt.Errorf("create %s/%s: %w", DirectoryEtcSeaweedFS, FilerConfName, err)
		}
		return nil
	}

	entry := snap.entry
	// The filer compares the S3 ETag ahead of the MD5, and a mount or SFTP leaves
	// one when it resizes the file without writing it (ResetResizedDigest).
	etag := string(entry.Extended[s3_constants.ExtETagKey])
	if etag == "" {
		etag = ETag(entry)
	}
	condition := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{etag}},
	}}

	if !SetInlineContent(entry, content, contentMd5) {
		return nil
	}
	err := filer_pb.UpdateEntry(ctx, client, &filer_pb.UpdateEntryRequest{
		Directory: DirectoryEtcSeaweedFS,
		Entry:     entry,
		Condition: condition,
	})
	if err != nil {
		return fmt.Errorf("update %s/%s: %w", DirectoryEtcSeaweedFS, FilerConfName, err)
	}
	return nil
}

// ClearBucketLifecycleDayTTLs removes any day-TTL filer.conf rules a legacy
// PutBucketLifecycleConfiguration handler installed under the bucket's path.
// Per-write TTL is now driven by the LifecycleTTLResolver built off the
// stored lifecycle XML, so a lingering day-TTL rule would double-stamp
// expiration (volume server expires under the old rule) or contradict a
// newly saved XML. A filer.conf held only in chunks is left alone.
func ClearBucketLifecycleDayTTLs(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketsPath, bucketName, collection string) error {
	bucketPrefix := fmt.Sprintf("%s/%s/", bucketsPath, bucketName)
	err := UpdateFilerConf(ctx, client, nil, func(fc *FilerConf) (changed bool, err error) {
		for prefix, ttl := range fc.GetCollectionTtls(collection) {
			if !strings.HasPrefix(prefix, bucketPrefix) || !strings.HasSuffix(ttl, "d") {
				continue
			}
			locConf, found := fc.GetLocationConf(prefix)
			if !found {
				continue
			}
			// Logged either way: this is a one-way migration, and the prefix and
			// TTL are all an operator needs to put a rule back by hand.
			if isLifecycleOwnedPathConf(locConf) {
				glog.V(0).Infof("lifecycle migration: dropping legacy day-TTL rule %s ttl=%s", prefix, ttl)
				fc.DeleteLocationConf(prefix)
			} else {
				glog.V(0).Infof("lifecycle migration: clearing legacy day-TTL %s on operator rule %s", ttl, prefix)
				updated := ClonePathConf(locConf)
				updated.Ttl = ""
				if err := fc.SetLocationConf(updated); err != nil {
					return false, err
				}
			}
			changed = true
		}
		return changed, nil
	})
	if errors.Is(err, ErrDataInChunks) {
		return nil
	}
	return err
}

// isLifecycleOwnedPathConf reports whether a rule looks like one the removed
// PutBucketLifecycleConfiguration add path created, which set only the
// routing and TTL fields. That path merged onto whatever already sat at the
// prefix, so anything else here - a disk type, WORM settings, a read-only
// flag, a placement pin - is an operator's, and deleting the whole rule to
// retire its TTL would take their configuration with it.
func isLifecycleOwnedPathConf(c *filer_pb.FilerConf_PathConf) bool {
	return c.GetDiskType() == "" && c.Fsync == nil && c.FilerCopies == nil && !c.GetReadOnly() &&
		c.GetDataCenter() == "" && c.GetRack() == "" && c.GetDataNode() == "" &&
		c.GetMaxFileNameLength() == 0 && !c.GetDisableChunkDeletion() &&
		c.Worm == nil && c.GetWormGracePeriodSeconds() == 0 && c.GetWormRetentionTimeSeconds() == 0
}

func (fc *FilerConf) GetCollectionTtls(collection string) (ttls map[string]string) {
	ttls = make(map[string]string)
	fc.Snapshot().trie.Walk(func(key []byte, value *filer_pb.FilerConf_PathConf) bool {
		if value.Collection == collection {
			ttls[value.LocationPrefix] = value.GetTtl()
		}
		return true
	})
	return ttls
}

// merge if values in b is not empty, merge them into a
func mergePathConf(a, b *filer_pb.FilerConf_PathConf) {
	a.Collection = util.Nvl(b.Collection, a.Collection)
	a.Replication = util.Nvl(b.Replication, a.Replication)
	a.Ttl = util.Nvl(b.Ttl, a.Ttl)
	a.DiskType = util.Nvl(b.DiskType, a.DiskType)
	// fsync and worm merge on presence, so a nested rule can turn them off.
	// readOnly and disableChunkDeletion stay OR'ed on purpose: a nested rule
	// must not be able to lift a lock the bucket set.
	if b.Fsync != nil {
		a.Fsync = proto.Bool(*b.Fsync)
	}
	if b.FilerCopies != nil {
		a.FilerCopies = proto.Uint32(*b.FilerCopies)
	}
	if b.VolumeGrowthCount > 0 {
		a.VolumeGrowthCount = b.VolumeGrowthCount
	}
	a.ReadOnly = b.ReadOnly || a.ReadOnly
	a.ReadOnlyLocked = b.ReadOnlyLocked || a.ReadOnlyLocked
	if b.MaxFileNameLength > 0 {
		a.MaxFileNameLength = b.MaxFileNameLength
	}
	a.DataCenter = util.Nvl(b.DataCenter, a.DataCenter)
	a.Rack = util.Nvl(b.Rack, a.Rack)
	a.DataNode = util.Nvl(b.DataNode, a.DataNode)
	a.DisableChunkDeletion = b.DisableChunkDeletion || a.DisableChunkDeletion
	if b.Worm != nil {
		// copy the value: a is often a scratch conf while b is a live trie entry
		a.Worm = proto.Bool(*b.Worm)
	}
	if b.WormRetentionTimeSeconds > 0 {
		a.WormRetentionTimeSeconds = b.WormRetentionTimeSeconds
	}
	if b.WormGracePeriodSeconds > 0 {
		a.WormGracePeriodSeconds = b.WormGracePeriodSeconds
	}
}

func (fc *FilerConf) ToProto() *filer_pb.FilerConf {
	return fc.Snapshot().toProto()
}

func (rules StorageRules) toProto() *filer_pb.FilerConf {
	m := &filer_pb.FilerConf{Version: FilerConfVersion}
	rules.trie.Walk(func(key []byte, value *filer_pb.FilerConf_PathConf) bool {
		m.Locations = append(m.Locations, value)
		return true
	})
	return m
}

// ToText writes only the fields that are set: earlier versions refuse the whole
// file for one field that they do not know.
func (fc *FilerConf) ToText(writer io.Writer) error {
	text, err := jsonpb.MarshalOptions{Indent: "  "}.Marshal(fc.ToProto())
	if err != nil {
		return fmt.Errorf("marshal %s: %w", FilerConfName, err)
	}
	_, err = writer.Write(text)
	return err
}
