package dailyrun

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/bootstrap"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/router"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// listPageSize is the page size for paginated directory listings. The
// filer caps SeaweedList(..., limit=0) at DirListingLimit (1000 by
// default) per call, so a single-page list would silently truncate
// large directories. Atomic so tests can shrink it without racing.
var listPageSize atomic.Uint32

func init() { listPageSize.Store(1024) }

// FilerListFunc returns a bootstrap.ListFunc that streams entries
// under <bucketsPath>/<bucket>. Versioned siblings are expanded with
// IsLatest / NumVersions / NoncurrentIndex / SuccessorModTime so the
// walker's NoncurrentDays evaluation has the same per-version state
// the streaming bootstrap injects via reader.Event.BootstrapVersion.
// MPU init records at .uploads/<id> with ExtMultipartObjectKey set
// are emitted whole with IsMPUInit=true and DestKey carrying the
// user's intended path.
//
// view supplies per-bucket state: a bucket that never had versioning
// enabled skips the .versions/ pre-pass entirely, and directories no
// active rule prefix can reach are pruned rather than listed. A nil
// view assumes the worst (versioned, unpruned), preserving the
// two-pass behavior.
//
// start and Entry.Resume are walk positions: one "<pass>:<name>" frame
// per directory level, joined by "/", naming the last finished entry.
// They follow the traversal, which is not name order: at every level
// pass 1 (.versions groups) precedes pass 2, and a directory's children
// come before a sibling file such as "dir.txt". A version group is one
// unit, so a resume repeats it until all of its versions finished.
func FilerListFunc(client filer_pb.SeaweedFilerClient, bucketsPath string, view *engine.Snapshot) bootstrap.ListFunc {
	return func(ctx context.Context, bucket, start string, cb func(*bootstrap.Entry) error) error {
		if client == nil {
			return fmt.Errorf("FilerListFunc: nil client")
		}
		root := strings.TrimSuffix(bucketsPath, "/") + "/" + bucket
		versioned := view == nil || view.BucketVersioned(bucket)
		var prefixes []string
		if view != nil {
			prefixes = view.BucketPrefixes(bucket)
			if len(prefixes) == 0 {
				return nil // no active rule can match anything in this bucket
			}
		}
		at, err := parseWalkPosition(start)
		if err != nil {
			glog.Warningf("lifecycle walk %s: %v; walking the whole bucket", bucket, err)
		}
		return walkBucketTree(ctx, client, root, root, "", at, versioned, prefixes, cb)
	}
}

const (
	passVersions byte = '1'
	passEntries  byte = '2'
)

type walkFrame struct {
	pass byte
	name string
}

func walkPosition(parent string, pass byte, name string) string {
	frame := string(pass) + ":" + name
	if parent == "" {
		return frame
	}
	return parent + "/" + frame
}

func parseWalkPosition(pos string) ([]walkFrame, error) {
	if pos == "" {
		return nil, nil
	}
	parts := strings.Split(pos, "/")
	frames := make([]walkFrame, len(parts))
	for i, p := range parts {
		if len(p) < 3 || p[1] != ':' || (p[0] != passVersions && p[0] != passEntries) {
			return nil, fmt.Errorf("bad walk position %q", pos)
		}
		frames[i] = walkFrame{pass: p[0], name: p[2:]}
	}
	return frames, nil
}

// walkBucketTree recurses through dir in two passes per level. Pass 1
// expands `.versions/` dirs (populating skipBare with the bare null-
// version keys that pass 2 must suppress) and only runs when the bucket
// is versioned — on a never-versioned bucket it would re-list every
// directory and find nothing. Pass 2 emits regular files and recurses
// into non-special subdirectories.
//
// `.versions/` dirs must be processed before their bare sibling so the
// walk sees whether the bare entry is the null version of the same
// logical object; hence the two passes on versioned buckets.
//
// pos names dir's position; at is what is left of the resume position
// below it.
func walkBucketTree(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, bucketRoot, pos string, at []walkFrame, versioned bool, prefixes []string, cb func(*bootstrap.Entry) error) error {
	skipBare := map[string]bool{}
	var here walkFrame
	var below []walkFrame
	resuming := len(at) > 0
	if resuming {
		here, below = at[0], at[1:]
	}

	// Pass 1: .versions/ dirs only.
	if versioned {
		// From pass 2, only the groups whose bare file is still ahead
		// matter, and they sort after here.name.
		from := ""
		if resuming && here.pass == passEntries {
			from = here.name
		}
		if err := listAll(ctx, client, dir, from, false, func(e *filer_pb.Entry) error {
			if e == nil || e.Attributes == nil {
				return nil
			}
			if !e.IsDirectory || !isVersionsDir(e) {
				return nil
			}
			full := dir + "/" + e.Name
			key := strings.TrimPrefix(full, bucketRoot+"/")
			// The emitted logical key ("foo") is a string-prefix of the
			// dir key ("foo.versions"), so dirInRuleScope is conservative
			// here too.
			if !dirInRuleScope(prefixes, key) {
				return nil
			}
			var inner []walkFrame
			if resuming {
				if here.pass == passEntries || e.Name < here.name || (e.Name == here.name && len(below) == 0) {
					// Finished earlier. Its bare null version still has
					// to stay out of pass 2; for a group that had no
					// versions this defers the bare file to the next walk.
					skipBare[strings.TrimSuffix(key, s3_constants.VersionsFolder)] = true
					return nil
				}
				if e.Name == here.name {
					inner = below
				}
			}
			return expandVersionsDir(ctx, client, bucketRoot, key, e, walkPosition(pos, passVersions, e.Name), inner, skipBare, versioned, prefixes, cb)
		}); err != nil {
			return err
		}
	}

	// Pass 2: everything else.
	from, inclusive := "", false
	if resuming && here.pass == passEntries {
		from, inclusive = here.name, true
	}
	return listAll(ctx, client, dir, from, inclusive, func(e *filer_pb.Entry) error {
		if e == nil || e.Attributes == nil {
			return nil
		}
		var inner []walkFrame
		if resuming && here.pass == passEntries && e.Name == here.name {
			if len(below) == 0 {
				return nil
			}
			inner = below
		}
		entryPos := walkPosition(pos, passEntries, e.Name)
		full := dir + "/" + e.Name
		key := strings.TrimPrefix(full, bucketRoot+"/")
		// Pass 1 handled the version folders. Without versioning a
		// *.versions folder is a user folder like any other.
		if versioned && e.IsDirectory && isVersionsDir(e) {
			return nil
		}
		if versioned && !e.IsDirectory && dir != bucketRoot && strings.HasSuffix(dir, s3_constants.VersionsFolder) && s3lifecycle.VersionIDOfFile(e.Name, e.Extended) != "" {
			return nil // expandVersionsDir lists it
		}
		if e.IsDirectory {
			if isMPUInitDir(key, e) {
				destKey := string(e.Extended[s3_constants.ExtMultipartObjectKey])
				return cb(&bootstrap.Entry{
					Path:      key,
					DestKey:   destKey,
					IsMPUInit: true,
					ModTime:   time.Unix(e.Attributes.Mtime, int64(e.Attributes.MtimeNs)),
					Size:      int64(e.Attributes.FileSize),
					Resume:    entryPos,
				})
			}
			// .uploads is exempt: an AbortMPU rule's prefix applies to
			// DestKey (the user's path), never to ".uploads/<id>".
			if key != s3_constants.MultipartUploadsFolder && !dirInRuleScope(prefixes, key) {
				return nil
			}
			if err := walkBucketTree(ctx, client, full, bucketRoot, entryPos, inner, versioned, prefixes, cb); err != nil {
				return err
			}
			path := key
			switch {
			case router.IsFolderObject(key, e):
				path += "/"
			case !e.IsPrefixObject() || skipBare[key]:
				// a plain directory, or a null version its .versions group listed
				return nil
			}
			// The object comes after what is under it, so that a directory they
			// leave empty goes with it.
			return cb(&bootstrap.Entry{
				Path:       path,
				ModTime:    time.Unix(e.Attributes.Mtime, int64(e.Attributes.MtimeNs)),
				CreateTime: time.Unix(e.Attributes.Crtime, int64(e.Attributes.CrtimeNs)),
				Size:       int64(e.Attributes.FileSize),
				IsLatest:   true,
				Tags:       extractTags(e.Extended),
				Identity:   router.BuildIdentityFromEntry(e),
				Resume:     entryPos,
			})
		}
		if skipBare[key] {
			return nil
		}
		entry := &bootstrap.Entry{
			Path:       key,
			ModTime:    time.Unix(e.Attributes.Mtime, int64(e.Attributes.MtimeNs)),
			CreateTime: time.Unix(e.Attributes.Crtime, int64(e.Attributes.CrtimeNs)),
			Size:       int64(e.Attributes.FileSize),
			IsLatest:   true, // Non-versioned default.
			Tags:       extractTags(e.Extended),
			Identity:   router.BuildIdentityFromEntry(e),
			Resume:     entryPos,
		}
		return cb(entry)
	})
}

// versionItem captures one sibling of a `.versions/` expansion. bareKey
// is the bucket-relative path of the bare null-version entry when the
// item represents it; for real version files it stays empty.
type versionItem struct {
	entry          *filer_pb.Entry
	versionID      string
	bareKey        string
	isExplicitNull bool
}

// expandVersionsDir handles the `.versions/<key>` directory. Lists
// version files, optionally appends the bare null-version sibling,
// sorts newest-first, resolves the latest, and emits one Entry per
// version with the sibling state walkEntry needs to evaluate
// NoncurrentDays / NewerNoncurrent / ExpirationDays correctly.
//
// Ported from scheduler/bootstrap.go's same-named helper; both must
// agree on sort, latest resolution, and successor derivation so the
// streaming and walker paths reach the same verdict for the same
// objects. Phase 5 deletes the scheduler copy.
//
// Only the last version carries the group's position pos, so a walk
// that stops inside the group resumes before it.
func expandVersionsDir(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketRoot, versionsKey string, versionsEntry *filer_pb.Entry, pos string, at []walkFrame, skipBare map[string]bool, versioned bool, prefixes []string, cb func(*bootstrap.Entry) error) error {
	logical := strings.TrimSuffix(versionsKey, s3_constants.VersionsFolder)
	if logical == "" {
		return nil
	}
	versionsDir := bucketRoot + "/" + versionsKey
	var items []versionItem
	otherKeys := false
	if err := listAll(ctx, client, versionsDir, "", false, func(e *filer_pb.Entry) error {
		if e == nil || e.Attributes == nil {
			return nil
		}
		if id := s3lifecycle.VersionIDOfFile(e.Name, e.Extended); id == "" || e.IsDirectory {
			otherKeys = true
		} else if len(e.Extended[s3_constants.ExtVersionIdKey]) > 0 {
			items = append(items, versionItem{entry: e, versionID: id})
		}
		return nil
	}); err != nil {
		return fmt.Errorf("list %s: %w", versionsDir, err)
	}
	if otherKeys {
		// The objects of keys below "<key>.versions/", which are versions of
		// no key. They come first: the versions carry the group's position.
		if err := walkBucketTree(ctx, client, versionsDir, bucketRoot, pos, at, versioned, prefixes, cb); err != nil {
			return err
		}
	}
	if len(items) == 0 {
		return nil
	}
	nullEntry, nullKey, explicit, err := lookupNullVersion(ctx, client, bucketRoot, logical)
	if err != nil {
		return err
	}
	if nullEntry != nil {
		items = append(items, versionItem{
			entry:          nullEntry,
			versionID:      "null",
			bareKey:        nullKey,
			isExplicitNull: explicit,
		})
	}

	// Sort newest-first by mtime, ties broken by version_id (newer wins).
	sort.SliceStable(items, func(i, j int) bool {
		mi := items[i].entry.Attributes.Mtime*int64(1e9) + int64(items[i].entry.Attributes.MtimeNs)
		mj := items[j].entry.Attributes.Mtime*int64(1e9) + int64(items[j].entry.Attributes.MtimeNs)
		if mi != mj {
			return mi > mj
		}
		return s3lifecycle.CompareVersionIds(items[i].versionID, items[j].versionID) < 0
	})

	// Resolve latest: the version the pointer names, or without a pointer an
	// explicit null object. Otherwise, as when the pointer names no version of
	// the key, the newest one. The only "null" a pointer names is a delete marker.
	// As for a GET, the ids tell which is the newest, and for a null one its time. A
	// null delete marker next to the null object is one the object's write replaced.
	latestID := string(versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey])
	if name := string(versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey]); name != "" && !s3_constants.IsValidPathSegment(name) {
		latestID = name // the id beside it is void, and no version has this one
	}
	latestPos, newest, nullMarker, null := -1, -1, -1, -1
	for i, it := range items {
		if latestID == "" && it.versionID == "null" && it.isExplicitNull ||
			latestID != "" && it.versionID == latestID && it.bareKey == "" {
			latestPos = i
			break
		}
		switch {
		case it.bareKey != "":
			null = i
		case it.versionID == "null":
			nullMarker = i
		case newest < 0 || s3lifecycle.CompareVersionIds(it.versionID, items[newest].versionID) < 0:
			newest = i
		}
	}
	if latestPos < 0 {
		mtime := func(i int) int64 { return items[i].entry.Attributes.Mtime }
		latestPos = newest
		if nullMarker >= 0 && (newest < 0 || mtime(nullMarker) > mtime(newest)) {
			latestPos = nullMarker
		}
		if null >= 0 && (latestPos == nullMarker || mtime(null) > mtime(latestPos)) {
			latestPos = null
		}
	}

	for i, it := range items {
		successor := s3lifecycle.SuccessorFromEntryStamp(it.entry)
		if successor.IsZero() && i > 0 {
			prev := items[i-1].entry.Attributes
			successor = time.Unix(prev.Mtime, int64(prev.MtimeNs))
		}
		isLatest := i == latestPos
		entry := &bootstrap.Entry{
			Path:             logical,
			VersionID:        it.versionID,
			ModTime:          time.Unix(it.entry.Attributes.Mtime, int64(it.entry.Attributes.MtimeNs)),
			Size:             int64(it.entry.Attributes.FileSize),
			IsLatest:         isLatest,
			IsDeleteMarker:   string(it.entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true",
			NumVersions:      len(items),
			SuccessorModTime: successor,
			Tags:             extractTags(it.entry.Extended),
			Identity:         router.BuildIdentityFromEntry(it.entry),
		}
		if i == len(items)-1 {
			entry.Resume = pos
		}
		if !isLatest {
			rank := i
			if i > latestPos {
				rank = i - 1
			}
			entry.NoncurrentIndex = &rank
		}
		if err := cb(entry); err != nil {
			return err
		}
		if it.versionID == "null" && skipBare != nil {
			skipBare[it.bareKey] = true
		}
	}
	return nil
}

// lookupNullVersion returns the bare-key entry that represents the null
// version of logical, if any. Regular files qualify, and the S3 directory-key
// marker for a logical key that ends in a slash. explicit is true when the entry carries
// ExtVersionIdKey == "null" — the marker the suspended-versioning
// write path applies; only an explicit-null bare can outrank a missing
// `.versions/` pointer per the latest-resolution rules above.
func lookupNullVersion(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketRoot, logical string) (*filer_pb.Entry, string, bool, error) {
	parent, name := util.NewFullPath(bucketRoot, logical).DirAndName()
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
		Directory: parent,
		Name:      name,
	})
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, "", false, fmt.Errorf("look up null version of %s/%s: %w", bucketRoot, logical, err)
	}
	if err != nil || resp == nil || resp.Entry == nil {
		return nil, "", false, nil
	}
	e := resp.Entry
	if e.IsDirectory && !e.IsDirectoryKeyObject() {
		return nil, "", false, nil
	}
	if router.IsFolderObject(strings.TrimSuffix(logical, "/"), e) != strings.HasSuffix(logical, "/") {
		// The keys "dir" and "dir/" share the entry, which holds the other one.
		return nil, "", false, nil
	}
	explicit := false
	if id, hasID := e.Extended[s3_constants.ExtVersionIdKey]; hasID && string(id) == "null" {
		explicit = true
	}
	return e, strings.TrimPrefix(parent+"/"+name, bucketRoot+"/"), explicit, nil
}

// listAll issues paginated SeaweedList calls until exhausted. Ported
// from scheduler/bootstrap.go's same-named helper; Phase 5 deletes
// the scheduler copy when the streaming path is removed.
func listAll(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, startFrom string, inclusive bool, fn func(*filer_pb.Entry) error) error {
	pageSize := listPageSize.Load()
	for {
		var pageCount uint32
		var lastName string
		if err := filer_pb.SeaweedList(ctx, client, dir, "", func(e *filer_pb.Entry, _ bool) error {
			pageCount++
			if e != nil {
				lastName = e.Name
			}
			return fn(e)
		}, startFrom, inclusive, pageSize); err != nil {
			return err
		}
		if pageCount < pageSize {
			return nil
		}
		startFrom, inclusive = lastName, false
	}
}

// dirInRuleScope reports whether any active rule prefix could match an
// object under dir key. Objects under dir/ carry keys starting "dir/",
// so a prefix p can match iff p is a prefix of "dir/" or "dir/" is a
// prefix of p. An empty prefixes list means "no constraint" (nil view).
func dirInRuleScope(prefixes []string, key string) bool {
	if len(prefixes) == 0 {
		return true
	}
	for _, p := range prefixes {
		if p == "" || strings.HasPrefix(key+"/", p) || strings.HasPrefix(p, key+"/") {
			return true
		}
	}
	return false
}

func isVersionsDir(entry *filer_pb.Entry) bool {
	return entry.IsDirectory && strings.HasSuffix(entry.Name, s3_constants.VersionsFolder)
}

// isMPUInitDir mirrors router.mpuInitInfo: a directory at
// .uploads/<id> carrying the destination key in Extended is the MPU
// init record. Verified shape + presence of ExtMultipartObjectKey;
// directories at .uploads/<id> without the key are mid-write before
// metadata landed and stay out of the dispatch path.
func isMPUInitDir(key string, entry *filer_pb.Entry) bool {
	uploadsPrefix := s3_constants.MultipartUploadsFolder + "/"
	if !strings.HasPrefix(key, uploadsPrefix) {
		return false
	}
	rest := key[len(uploadsPrefix):]
	if rest == "" || strings.ContainsRune(rest, '/') {
		return false
	}
	v, ok := entry.Extended[s3_constants.ExtMultipartObjectKey]
	return ok && len(v) > 0
}

func extractTags(ext map[string][]byte) map[string]string {
	if len(ext) == 0 {
		return nil
	}
	prefix := s3_constants.AmzObjectTagging + "-"
	var tags map[string]string
	for k, v := range ext {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if tags == nil {
			tags = make(map[string]string)
		}
		tags[k[len(prefix):]] = string(v)
	}
	return tags
}
