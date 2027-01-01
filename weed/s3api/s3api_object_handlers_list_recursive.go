package s3api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recursiveListWindow is how many entries one ListEntriesRecursive call asks
// for; directories count against it as well as keys.
const recursiveListWindow = 1024

// recursiveListRetry is how long a bucket whose filer declined a recursive
// listing is walked directory by directory before the filer is asked again.
const recursiveListRetry = time.Minute

// errRecursiveListFallback ends a recursive listing that met something only
// the directory walk renders, such as the versions of a key.
var errRecursiveListFallback = errors.New("listing needs the directory walk")

// listRecursiveFromStore answers a listing without a delimiter from one path
// range of the filer store, in the walk's place. ok is false when the filer
// declined or the bucket holds what only the walk renders; the page is then
// left to the walk.
func (s3a *S3ApiServer) listRecursiveFromStore(ctx context.Context, client filer_pb.SeaweedFilerClient, req listObjectsRequest) (response ListBucketResult, ok bool, err error) {
	if time.Now().UnixNano() < s3a.recursiveListNotUntil.Load() {
		return response, false, nil
	}
	if until, found := s3a.recursiveListDeclined.Load(req.bucket); found && time.Now().Before(until.(time.Time)) {
		return response, false, nil
	}
	prefix := strings.TrimLeft(req.prefix, "/")
	marker := strings.TrimLeft(req.marker, "/")
	// Each place in them where a folder's name can end is looked up below; the walk
	// does so only in folders that exist.
	if len(prefix) > s3_constants.MaxS3ObjectKeyLength || len(marker) > s3_constants.MaxS3ObjectKeyLength {
		return response, false, nil
	}
	// the lookups below join prefix and marker into filer paths
	if strings.Contains(prefix, "//") || req.requestMarker != req.marker ||
		util.FullPath(prefix).HasDotSegment() || util.FullPath(marker).HasDotSegment() {
		return response, false, nil
	}
	if markerSortsBeforePrefix(prefix, marker) {
		marker = ""
	}
	bucketDir := s3a.bucketDir(req.bucket)
	bucketPrefix := bucketDir + "/"

	// The rows of the folders that the range starts inside of are not in it.
	for _, dirKey := range versionsFoldersOf(prefix, marker) {
		dir, name := toDirAndName(dirKey)
		parent := strings.TrimSuffix(bucketPrefix+dir, "/")
		resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: parent, Name: name, SkipRemoteFetch: true})
		if errors.Is(lookupErr, filer_pb.ErrNotFound) {
			continue
		}
		if lookupErr != nil {
			return response, false, fmt.Errorf("lookup %s/%s: %w", parent, name, lookupErr)
		}
		if isHistoryFolder(resp.Entry, true) {
			return response, false, nil
		}
	}

	page := &recursiveListPage{s3a: s3a, req: req, bucketPrefix: bucketPrefix, maxKeys: int(req.maxKeys)}
	// A key "<dir>/" sorts after its directory's path, so the directory
	// objects whose key is in range but whose row is not are looked up.
	for _, dirKey := range directoryKeysBefore(prefix, marker) {
		dir, name := toDirAndName(strings.TrimSuffix(dirKey, "/"))
		parent := bucketDir
		if dir != "" {
			parent = bucketDir + "/" + dir
		}
		resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: parent, Name: name, SkipRemoteFetch: true})
		if errors.Is(lookupErr, filer_pb.ErrNotFound) {
			continue
		}
		if lookupErr != nil {
			return response, false, fmt.Errorf("lookup %s/%s: %w", parent, name, lookupErr)
		}
		// a prefix object's key is the bare name, outside the range here
		if entry := resp.Entry; entry.IsDirectory && !entry.IsPrefixObject() {
			if err = page.add(parent, entry); errors.Is(err, errRecursiveListFallback) {
				return response, false, nil
			}
		}
	}

	startFrom := ""
	if marker != "" {
		startFrom = bucketPrefix + marker
	}
	// Upload parts live under the bucket's .uploads folder, which the walk
	// skips as one entry. Every path under it sorts before ".uploads0", so the
	// range read resumes there, and the one key named ".uploads0" is looked up.
	uploadsDir := bucketPrefix + s3_constants.MultipartUploadsFolder
	pastUploads := s3_constants.MultipartUploadsFolder + "0"
	for !page.done() {
		listCtx, cancel := context.WithCancel(ctx)
		stream, listErr := client.ListEntriesRecursive(listCtx, &filer_pb.ListEntriesRecursiveRequest{
			Directory: bucketDir, Prefix: prefix, StartFrom: startFrom, Limit: recursiveListWindow, ChunksAsEtag: true,
		})
		received, inUploads := 0, false
		for listErr == nil && !page.done() {
			var resp *filer_pb.ListEntriesRecursiveResponse
			if resp, listErr = stream.Recv(); listErr != nil {
				break
			}
			received++
			startFrom = resp.Directory + "/" + resp.Entry.Name
			if inUploads = resp.Directory == uploadsDir || strings.HasPrefix(resp.Directory, uploadsDir+"/"); inUploads {
				break
			}
			listErr = page.add(resp.Directory, resp.Entry)
		}
		cancel()
		if inUploads {
			startFrom = bucketPrefix + pastUploads
			if !strings.HasPrefix(pastUploads, prefix) {
				continue
			}
			resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: bucketDir, Name: pastUploads})
			if errors.Is(lookupErr, filer_pb.ErrNotFound) {
				continue
			}
			if lookupErr != nil {
				return response, false, fmt.Errorf("lookup %s/%s: %w", bucketDir, pastUploads, lookupErr)
			}
			listErr = page.add(bucketDir, resp.Entry)
		}
		switch {
		case errors.Is(listErr, errRecursiveListFallback):
			return response, false, nil
		case filer_pb.IsRecursiveListingNever(listErr):
			// the filer's store can list nothing recursively, whatever the
			// bucket: one ask per retry period for all of them, not one each.
			// Not for good: the next filer this gateway reaches may differ.
			s3a.recursiveListNotUntil.Store(time.Now().Add(recursiveListRetry).UnixNano())
			return response, false, nil
		case status.Code(listErr) == codes.Unimplemented, status.Code(listErr) == codes.PermissionDenied:
			s3a.recursiveListDeclined.Store(req.bucket, time.Now().Add(recursiveListRetry))
			return response, false, nil
		case listErr != nil && listErr != io.EOF:
			return response, false, fmt.Errorf("list %s recursively: %w", bucketDir, listErr)
		}
		if listErr == io.EOF && received < recursiveListWindow {
			break
		}
	}

	response = page.result()
	return response, true, nil
}

// directoryKeysBefore returns the "<dir>/" keys under prefix and past marker
// whose directory row sorts at or before the range the listing reads: the
// directory the prefix names, and those the marker ends inside of.
func directoryKeysBefore(prefix, marker string) []string {
	var keys []string
	if strings.HasSuffix(prefix, "/") && prefix > marker {
		keys = append(keys, prefix)
	}
	for i := 1; i <= len(marker); i++ {
		if marker[i-1] != '/' && (i == len(marker) || marker[i] < '/') {
			if key := marker[:i] + "/"; strings.HasPrefix(key, prefix) && key != prefix {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

// versionsFoldersOf returns the folders above prefix and above marker that have the
// name of one with the versions of a key.
func versionsFoldersOf(prefix, marker string) (folders []string) {
	for _, key := range []string{prefix, marker} {
		for i := range len(key) {
			if key[i] == '/' && strings.HasSuffix(key[:i], s3_constants.VersionsFolder) && !slices.Contains(folders, key[:i]) {
				folders = append(folders, key[:i])
			}
		}
	}
	return folders
}

// recursiveListPage builds one page of keys from entries in path order.
type recursiveListPage struct {
	s3a          *S3ApiServer
	req          listObjectsRequest
	bucketPrefix string
	maxKeys      int

	contents  []ListEntry
	lastKey   string
	truncated bool
	// directory objects waiting for their "<dir>/" key position
	waiting []waitingKey
}

type waitingKey struct {
	key   string
	dir   string
	entry *filer_pb.Entry
}

func (p *recursiveListPage) done() bool { return p.truncated }

// add takes the next entry in path order.
func (p *recursiveListPage) add(dir string, entry *filer_pb.Entry) error {
	key := strings.TrimPrefix(dir+"/"+entry.Name, p.bucketPrefix)
	p.flush(key)
	for _, part := range strings.Split(key, "/")[:strings.Count(key, "/")] {
		if part == s3_constants.MultipartUploadsFolder {
			return nil
		}
	}
	if !entry.IsDirectory {
		p.append(key, dir, entry, false)
		return nil
	}
	switch {
	case entry.Name == s3_constants.MultipartUploadsFolder:
	case isHistoryFolder(entry, true):
		return errRecursiveListFallback
	case entry.IsPrefixObject():
		p.append(key, dir, entry, false)
	case entry.IsDirectoryKeyObject():
		if dirKey := key + "/"; dirKey > strings.TrimLeft(p.req.marker, "/") {
			i := sort.Search(len(p.waiting), func(i int) bool { return p.waiting[i].key >= dirKey })
			p.waiting = append(p.waiting, waitingKey{})
			copy(p.waiting[i+1:], p.waiting[i:])
			p.waiting[i] = waitingKey{key: dirKey, dir: dir, entry: entry}
		}
	}
	return nil
}

// flush lists the waiting directory keys that sort before key; every entry
// after key's row sorts after key too.
func (p *recursiveListPage) flush(key string) {
	for len(p.waiting) > 0 && p.waiting[0].key < key && !p.truncated {
		w := p.waiting[0]
		p.waiting = p.waiting[1:]
		p.append(w.key, w.dir, w.entry, true)
	}
}

func (p *recursiveListPage) append(key, dir string, entry *filer_pb.Entry, isDirectory bool) {
	if p.truncated {
		return
	}
	if len(p.contents) == p.maxKeys {
		p.truncated = true
		return
	}
	dirName, entryName, _ := entryUrlEncode(dir, entry.Name, p.req.encodingTypeUrl)
	item := newListEntry(p.s3a, entry, "", dirName, entryName, p.bucketPrefix, p.req.fetchOwner, isDirectory, false)
	if p.req.userMetadata != nil {
		item.UserMetadata = p.req.userMetadata(key, entry)
	}
	p.contents = append(p.contents, item)
	p.lastKey = key
}

func (p *recursiveListPage) result() ListBucketResult {
	for len(p.waiting) > 0 && !p.truncated {
		w := p.waiting[0]
		p.waiting = p.waiting[1:]
		p.append(w.key, w.dir, w.entry, true)
	}
	response := ListBucketResult{
		Name:        p.req.bucket,
		Prefix:      p.req.prefix,
		Marker:      p.req.requestMarker,
		MaxKeys:     int(p.req.maxKeys),
		IsTruncated: p.truncated,
		Contents:    p.contents,
	}
	if p.truncated {
		response.NextMarker = p.lastKey
	}
	if p.req.encodingTypeUrl {
		response.EncodingType = s3.EncodingTypeUrl
	}
	return response
}
