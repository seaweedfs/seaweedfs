package arangodb

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"io"
	"slices"
	"strings"

	"github.com/arangodb/go-driver"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// convert a string into arango-key safe hex bytes hash
func hashString(dir string) string {
	h := util.NewMd5()
	io.WriteString(h, dir)
	b := h.Sum(nil)
	return hex.EncodeToString(b)
}

// convert slice of bytes into slice of uint64
// the first uint64 indicates the length in bytes
func bytesToArray(bs []byte) []uint64 {
	out := make([]uint64, 0, 2+len(bs)/8)
	out = append(out, uint64(len(bs)))
	for len(bs)%8 != 0 {
		bs = append(bs, 0)
	}
	for i := 0; i < len(bs); i = i + 8 {
		out = append(out, binary.BigEndian.Uint64(bs[i:]))
	}
	return out
}

// convert from slice of uint64 back to bytes
// if input length is 0 or 1, will return nil
func arrayToBytes(xs []uint64) []byte {
	if len(xs) < 2 {
		return nil
	}
	first := xs[0]
	out := make([]byte, len(xs)*8) // i think this can actually be len(xs)*8-8, but i dont think an extra 8 bytes hurts...
	for i := 1; i < len(xs); i = i + 1 {
		binary.BigEndian.PutUint64(out[((i-1)*8):], xs[i])
	}
	return out[:first]
}

// gets the collection the bucket points to from filepath. Any name can be read
// or deleted from, so only a write makes the collection: without one the others
// get filer_pb.ErrNotFound.
func (store *ArangodbStore) extractBucketCollection(ctx context.Context, fullpath util.FullPath, isWrite bool) (c driver.Collection, err error) {
	bucket, _ := extractBucket(fullpath)
	if bucket == "" {
		bucket = DEFAULT_COLLECTION
	} else if !isWrite {
		if err = store.findBucket(ctx, bucket); err != nil {
			return nil, err
		}
	}
	c, err = store.ensureBucket(ctx, bucket)
	if err != nil {
		return nil, err
	}
	return c, err
}

// called by extractBucketCollection
func extractBucket(fullpath util.FullPath) (string, string) {
	if !strings.HasPrefix(string(fullpath), BUCKET_PREFIX+"/") {
		return "", string(fullpath)
	}
	if strings.Count(string(fullpath), "/") < 3 {
		return "", string(fullpath)
	}
	bucketAndObjectKey := string(fullpath)[len(BUCKET_PREFIX+"/"):]
	t := strings.Index(bucketAndObjectKey, "/")
	bucket := bucketAndObjectKey
	shortPath := "/"
	if t > 0 {
		bucket = bucketAndObjectKey[:t]
		shortPath = string(util.FullPath(bucketAndObjectKey[t:]))
	}
	// Dot-prefixed entries directly under /buckets (e.g. .system) are internal
	// folders, not S3 buckets; keep them in the default collection.
	if strings.HasPrefix(bucket, ".") {
		return "", string(fullpath)
	}
	return bucket, shortPath
}

// findBucket returns filer_pb.ErrNotFound for a bucket without a collection of the filer.
func (store *ArangodbStore) findBucket(ctx context.Context, bucket string) error {
	name := bucketToCollectionName(bucket)
	store.mu.RLock()
	used := store.buckets[name] != nil
	store.mu.RUnlock()
	if used {
		return nil
	}
	c, err := store.database.Collection(ctx, name)
	if driver.IsNotFound(err) {
		return filer_pb.ErrNotFound
	}
	if err != nil {
		return err
	}
	if ok, err := store.isFilerCollection(ctx, c); err != nil || ok {
		return err
	}
	return filer_pb.ErrNotFound
}

// get bucket collection from cache. if not exist, creates the buckets collection and grab it
func (store *ArangodbStore) ensureBucket(ctx context.Context, bucket string) (bc driver.Collection, err error) {
	var ok bool
	name := bucketToCollectionName(bucket)
	store.mu.RLock()
	bc, ok = store.buckets[name]
	store.mu.RUnlock()
	if ok && bc != nil {
		return bc, nil
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	// Made by another caller meanwhile, who may have begun a transaction on it:
	// making its indices again would wait for that one, with the lock held.
	if bc, ok = store.buckets[name]; ok && bc != nil {
		return bc, nil
	}
	if bc, err = store.ensureCollection(ctx, name); err != nil {
		return nil, err // not kept: it may lack indices, which the next use makes
	}
	store.buckets[name] = bc
	return bc, nil
}

// transform to an arango compliant name
func bucketToCollectionName(s string) string {
	if len(s) == 0 {
		return ""
	}
	// replace all "." with _
	s = strings.ReplaceAll(s, ".", "_")

	// if starts with number or '.' then add a special prefix
	if (s[0] >= '0' && s[0] <= '9') || (s[0] == '.' || s[0] == '_' || s[0] == '-') {
		s = "xN--" + s
	}
	return s
}

// directoryNameIndex is in every collection the filer has made.
const directoryNameIndex = "directory_name_multi"

// isFilerCollection reports whether the filer has made the collection. The
// database can hold others, which get no indices and are not written to: the
// TTL index would delete their documents.
func (store *ArangodbStore) isFilerCollection(ctx context.Context, c driver.Collection) (bool, error) {
	store.mu.RLock()
	used := store.buckets[c.Name()] != nil
	store.mu.RUnlock()
	if used {
		return true, nil
	}
	indexes, err := c.Indexes(ctx)
	if driver.IsNotFound(err) { // dropped since it was listed
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(indexes, func(index driver.Index) bool { return index.UserName() == directoryNameIndex }), nil
}

// creates collection if not exist, ensures indices if not exist
func (store *ArangodbStore) ensureCollection(ctx context.Context, bucket_name string) (c driver.Collection, err error) {
	// convert the bucket to collection name
	name := bucketToCollectionName(bucket_name)

	ok, err := store.database.CollectionExists(ctx, name)
	if err != nil {
		return
	}
	if ok {
		c, err = store.database.Collection(ctx, name)
	} else {
		c, err = store.database.CreateCollection(ctx, name, &driver.CreateCollectionOptions{})
	}
	if err != nil {
		return
	}
	// ensure indices
	if _, _, err = c.EnsurePersistentIndex(ctx, []string{"directory", "name"},
		&driver.EnsurePersistentIndexOptions{
			Name: directoryNameIndex, Unique: true,
		}); err != nil {
		return
	}
	if _, _, err = c.EnsurePersistentIndex(ctx, []string{"directory"},
		&driver.EnsurePersistentIndexOptions{Name: "IDX_directory"}); err != nil {
		return
	}
	if _, _, err = c.EnsureTTLIndex(ctx, "ttl", 1,
		&driver.EnsureTTLIndexOptions{Name: "IDX_TTL"}); err != nil {
		return
	}
	if _, _, err = c.EnsurePersistentIndex(ctx, []string{"name"}, &driver.EnsurePersistentIndexOptions{
		Name: "IDX_name",
	}); err != nil {
		return
	}
	return c, nil
}
