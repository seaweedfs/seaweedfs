package s3tables

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// VendedRecord names the table or view credentials are vended for. Their
// session policy covers a location, which another record can have later, so the
// session carries the record as well and ends with it.
type VendedRecord struct {
	Bucket    string `json:"b"`
	Namespace string `json:"ns"`
	Name      string `json:"n"`
	// CreatedAt tells the record from a later one.
	CreatedAt time.Time `json:"t"`
	// Stage is the marker of a staged create, below the bucket: the record is
	// written by the commit, with the time of the stage.
	Stage string `json:"s,omitempty"`
	// Prefix is what the credentials cover, below the bucket.
	Prefix string `json:"p"`
}

type vendedRecordKey struct{}

// WithVendedRecord tells a vend that runs with ctx which record it is for: the
// one the caller was authorized for. stage is empty but for a staged create.
func WithVendedRecord(ctx context.Context, bucketName string, namespace []string, name string, createdAt time.Time, stage string) context.Context {
	return context.WithValue(ctx, vendedRecordKey{}, VendedRecord{
		Bucket: bucketName, Namespace: flattenNamespace(namespace), Name: name, CreatedAt: createdAt, Stage: stage,
	})
}

// VendedRecordFromContext returns the record WithVendedRecord set, if any.
func VendedRecordFromContext(ctx context.Context) (VendedRecord, bool) {
	record, ok := ctx.Value(vendedRecordKey{}).(VendedRecord)
	return record, ok
}

// Find reports whether the record is still there, and where: a rename leaves
// the files in place, so a renamed record is found by its location. known is
// where an earlier call found it, if any. A staged record that is not committed
// yet has no path.
func (v VendedRecord) Find(ctx context.Context, client filer_pb.SeaweedFilerClient, known string) (recordPath string, live bool, err error) {
	for _, recordPath := range []string{known, GetTablePath(v.Bucket, v.Namespace, v.Name)} {
		if recordPath == "" {
			continue
		}
		if live, err := v.isAt(ctx, client, recordPath); live || err != nil {
			return recordPath, live, err
		}
	}
	if v.Stage != "" {
		marker, err := lookupIfExists(ctx, client, path.Join(GetTableBucketPath(v.Bucket), v.Stage))
		if marker != nil || err != nil {
			return "", err == nil, err
		}
	}
	// The directories are listed one after the other, so a record renamed
	// meanwhile can be missed once.
	for range 2 {
		roots, err := CatalogRecordRoots(ctx, client, v.Bucket)
		if err != nil {
			return "", false, err
		}
		for recordPath, held := range roots {
			if !v.coveredBy(held[0]) {
				continue
			}
			if live, err := v.isAt(ctx, client, recordPath); live || err != nil {
				return recordPath, live, err
			}
		}
	}
	return "", false, nil
}

// isAt reports whether the entry at recordPath is this record.
func (v VendedRecord) isAt(ctx context.Context, client filer_pb.SeaweedFilerClient, recordPath string) (bool, error) {
	entry, err := lookupIfExists(ctx, client, recordPath)
	if err != nil {
		return false, err
	}
	data, ok := entry.GetExtended()[ExtendedKeyMetadata]
	if !ok {
		return false, nil
	}
	var current tableMetadataInternal
	if err := json.Unmarshal(data, &current); err != nil {
		return false, fmt.Errorf("parse the record at %s: %w", recordPath, err)
	}
	return current.CreatedAt.Equal(v.CreatedAt) && v.coveredBy(current.root(v.Bucket, recordPath)), nil
}

// coveredBy reports whether the credentials stay within root.
func (v VendedRecord) coveredBy(root string) bool {
	return strings.HasPrefix(path.Join(GetTableBucketPath(v.Bucket), v.Prefix)+"/", root+"/")
}

func lookupIfExists(ctx context.Context, client filer_pb.SeaweedFilerClient, entryPath string) (*filer_pb.Entry, error) {
	dir, name := splitPath(entryPath)
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return resp.Entry, nil
}
