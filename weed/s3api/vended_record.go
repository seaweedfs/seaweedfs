package s3api

import (
	"context"
	"encoding/json"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

const (
	vendedRecordCacheSize = 4096
	// vendedRecordGoneFor is how long a record that was not found stays so
	// without another search of its table bucket.
	vendedRecordGoneFor = 10 * time.Second
)

// foundRecord is where a vended session's record was last seen. A staged create
// that is not committed has no path, but is not gone.
type foundRecord struct {
	path string
	gone bool
	at   time.Time
}

// newVendedRecordCheck returns the check of IdentityAccessManagement.vendedRecordLive.
// Every call looks the record up, so a drop counts at once on every gateway.
// Only where to look is remembered, and for a short time that it is gone: both
// take a listing of the table bucket to find out.
func newVendedRecordCheck(withFilerClient func(context.Context, bool, func(filer_pb.SeaweedFilerClient) error) error) func(context.Context, string) s3err.ErrorCode {
	seen, _ := lru.New[string, foundRecord](vendedRecordCacheSize)
	return func(ctx context.Context, boundRecord string) s3err.ErrorCode {
		var record s3tables.VendedRecord
		if err := json.Unmarshal([]byte(boundRecord), &record); err != nil {
			glog.Warningf("vended session: parse its record %s: %v", boundRecord, err)
			return s3err.ErrAccessDenied
		}
		last, known := seen.Get(boundRecord)
		if known && last.gone && time.Since(last.at) < vendedRecordGoneFor {
			return s3err.ErrAccessDenied
		}
		var recordPath string
		var live bool
		if err := withFilerClient(ctx, false, func(client filer_pb.SeaweedFilerClient) (err error) {
			recordPath, live, err = record.Find(ctx, client, last.path)
			return err
		}); err != nil {
			glog.Warningf("vended session: look up its record %s: %v", boundRecord, err)
			return s3err.ErrInternalError
		}
		if !live || recordPath != last.path {
			seen.Add(boundRecord, foundRecord{path: recordPath, gone: !live, at: time.Now()})
		}
		if !live {
			return s3err.ErrAccessDenied
		}
		return s3err.ErrNone
	}
}
