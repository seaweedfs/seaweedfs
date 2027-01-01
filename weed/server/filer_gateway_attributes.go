package weed_server

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"net/http"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type pathScopedRequestKey struct{}

// withPathScope marks an HTTP request whose token is limited to paths.
func withPathScope(r *http.Request, claims *security.SeaweedFilerClaims) *http.Request {
	if !claims.IsScoped() {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), pathScopedRequestKey{}, true))
}

// isPathScoped reports whether the caller's token is limited to paths, over
// gRPC or HTTP.
func isPathScoped(ctx context.Context) bool {
	scoped, _ := ctx.Value(pathScopedRequestKey{}).(bool)
	return scoped || scopeKeepOnly(ctx)
}

// keepGatewayAttributes makes a path-scoped write keep what the gateways rely
// on in the stored entry (nil if there is none): what requested lacks is taken
// from it, and a value that differs is refused. The caller holds the path lock.
func (fs *FilerServer) keepGatewayAttributes(ctx context.Context, stored, requested *filer.Entry) error {
	if !isPathScoped(ctx) {
		return nil
	}
	if stored == nil {
		stored = &filer.Entry{}
	}
	for key, value := range requested.Extended {
		if !s3_constants.IsGatewayAttribute(key) {
			continue
		}
		if kept, found := stored.Extended[key]; !found || !bytes.Equal(kept, value) {
			return status.Errorf(codes.PermissionDenied, "filer: attribute %q of %s cannot be changed with a path-scoped token", key, requested.FullPath)
		}
	}
	cloned := false
	for key, value := range stored.Extended {
		if _, found := requested.Extended[key]; found || !s3_constants.IsGatewayAttribute(key) {
			continue
		}
		if !cloned {
			cloned = true
			if requested.Extended = maps.Clone(requested.Extended); requested.Extended == nil {
				requested.Extended = make(map[string][]byte)
			}
		}
		requested.Extended[key] = value
	}

	if !fs.filer.IsBucket(stored) && !fs.filer.IsBucket(requested) {
		return nil
	}
	// The content of a bucket's entry is the rest of its settings.
	if requested.Quota == 0 {
		requested.Quota = stored.Quota
	}
	if len(requested.Content) == 0 {
		requested.Content = stored.Content
	}
	if requested.Quota != stored.Quota || !bytes.Equal(requested.Content, stored.Content) {
		return status.Errorf(codes.PermissionDenied, "filer: the settings of bucket %s cannot be changed with a path-scoped token", requested.FullPath)
	}
	return nil
}

// keepStoredGatewayAttributes is keepGatewayAttributes against the entry now
// stored at the path of requested.
func (fs *FilerServer) keepStoredGatewayAttributes(ctx context.Context, requested *filer.Entry) error {
	if !isPathScoped(ctx) {
		return nil
	}
	stored, err := fs.findEntryAtOwner(ctx, requested.FullPath)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return err
	}
	if err != nil {
		stored = nil
	}
	return fs.keepGatewayAttributes(ctx, stored, requested)
}

// checkCatalogRename refuses a path-scoped rename from or onto a directory
// with a record of the table catalog, which is known by its path.
func (fs *FilerServer) checkCatalogRename(ctx context.Context, source *filer.Entry, target util.FullPath) error {
	if !isPathScoped(ctx) || !source.IsDirectory() {
		return nil
	}
	replaced, err := fs.filer.FindEntry(ctx, target)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return err
	}
	if err != nil {
		replaced = nil
	}
	for _, entry := range []*filer.Entry{source, replaced} {
		if entry == nil {
			continue
		}
		for key := range entry.Extended {
			if strings.HasPrefix(key, s3_constants.ExtS3TablesPrefix) {
				return status.Errorf(codes.PermissionDenied, "filer: %s is in the table catalog and cannot be renamed or replaced with a path-scoped token", entry.FullPath)
			}
		}
	}
	return nil
}
