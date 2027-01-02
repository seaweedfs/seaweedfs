package s3tables

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// The actions row ingestion authorizes on the table: a put needs all four.
var (
	PutRowsActions    = []string{"GetTableData", "PutTableData", "GetTableMetadataLocation", "UpdateTableMetadataLocation"}
	GetChannelActions = []string{"GetChannel"}
)

// IngestTable is the catalog entry a row ingestion request was authorized on.
type IngestTable struct {
	ARN   string
	Entry *filer_pb.Entry
}

// AuthorizeTableActions returns the table tableARN names once the caller holds
// every one of actions on it, by its own grants or IAM policies or by the
// table's and its bucket's policies, and no policy Deny vetoes it. A
// refusal is an *AuthError. A missing table is filer_pb.ErrNotFound only for a
// caller that would hold the actions on it, so everyone else gets the same
// refusal whether or not the table exists.
func (h *S3TablesHandler) AuthorizeTableActions(r *http.Request, filerClient FilerClient, tableARN string, actions []string) (*IngestTable, error) {
	r = r.WithContext(s3_constants.WithOneIdentity(r.Context()))
	bucketName, namespace, tableName, err := parseTableFromARN(tableARN)
	if err != nil {
		return nil, err
	}
	principal := h.getAccountID(r)
	grant := h.iamGrantFor(r)
	absent := func() error {
		for _, action := range actions {
			if !h.authorizeAbsentTarget(r, filerClient, action, bucketName, namespace, tableName, tableARN, grant) {
				return NewAuthError(action, principal, "not authorized to "+action)
			}
		}
		return filer_pb.ErrNotFound
	}

	var table *filer_pb.Entry
	var metadata tableMetadataInternal
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		if table, err = h.lookupEntry(r.Context(), client, GetTablePath(bucketName, namespace, tableName)); err != nil {
			return err
		}
		data, err := tableMetadata(table)
		if err != nil {
			return err
		}
		return json.Unmarshal(data, &metadata)
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, absent()
	}
	if err != nil {
		return nil, err
	}
	auth, err := h.loadAuthContext(r, filerClient, table, GetTableBucketPath(bucketName))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, absent()
	}
	if err != nil {
		return nil, err
	}
	tableTags, err := tagsFromEntry(table)
	if err != nil {
		return nil, err
	}

	arn := h.generateTableARN(metadata.OwnerAccountID, bucketName, namespace+"/"+tableName)
	bucketARN := h.generateTableBucketARN(auth.bucketMetadata.OwnerAccountID, bucketName)
	ctx := &PolicyContext{
		TrustedIssuers:   h.trustedIssuers(r),
		Subject:          callerSubject(r),
		CallerArns:       callerArns(r),
		IsLocalAccountID: h.localAccountIDs,
		TableBucketName:  bucketName,
		Namespace:        namespace,
		TableName:        tableName,
		TableBucketTags:  auth.bucketTags,
		ResourceTags:     tableTags,
		IdentityActions:  getIdentityActions(r),
		ActionBoundary:   h.actionBoundaryFor(r),
		IdentityPolicy:   h.identityPolicyFor(r),
		isOwner:          h.ownerCheck(r, auth.bucketMetadata.OwnerIdentity),
		DefaultAllow:     h.defaultAllowFor(r),
	}
	for _, action := range actions {
		if deniedByPolicy(action, principal, auth.bucketPolicy, arn, ctx) {
			return nil, NewAuthError(action, principal, "not authorized to "+action)
		}
		if CheckTableOrBucketPermission(action, principal,
			metadata.OwnerAccountID, auth.resourcePolicy, arn,
			auth.bucketMetadata.OwnerAccountID, auth.bucketPolicy, bucketARN, ctx) {
			continue
		}
		if grant == nil ||
			matchesDenyStatement(action, principal, auth.resourcePolicy, arn, ctx) ||
			matchesDenyStatement(action, principal, auth.bucketPolicy, bucketARN, ctx) ||
			identityPolicyDenies(action, bucketARN, ctx) ||
			!grant(action, arn, ctx) {
			return nil, NewAuthError(action, principal, "not authorized to "+action)
		}
	}
	return &IngestTable{ARN: arn, Entry: table}, nil
}

// tableDataAccess is Manager.TableDataAccess for the caller of r.
func (h *S3TablesHandler) tableDataAccess(r *http.Request, filerClient FilerClient, bucketName, namespace, name, location string) (read, write bool, err error) {
	var record *filer_pb.Entry
	var metadata tableMetadataInternal
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		entry, err := h.lookupEntry(r.Context(), client, GetTablePath(bucketName, namespace, name))
		if err != nil {
			return err
		}
		data, ok := entry.Extended[ExtendedKeyMetadata]
		if !ok || isUnfinishedCreate(entry.Extended) {
			return filer_pb.ErrNotFound
		}
		record = entry
		return json.Unmarshal(data, &metadata)
	})
	staged := location == "" && errors.Is(err, filer_pb.ErrNotFound)
	if staged {
		// Judged as the table it will be: its owner is that of the namespace.
		owner, _, err := h.loadNamespaceMetadata(r.Context(), filerClient, bucketName, namespace)
		if err != nil {
			return false, false, err
		}
		record, metadata.OwnerAccountID = &filer_pb.Entry{}, owner.OwnerAccountID
	} else if err != nil {
		return false, false, err
	} else if err := metadata.requireLocation(location, bucketName, namespace, name); err != nil {
		return false, false, err
	}
	auth, err := h.loadAuthContext(r, filerClient, record, GetTableBucketPath(bucketName))
	if err != nil {
		return false, false, err
	}
	tags, err := tagsFromEntry(record)
	if err != nil {
		return false, false, err
	}
	if staged {
		tags = auth.bucketTags // as for the create
	}

	arn := h.generateTableARN(metadata.OwnerAccountID, bucketName, namespace+"/"+name)
	if EntryType(record.Extended) == EntryTypeView {
		arn = h.generateViewARN(metadata.OwnerAccountID, bucketName, namespace+"/"+name)
	}
	bucketARN := h.generateTableBucketARN(auth.bucketMetadata.OwnerAccountID, bucketName)
	principal := h.getAccountID(r)
	ctx := &PolicyContext{
		TrustedIssuers:   h.trustedIssuers(r),
		Subject:          callerSubject(r),
		CallerArns:       callerArns(r),
		IsLocalAccountID: h.localAccountIDs,
		TableBucketName:  bucketName,
		Namespace:        namespace,
		TableName:        name,
		TableBucketTags:  auth.bucketTags,
		ResourceTags:     tags,
		IdentityActions:  getIdentityActions(r),
		ActionBoundary:   h.actionBoundaryFor(r),
		IdentityPolicy:   h.identityPolicyFor(r),
		StatedDenyOnly:   true,
	}
	denied := func(action string) bool {
		return deniedByPolicy(action, principal, auth.resourcePolicy, arn, ctx) ||
			deniedByPolicy(action, principal, auth.bucketPolicy, arn, ctx) ||
			deniedByPolicy(action, principal, auth.bucketPolicy, bucketARN, ctx)
	}
	read = !denied("GetTableData")
	return read, read && !denied("PutTableData"), nil
}
