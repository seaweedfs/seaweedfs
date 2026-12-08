package s3vectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// textSearchFields is the engine form of cfg's text-search configurations.
func textSearchFields(cfg *MetadataConfiguration) []*vector_pb.TextSearchField {
	if cfg == nil {
		return nil
	}
	var fields []*vector_pb.TextSearchField
	for _, f := range cfg.TextSearchConfigurations {
		fields = append(fields, &vector_pb.TextSearchField{Key: f.MetadataKey, Language: f.Language})
	}
	return fields
}

// textSearchRecord is the canonical catalog form of an index's initial
// text-search fields, compared when a create is replayed.
func textSearchRecord(fields []*vector_pb.TextSearchField) string {
	if len(fields) == 0 {
		return ""
	}
	pairs := make([]string, 0, len(fields))
	for _, f := range fields {
		pairs = append(pairs, f.Key+"\x00"+f.Language)
	}
	slices.Sort(pairs)
	out, _ := json.Marshal(pairs)
	return string(out)
}

// hasTextSearch reports whether the index ever had text-search fields; only
// then does GetIndex ask the engine for them.
func hasTextSearch(record map[string]interface{}) bool {
	meta, _ := record["metadata"].(map[string]interface{})
	full, _ := meta["fullMetadata"].(map[string]interface{})
	return full["textSearch"] == "true"
}

// indexInitializing reports whether CreateIndex has not finished the index.
func indexInitializing(record map[string]interface{}) bool {
	meta, _ := record["metadata"].(map[string]interface{})
	full, _ := meta["fullMetadata"].(map[string]interface{})
	return full["initializing"] == "true"
}

func addTextSearchConfigurations(idx *Index, fields []*vector_pb.TextSearchField) {
	if len(fields) == 0 {
		return
	}
	if idx.MetadataConfiguration == nil {
		idx.MetadataConfiguration = &MetadataConfiguration{NonFilterableMetadataKeys: []string{}}
	}
	for _, f := range fields {
		idx.MetadataConfiguration.TextSearchConfigurations = append(idx.MetadataConfiguration.TextSearchConfigurations,
			TextSearchConfiguration{MetadataKey: f.Key, Language: f.Language, Status: f.Status})
	}
}

// checkTextSearchEngines refuses text-search fields while an engine that
// cannot fill their columns could write the index: every discovered engine
// must report the capability, and the engine this gateway calls must know the
// text-search RPCs.
func (s *Server) checkTextSearchEngines(ctx context.Context, arns vectorBucketARNs) error {
	if err := s.checkTextFields(ctx); err != nil {
		return status.Error(codes.Unavailable, err.Error())
	}
	// Unresolved, so an engine without the RPC answers even before the index
	// exists.
	backend := s.vectors
	if described, ok := backend.(*describedClient); ok {
		backend = described.VectorServiceClient
	}
	if backend == nil {
		return nil
	}
	_, err := backend.TextSearchFields(ctx, &vector_pb.TextSearchFieldsRequest{Table: tableID(arns.bucket, arns.index)})
	switch status.Code(err) {
	case codes.OK, codes.InvalidArgument, codes.NotFound:
		// An engine with the RPC refuses the table it cannot resolve.
		return nil
	case codes.Unimplemented:
		return status.Error(codes.Unavailable, "text-search fields require an updated vector engine")
	}
	return status.Error(codes.Unavailable, "could not confirm the vector engine supports text-search fields: "+status.Convert(err).Message())
}

// errIndexInitializing refuses a text-field change while CreateIndex has
// not finished the index: the change would move the catalog version the
// create commits against and the schema its retry expects.
var errIndexInitializing = errors.New("the index is still being created; retry once CreateIndex has finished")

// markTextSearch records on the index that it has text-search fields.
func (s *Server) markTextSearch(ctx context.Context, arns vectorBucketARNs, record map[string]interface{}) error {
	for attempt := 0; ; attempt++ {
		if indexInitializing(record) {
			return errIndexInitializing
		}
		if hasTextSearch(record) {
			return nil
		}
		meta, _ := record["metadata"].(map[string]interface{})
		full, _ := meta["fullMetadata"].(map[string]interface{})
		updated := map[string]interface{}{"textSearch": "true"}
		for k, v := range full {
			if k != "textSearch" {
				updated[k] = v
			}
		}
		metadataJSON, _ := json.Marshal(updated)
		err := s.internalCatalog(ctx, "UpdateTable", &s3tables.UpdateTableRequest{
			TableBucketARN: s.s3tablesArn(arns.bucket),
			Namespace:      []string{indexNamespace},
			Name:           arns.index,
			VersionToken:   recordVersionToken(record),
			Metadata:       &s3tables.TableMetadata{FullMetadata: metadataJSON},
		}, nil)
		if err == nil || attempt == 2 || catalogErrCode(err) != s3tables.ErrCodeConflict {
			return err
		}
		if record, err = s.indexRecord(ctx, arns.bucket, arns.index); err != nil {
			return err
		}
	}
}

// markRacedTextSearch marks a just-finished index whose engine table holds
// text-search fields: an add that reached the table while CreateIndex ran
// found the record initializing and could not mark it.
func (s *Server) markRacedTextSearch(ctx context.Context, arns vectorBucketARNs) {
	fields, err := s.vectors.TextSearchFields(ctx, &vector_pb.TextSearchFieldsRequest{Table: tableID(arns.bucket, arns.index)})
	if err != nil || len(fields.Fields) == 0 {
		return
	}
	record, err := s.indexRecord(ctx, arns.bucket, arns.index)
	if err == nil {
		err = s.markTextSearch(ctx, arns, record)
	}
	if err != nil {
		glog.Warningf("S3 Vectors: mark text-search fields of %s/%s: %v", arns.bucket, arns.index, err)
	}
}

func markErr(w http.ResponseWriter, err error) {
	if errors.Is(err, errIndexInitializing) {
		writeError(w, http.StatusConflict, "ConflictException", err.Error())
		return
	}
	catalogErr(w, err)
}

func (s *Server) handleUpdateMetadataConfiguration(w http.ResponseWriter, r *http.Request) {
	var req UpdateMetadataConfigurationRequest
	if err := readJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	arns, err := s.resolveIndexARNs(req.VectorBucketName, "", req.IndexName, req.IndexArn)
	if err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	update, err := textSearchUpdate(&req)
	if err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}
	update.Table = tableID(arns.bucket, arns.index)
	if _, err := s.authorizeVector(r.Context(), r, "s3vectors:UpdateMetadataConfiguration", arns.bucket, arns.index); err != nil {
		catalogErr(w, err)
		return
	}
	record, err := s.indexRecord(r.Context(), arns.bucket, arns.index)
	if err != nil {
		catalogErr(w, err)
		return
	}
	if indexInitializing(record) {
		writeError(w, http.StatusConflict, "ConflictException", errIndexInitializing.Error())
		return
	}
	if len(update.Add) > 0 {
		if err := s.checkTextSearchEngines(r.Context(), arns); err != nil {
			vectorErr(w, r, arns, err)
			return
		}
		// Marked before the engine records the change, so GetIndex never
		// hides a field the engine holds.
		if err := s.markTextSearch(r.Context(), arns, record); err != nil {
			markErr(w, err)
			return
		}
	} else if !hasTextSearch(record) {
		writeError(w, http.StatusBadRequest, "ValidationException", update.Delete[0]+" is not a text-search field")
		return
	}
	_, engineErr := s.vectors.UpdateTextSearchFields(r.Context(), update)
	if engineErr != nil && s.addApplied(r.Context(), update, engineErr) {
		engineErr = nil
	}
	// An index deleted and created again under the name meanwhile took the
	// added field unmarked, whatever the reply: an add whose reply was lost
	// may have committed, and a marker on an index without fields only
	// costs GetIndex an engine call.
	if len(update.Add) > 0 {
		current, err := s.indexRecord(r.Context(), arns.bucket, arns.index)
		if err == nil && !hasTextSearch(current) {
			err = s.markTextSearch(r.Context(), arns, current)
		}
		if err != nil && !strings.HasPrefix(catalogErrCode(err), "NoSuch") && engineErr == nil {
			markErr(w, err)
			return
		}
	}
	if engineErr != nil {
		if status.Code(engineErr) == codes.Unimplemented {
			engineErr = status.Error(codes.Unavailable, "text-search fields require an updated vector engine")
		}
		vectorErr(w, r, arns, engineErr)
		return
	}
	writeJSON(w, http.StatusOK, &UpdateMetadataConfigurationResponse{IndexArn: s.indexArn(arns.bucket, arns.index)})
}

// addApplied reports whether an add the engine refused had already been
// applied: a retry of an add the engine took, whose reply was lost, finds
// every field it names there with the language it asks for.
func (s *Server) addApplied(ctx context.Context, update *vector_pb.UpdateTextSearchFieldsRequest, err error) bool {
	if len(update.Add) == 0 || (status.Code(err) != codes.Aborted && status.Code(err) != codes.InvalidArgument) {
		return false
	}
	current, lookupErr := s.vectors.TextSearchFields(ctx, &vector_pb.TextSearchFieldsRequest{Table: update.Table})
	if lookupErr != nil {
		return false
	}
	have := map[string]string{}
	for _, f := range current.Fields {
		have[f.Key] = f.Language
	}
	for _, f := range update.Add {
		if language, ok := have[f.Key]; !ok || language != f.Language {
			return false
		}
	}
	return true
}

// textSearchUpdate checks an UpdateMetadataConfiguration request: exactly one
// of add or delete, each with valid, distinct keys.
func textSearchUpdate(req *UpdateMetadataConfigurationRequest) (*vector_pb.UpdateTextSearchFieldsRequest, error) {
	if (req.Add == nil) == (req.Delete == nil) {
		return nil, fmt.Errorf("specify either add or delete")
	}
	update := &vector_pb.UpdateTextSearchFieldsRequest{}
	if req.Add != nil {
		add := req.Add.TextSearchConfigurations
		if len(add) == 0 {
			return nil, fmt.Errorf("add needs at least one textSearchConfigurations entry")
		}
		if err := validateTextSearchConfigurations(add); err != nil {
			return nil, err
		}
		update.Add = textSearchFields(&MetadataConfiguration{TextSearchConfigurations: add})
		return update, nil
	}
	keys := req.Delete.TextSearchConfigurations
	if len(keys) < 1 || len(keys) > textSearchMaxFields {
		return nil, fmt.Errorf("delete needs 1 to %d textSearchConfigurations entries", textSearchMaxFields)
	}
	seen := map[string]bool{}
	for _, k := range keys {
		if err := validateTextSearchKey(k.MetadataKey, seen); err != nil {
			return nil, err
		}
		update.Delete = append(update.Delete, k.MetadataKey)
	}
	return update, nil
}
