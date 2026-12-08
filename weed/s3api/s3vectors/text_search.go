package s3vectors

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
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
	if status.Code(err) == codes.Unimplemented {
		return status.Error(codes.Unavailable, "text-search fields require an updated vector engine")
	}
	return nil
}
