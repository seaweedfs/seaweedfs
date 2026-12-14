package s3vectors

import (
	"fmt"
	"math"
	"net/http"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxQueryTexts      = 10
	maxQueryTextLength = 1024
)

// checkQueryTexts applies the AWS QueryText limits: 1 to 10 entries, each a
// distinct metadata key of 1 to 63 characters and a text of 1 to 1,024.
func checkQueryTexts(texts []QueryText) error {
	if texts == nil {
		return nil
	}
	if len(texts) == 0 || len(texts) > maxQueryTexts {
		return fmt.Errorf("queryTexts must have 1 to %d entries", maxQueryTexts)
	}
	seen := make(map[string]bool, len(texts))
	for _, text := range texts {
		if n := utf8.RuneCountInString(text.MetadataKey); n < 1 || n > nonFilterableKeyMaxLength {
			return fmt.Errorf("queryTexts metadataKey must be 1 to %d characters", nonFilterableKeyMaxLength)
		}
		if n := utf8.RuneCountInString(text.Text); n < 1 || n > maxQueryTextLength {
			return fmt.Errorf("queryTexts text must be 1 to %d characters", maxQueryTextLength)
		}
		if seen[text.MetadataKey] {
			return fmt.Errorf("queryTexts names metadata key %q more than once", text.MetadataKey)
		}
		seen[text.MetadataKey] = true
	}
	return nil
}

// reportedDistance is the distance AWS reports for Lance's: the square root
// of the squared L2 distance for a euclidean index, the value otherwise.
func reportedDistance(metric string, d float32) float32 {
	if metric == "euclidean" {
		return float32(math.Sqrt(math.Max(0, float64(d))))
	}
	return d
}

// queryTextVectors answers a QueryVectors request with queryTexts: BM25 over
// the named fields, fused with the vector ranking when a vector is given.
func (s *Server) queryTextVectors(w http.ResponseWriter, r *http.Request, arns vectorBucketARNs, metric string,
	req *QueryVectorsRequest, query *vector_pb.QueryVectorsRequest, page *queryPage, searchable bool) {
	if !searchable {
		writeError(w, http.StatusBadRequest, "ValidationException",
			fmt.Sprintf("metadata key %q is not searchable as text", req.QueryTexts[0].MetadataKey))
		return
	}
	texts := make([]*vector_pb.QueryText, 0, len(req.QueryTexts))
	for _, text := range req.QueryTexts {
		texts = append(texts, &vector_pb.QueryText{MetadataKey: text.MetadataKey, Text: text.Text})
	}
	resp, err := s.vectors.QueryTextVectors(r.Context(), &vector_pb.QueryTextVectorsRequest{Query: query, Texts: texts})
	switch {
	case status.Code(err) == codes.Unimplemented:
		err = status.Error(codes.Unavailable, "full-text search requires an updated vector engine")
	case page != nil:
		switch {
		case pageLeaseRefused(err):
			writeError(w, http.StatusBadRequest, "ValidationException", "nextToken has expired or does not match this request")
			return
		case err == nil:
			if resp.Version != page.Version {
				err = status.Error(codes.Unavailable, "paged queries require an updated vector engine")
			}
		}
	case err == nil && query.PageLeaseSeconds > 0:
		page, err = firstPage(resp.Version, resp.PageLease, len(resp.Vectors), resp.TotalHits)
	}
	if err != nil {
		vectorErr(w, r, arns, err)
		return
	}
	out := &QueryVectorsResponse{DistanceMetric: metric, NextToken: page.next(len(resp.Vectors), resp.TotalHits), Vectors: []*QueryOutputVector{}}
	for _, v := range resp.Vectors {
		o := &QueryOutputVector{Key: v.Key}
		var distance *float32
		if v.VectorDistance != nil {
			d := reportedDistance(metric, *v.VectorDistance)
			distance = &d
		}
		if req.ReturnDistance {
			o.Distance = distance
		}
		if req.ReturnMetadata {
			o.Metadata = structToMap(v.Metadata)
		}
		if req.ReturnScores {
			scores := &QueryScores{Fused: v.Fused, VectorDistance: distance}
			for _, score := range v.Bm25Scores {
				scores.Bm25Scores = append(scores.Bm25Scores, Bm25Score{MetadataKey: score.MetadataKey, Score: score.Score})
			}
			o.Scores = scores
		}
		out.Vectors = append(out.Vectors, o)
	}
	writeJSON(w, http.StatusOK, out)
}
