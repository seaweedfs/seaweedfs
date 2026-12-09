package s3vectors

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/vector_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	searchModeHeader        = s3_constants.SeaweedFSVectorSearchMode
	excludedFragmentsHeader = "x-seaweedfs-vector-excluded-fragments"
	dataExcludedHeader      = "x-seaweedfs-vector-data-excluded"
)

func searchMode(r *http.Request) (bool, error) {
	values := r.Header.Values(searchModeHeader)
	if len(values) == 0 {
		return false, nil
	}
	if len(values) != 1 || (values[0] != "all" && values[0] != "indexed-only") {
		return false, fmt.Errorf("%s must be all or indexed-only", searchModeHeader)
	}
	return values[0] == "indexed-only", nil
}

func (s *Server) queryVectors(w http.ResponseWriter, r *http.Request, req *vector_pb.QueryVectorsRequest, indexedOnly bool) (*vector_pb.QueryVectorsResponse, error) {
	if !indexedOnly {
		return s.vectors.QueryVectors(r.Context(), req)
	}
	var headers metadata.MD
	resp, err := s.vectors.QueryIndexedVectors(r.Context(), req, grpc.Header(&headers))
	if status.Code(err) == codes.Unimplemented {
		return nil, status.Error(codes.Unavailable, "indexed-only search requires an updated vector engine")
	}
	if err != nil {
		return nil, err
	}
	mode := headers.Get(searchModeHeader)
	excluded := headers.Get(excludedFragmentsHeader)
	if len(mode) != 1 || mode[0] != "indexed-only" || len(excluded) != 1 {
		return nil, status.Error(codes.Unavailable, "vector engine did not acknowledge indexed-only search")
	}
	count, err := strconv.ParseUint(excluded[0], 10, 64)
	if err != nil {
		return nil, status.Error(codes.Internal, "invalid indexed-only coverage response")
	}
	w.Header().Set(searchModeHeader, mode[0])
	w.Header().Set(excludedFragmentsHeader, excluded[0])
	w.Header().Set(dataExcludedHeader, strconv.FormatBool(count > 0))
	return resp, nil
}

const (
	queryPageSize  = 100
	queryPageLease = 5 * time.Minute
)

// queryPage is a nextToken: the page lease holding the version the query
// read, that version, and where the next page starts.
type queryPage struct {
	Lease   string `json:"l"`
	Version uint64 `json:"v"`
	Offset  int    `json:"o"`
}

var errInvalidNextToken = errors.New("nextToken is invalid")

func (p queryPage) token() string {
	b, _ := json.Marshal(p)
	return base64.RawURLEncoding.EncodeToString(b)
}

func parseQueryPage(token string) (*queryPage, error) {
	if token == "" {
		return nil, nil
	}
	if len(token) > 4096 {
		return nil, errInvalidNextToken
	}
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return nil, errInvalidNextToken
	}
	var p queryPage
	if json.Unmarshal(b, &p) != nil || p.Lease == "" || p.Version == 0 || p.Offset <= 0 || p.Offset >= vectorsMaxTopK {
		return nil, errInvalidNextToken
	}
	return &p, nil
}

// queryDigest identifies a paged query by its caller, its index incarnation
// and every parameter a later page must repeat.
func queryDigest(identity, index string, created time.Time, req *QueryVectorsRequest, indexedOnly bool) string {
	h := sha256.New()
	filter, _ := json.Marshal(req.Filter)
	mode := req.QueryMode
	if mode == "" {
		mode = "ENHANCED"
	}
	if len(req.QueryTexts) > 0 {
		vectorBytes := 0
		if req.QueryVector != nil {
			vectorBytes = 4 * len(req.QueryVector.Float32)
		}
		fmt.Fprintf(h, "texts%d:", vectorBytes)
	}
	for _, part := range []string{identity, index, strconv.FormatInt(created.UnixNano(), 10), mode,
		strconv.Itoa(int(req.TopK)), strconv.FormatBool(indexedOnly), string(filter)} {
		fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	if req.QueryVector != nil {
		_ = binary.Write(h, binary.LittleEndian, req.QueryVector.Float32)
	}
	for _, text := range req.QueryTexts {
		fmt.Fprintf(h, "text%d:%s%d:%s", len(text.MetadataKey), text.MetadataKey, len(text.Text), text.Text)
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// next is the token of the page after page p, which returned n of the
// query's total hits; empty when none remain.
func (p *queryPage) next(n int, total uint32) string {
	if p == nil || p.Offset+n >= int(total) {
		return ""
	}
	return queryPage{Lease: p.Lease, Version: p.Version, Offset: p.Offset + n}.token()
}

// checkQueryMode accepts the ENHANCED mode every index runs in; AWS refuses
// CLASSIC for an ENHANCED index.
func checkQueryMode(mode string) error {
	switch mode {
	case "", "ENHANCED":
		return nil
	case "CLASSIC":
		return errors.New("queryMode CLASSIC is not supported for an ENHANCED index")
	}
	return fmt.Errorf("queryMode must be ENHANCED, not %q", mode)
}

// firstPage is the page a first request's token continues from once the
// engine took a lease. An engine older than paging reports no version and
// answers in full; its hits go out as they are, without a token.
func firstPage(version uint64, lease string, returned int, total uint32) (*queryPage, error) {
	if version == 0 {
		return nil, nil
	}
	if lease == "" && returned < int(total) {
		return nil, status.Error(codes.Unavailable, "paged queries require an updated vector engine")
	}
	return &queryPage{Lease: lease, Version: version}, nil
}

// pageLeaseRefused tells the engine's refusals of a later page's lease or
// version from its other errors: an expired lease or a removed version, or a
// lease that does not match the request.
func pageLeaseRefused(err error) bool {
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.NotFound:
		return true
	case codes.InvalidArgument:
		return strings.Contains(status.Convert(err).Message(), "page lease")
	}
	return false
}
