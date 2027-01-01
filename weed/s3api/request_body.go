package s3api

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

var (
	errRequestBodyTooLarge   = errors.New("request body too large")
	errXMLTooComplex         = errors.New("the XML document is nested too deeply or has too many elements")
	errContentSha256Mismatch = errors.New(s3err.ErrMsgContentSha256Mismatch)
	errContentMd5Mismatch    = errors.New("the Content-MD5 you specified did not match what was received")
)

func readRequestBody(r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, errRequestBodyTooLarge
	}
	return body, nil
}

const (
	// maxXMLDepth is several times the nesting of the deepest S3 document.
	maxXMLDepth = 32
	// xmlNodesPerItem is for the elements and attributes of one part, key or rule.
	xmlNodesPerItem = 16
	// maxXMLTokenBytes is for one tag, comment or run of text.
	maxXMLTokenBytes = 64 << 10
)

// xmlTokens is what the decoder of a client's XML document reads through.
// Decoded, an element takes many times the three bytes it can have in the
// document, and each level of nesting a stack frame in xmlutil.
type xmlTokens struct {
	raw        *xml.Decoder
	body       *bytes.Reader
	tokenBytes int
	nodes      int
	depth      int
}

// newXMLDecoder decodes a document that a client sent, which can list up to
// maxItems parts, keys or rules.
func newXMLDecoder(body []byte, maxItems int) *xml.Decoder {
	t := &xmlTokens{body: bytes.NewReader(body), nodes: maxItems * xmlNodesPerItem}
	t.raw = xml.NewDecoder(t)
	// Text that is not UTF-8 is refused whatever encoding the document names.
	t.raw.CharsetReader = func(_ string, input io.Reader) (io.Reader, error) { return input, nil }
	return xml.NewTokenDecoder(t)
}

// Read stops a tag in the middle: RawToken collects all of its attributes
// before Token can count them.
func (t *xmlTokens) Read(p []byte) (int, error) {
	if t.tokenBytes > maxXMLTokenBytes {
		return 0, errXMLTooComplex
	}
	n, err := t.body.Read(p)
	t.tokenBytes += n
	return n, err
}

func (t *xmlTokens) Token() (xml.Token, error) {
	t.tokenBytes = 0
	token, err := t.raw.RawToken()
	switch tag := token.(type) {
	case xml.StartElement:
		t.depth++
		t.nodes -= 1 + len(tag.Attr)
		if t.depth > maxXMLDepth || t.nodes < 0 {
			return nil, errXMLTooComplex
		}
	case xml.EndElement:
		t.depth--
	}
	return token, err
}

// unmarshalXML is xml.Unmarshal for a document that a client sent.
func unmarshalXML(body []byte, v any) error {
	return newXMLDecoder(body, s3_constants.MaxS3MultipartParts).Decode(v)
}

// readXMLBody reads a request body of up to limit bytes into v.
func readXMLBody(r *http.Request, limit int64, v any) error {
	body, err := readRequestBody(r, limit)
	if err != nil {
		return err
	}
	return unmarshalXML(body, v)
}

// signedPayloadBody hands out a signed request body only after all of it has
// been read and matched against the payload hash the signature covered and
// any Content-MD5, so a handler that stops reading early never acts on
// unverified bytes.
type signedPayloadBody struct {
	body   io.ReadCloser
	size   int64
	limit  int64
	sha256 []byte
	md5    []byte
	data   *bytes.Reader
	err    error
}

func (b *signedPayloadBody) Read(p []byte) (int, error) {
	if b.data == nil && b.err == nil {
		b.data, b.err = b.load()
	}
	if b.err != nil {
		return 0, b.err
	}
	return b.data.Read(p)
}

func (b *signedPayloadBody) load() (*bytes.Reader, error) {
	if b.size > b.limit {
		return nil, errRequestBodyTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(b.body, b.limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > b.limit {
		return nil, errRequestBodyTooLarge
	}
	if b.sha256 != nil {
		if sum := sha256.Sum256(data); !bytes.Equal(sum[:], b.sha256) {
			return nil, errContentSha256Mismatch
		}
	}
	if b.md5 != nil {
		if sum := md5.Sum(data); !bytes.Equal(sum[:], b.md5) {
			return nil, errContentMd5Mismatch
		}
	}
	return bytes.NewReader(data), nil
}

func (b *signedPayloadBody) Close() error {
	return b.body.Close()
}

// Unverified returns what is left of the body as it was sent, for draining a
// refused request.
func (b *signedPayloadBody) Unverified() io.Reader {
	return b.body
}

func (b *signedPayloadBody) wrap(body *io.ReadCloser) {
	b.body = *body
	*body = b
}

// unwrapSignedPayload puts back the raw body of a signedPayloadBody nothing has
// read yet, for readers that verify it as it streams, and returns the hash it
// was bound to.
func unwrapSignedPayload(body *io.ReadCloser) []byte {
	if b, ok := (*body).(*signedPayloadBody); ok && b.data == nil && b.err == nil {
		*body = b.body
		return b.sha256
	}
	return nil
}

// payloadHashHeader returns the payload hash in x-amz-content-sha256, or
// UNSIGNED-PAYLOAD when the header has none. It is for a signature that covers it.
func payloadHashHeader(r *http.Request) string {
	switch hash := r.Header.Get("X-Amz-Content-Sha256"); hash {
	case "", streamingContentSHA256, streamingContentSHA256Trailer, streamingUnsignedPayload:
		return unsignedPayload
	default:
		return hash
	}
}

// bindSignedPayload ties the request body to hashedPayload, the payload hash the
// signature covered (UNSIGNED-PAYLOAD for none), and to any Content-MD5.
// Uploads read through getRequestDataReader, which verifies the body as it
// streams instead.
func bindSignedPayload(r *http.Request, hashedPayload string) s3err.ErrorCode {
	if bound, ok := r.Body.(*signedPayloadBody); ok {
		if bound.sha256 != nil || bound.md5 != nil {
			return s3err.ErrNone
		}
		// streamHashRequestBody buffered it and signed its hash; only
		// Content-MD5 is left to check.
		hashedPayload = unsignedPayload
	}
	switch hashedPayload {
	case streamingContentSHA256, streamingContentSHA256Trailer, streamingUnsignedPayload:
		return s3err.ErrNone
	}
	expected, valid := decodeContentSha256(hashedPayload)
	hasBody := r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0
	if !valid {
		if hasBody {
			return s3err.ErrInvalidArgument
		}
		return s3err.ErrNone
	}
	contentMd5, errCode := parseCanonicalContentMd5(r.Header)
	if errCode != s3err.ErrNone {
		return errCode
	}
	if expected == nil && contentMd5 == nil {
		return s3err.ErrNone
	}
	if !hasBody {
		if emptySum := sha256.Sum256(nil); expected != nil && !bytes.Equal(expected, emptySum[:]) {
			return s3err.ErrContentSHA256Mismatch
		}
		if contentMd5 != nil {
			if emptySum := md5.Sum(nil); !bytes.Equal(contentMd5, emptySum[:]) {
				return s3err.ErrBadDigest
			}
		}
		return s3err.ErrNone
	}
	signed := &signedPayloadBody{
		size:   r.ContentLength,
		limit:  s3_constants.GetRequestBodyLimitFromContext(r, iamRequestBodyLimit),
		sha256: expected,
		md5:    contentMd5,
	}
	signed.wrap(&r.Body)
	return s3err.ErrNone
}

// withBodyConditions returns r with the tags, the retention or the legal hold
// that its body sets on an object, on which policies can have conditions. The
// handler reads the body again, and refuses one that cannot be parsed.
func withBodyConditions(r *http.Request, action Action) (*http.Request, s3err.ErrorCode) {
	if _, object := s3_constants.GetBucketAndObject(r); r.Method != http.MethodPut || object == "" || object == "/" {
		return r, s3err.ErrNone
	}
	var settings any
	switch action {
	case s3_constants.ACTION_TAGGING:
		settings = &Tagging{}
	case s3_constants.ACTION_PUT_OBJECT_RETENTION:
		settings = &ObjectRetention{}
	case s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD:
		settings = &ObjectLegalHold{}
	default:
		return r, s3err.ErrNone
	}
	body, err := readRequestBody(r, s3_constants.GetRequestBodyLimitFromContext(r, iamRequestBodyLimit))
	if err != nil {
		return r, requestBodyErrorCode(err, s3err.ErrMalformedXML)
	}
	ctx := r.Context()
	if unmarshalXML(body, settings) == nil {
		switch set := settings.(type) {
		case *Tagging:
			ctx = policy_engine.WithRequestObjectTags(ctx, set.ToTags())
		case *ObjectRetention:
			lock := policy_engine.RequestObjectLock{Mode: set.Mode}
			if set.RetainUntilDate != nil {
				lock.RetainUntilDate = *set.RetainUntilDate
			}
			ctx = policy_engine.WithRequestObjectLock(ctx, lock)
		case *ObjectLegalHold:
			ctx = policy_engine.WithRequestObjectLock(ctx, policy_engine.RequestObjectLock{LegalHold: set.Status})
		}
	}
	r = r.WithContext(ctx)
	r.Body = io.NopCloser(bytes.NewReader(body))
	return r, s3err.ErrNone
}

// parseCanonicalContentMd5 decodes the single Content-MD5 header, rejecting a
// base64 spelling that does not re-encode to the sent text so the digest covers
// the bytes the signature covered.
func parseCanonicalContentMd5(h http.Header) ([]byte, s3err.ErrorCode) {
	vals := h.Values("Content-Md5")
	if len(vals) == 0 {
		return nil, s3err.ErrNone
	}
	if len(vals) != 1 || vals[0] == "" {
		return nil, s3err.ErrInvalidDigest
	}
	decoded, err := base64.StdEncoding.DecodeString(vals[0])
	if err != nil || len(decoded) != md5.Size || base64.StdEncoding.EncodeToString(decoded) != vals[0] {
		return nil, s3err.ErrInvalidDigest
	}
	// Under fips140=only the stored digest is not an MD5, so the header's
	// syntax is still enforced but its value goes unchecked.
	if fips140Enforced() {
		return nil, s3err.ErrNone
	}
	return decoded, s3err.ErrNone
}

// requestBodyErrorCode names the check a failed body read tripped, or returns
// fallback for any other read error.
func requestBodyErrorCode(err error, fallback s3err.ErrorCode) s3err.ErrorCode {
	switch {
	case errors.Is(err, errContentSha256Mismatch):
		return s3err.ErrContentSHA256Mismatch
	case errors.Is(err, errContentMd5Mismatch):
		return s3err.ErrBadDigest
	case errors.Is(err, errRequestBodyTooLarge):
		return s3err.ErrEntityTooLarge
	}
	return fallback
}

type requestBodyChecksum struct {
	md5              []byte
	checksumAlg      ChecksumAlgorithm
	checksumExpected []byte
}

func requestHeaderOrQueryValues(r *http.Request, lowerQuery map[string][]string, canonicalHeader string) []string {
	headerVals := r.Header.Values(canonicalHeader)
	queryVals := lowerQuery[strings.ToLower(canonicalHeader)]
	switch {
	case len(queryVals) == 0:
		return headerVals
	case len(headerVals) == 0:
		return queryVals
	}
	vals := make([]string, 0, len(headerVals)+len(queryVals))
	vals = append(vals, headerVals...)
	return append(vals, queryVals...)
}

// parseRequestBodyChecksum parses Content-MD5 and x-amz-checksum-* headers/query
// parameters for buffered XML request handlers.
func parseRequestBodyChecksum(r *http.Request) (requestBodyChecksum, s3err.ErrorCode) {
	var check requestBodyChecksum

	decoded, errCode := parseCanonicalContentMd5(r.Header)
	if errCode != s3err.ErrNone {
		return requestBodyChecksum{}, errCode
	}
	if bound, ok := r.Body.(*signedPayloadBody); !ok || bound.md5 == nil {
		check.md5 = decoded
	}

	var lowerQuery map[string][]string
	if r.URL != nil && r.URL.RawQuery != "" {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		lowerQuery = make(map[string][]string, len(query))
		for k, v := range query {
			lk := strings.ToLower(k)
			lowerQuery[lk] = append(lowerQuery[lk], v...)
		}
	}

	if trailerVals := requestHeaderOrQueryValues(r, lowerQuery, s3_constants.AmzTrailer); len(trailerVals) > 0 {
		for _, v := range trailerVals {
			for _, part := range strings.Split(v, ",") {
				if trailerToChecksumAlgorithm[strings.ToLower(strings.TrimSpace(part))].alg.refusedByFips140() {
					return requestBodyChecksum{}, s3err.ErrNotImplemented
				}
			}
		}
		// Buffered XML handlers do not decode aws-chunked trailers and must not ignore declared trailer checksums.
		return requestBodyChecksum{}, s3err.ErrInvalidRequest
	}

	for _, v := range requestHeaderOrQueryValues(r, lowerQuery, "X-Amz-Content-Sha256") {
		switch v {
		case streamingContentSHA256, streamingContentSHA256Trailer, streamingUnsignedPayload:
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
	}
	for _, v := range r.Header.Values("Content-Encoding") {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), "aws-chunked") {
				return requestBodyChecksum{}, s3err.ErrInvalidRequest
			}
		}
	}

	declaredAlg := ChecksumAlgorithmNone
	for _, header := range []string{s3_constants.AmzSdkChecksumAlgorithm, s3_constants.AmzChecksumAlgorithm} {
		vals := requestHeaderOrQueryValues(r, lowerQuery, header)
		if len(vals) == 0 {
			continue
		}
		if len(vals) != 1 || vals[0] == "" {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		m, ok := checksumAlgorithmMapping[strings.ToUpper(vals[0])]
		if !ok {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		if declaredAlg != ChecksumAlgorithmNone && declaredAlg != m.alg {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		declaredAlg = m.alg
	}

	valueAlg := ChecksumAlgorithmNone
	var rawValue string
	for _, entry := range checksumHeaders {
		vals := requestHeaderOrQueryValues(r, lowerQuery, entry.header)
		if len(vals) == 0 {
			continue
		}
		if len(vals) > 1 || vals[0] == "" {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		if valueAlg != ChecksumAlgorithmNone {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		valueAlg = entry.alg
		rawValue = vals[0]
	}

	if declaredAlg.refusedByFips140() || valueAlg.refusedByFips140() {
		return requestBodyChecksum{}, s3err.ErrNotImplemented
	}
	if declaredAlg != ChecksumAlgorithmNone && valueAlg != ChecksumAlgorithmNone && declaredAlg != valueAlg {
		return requestBodyChecksum{}, s3err.ErrBadDigest
	}
	if declaredAlg != ChecksumAlgorithmNone && valueAlg == ChecksumAlgorithmNone {
		return requestBodyChecksum{}, s3err.ErrInvalidRequest
	}

	if valueAlg != ChecksumAlgorithmNone {
		hasher := getCheckSumWriter(valueAlg)
		decoded, err := base64.StdEncoding.DecodeString(rawValue)
		if err != nil || len(decoded) != hasher.Size() || base64.StdEncoding.EncodeToString(decoded) != rawValue {
			return requestBodyChecksum{}, s3err.ErrInvalidRequest
		}
		check.checksumAlg = valueAlg
		check.checksumExpected = decoded
	}

	return check, s3err.ErrNone
}

func (c requestBodyChecksum) verify(body []byte) s3err.ErrorCode {
	if c.md5 != nil {
		sum := md5.Sum(body)
		if !bytes.Equal(sum[:], c.md5) {
			return s3err.ErrBadDigest
		}
	}
	if c.checksumAlg != ChecksumAlgorithmNone {
		h := getCheckSumWriter(c.checksumAlg)
		h.Write(body)
		if !bytes.Equal(h.Sum(nil), c.checksumExpected) {
			return s3err.ErrBadDigest
		}
	}
	return s3err.ErrNone
}
