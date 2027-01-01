package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/private/protocol/xml/xmlutil"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

func nestedXML(levels int) string {
	return strings.Repeat("<a>", levels) + strings.Repeat("</a>", levels)
}

func TestUnmarshalXMLLimits(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"deepest", "<Delete>" + nestedXML(maxXMLDepth-1) + "</Delete>", true},
		{"too deep", "<Delete>" + nestedXML(maxXMLDepth) + "</Delete>", false},
		{"most elements", "<Delete>" + strings.Repeat("<a/>", 3*xmlNodesPerItem-1) + "</Delete>", true},
		{"too many elements", "<Delete>" + strings.Repeat("<a/>", 3*xmlNodesPerItem) + "</Delete>", false},
		{"too many attributes", "<Delete " + strings.Repeat(`a="" `, 3*xmlNodesPerItem) + "/>", false},
		{"long text", "<Delete>" + strings.Repeat("x", maxXMLTokenBytes/2) + "</Delete>", true},
		{"too long a tag", "<Delete " + strings.Repeat(" ", 2*maxXMLTokenBytes) + "/>", false},
	} {
		stdErr := newXMLDecoder([]byte(tc.body), 3).Decode(&DeleteObjectsRequest{})
		awsErr := xmlutil.UnmarshalXML(&s3.AccessControlPolicy{}, newXMLDecoder([]byte(tc.body), 3), "")
		if tc.ok {
			require.NoError(t, stdErr, tc.name)
			require.NoError(t, awsErr, tc.name)
			continue
		}
		require.ErrorIs(t, stdErr, errXMLTooComplex, tc.name)
		require.ErrorIs(t, awsErr, errXMLTooComplex, tc.name)
	}
}

func TestUnmarshalXMLKeepsTheDocument(t *testing.T) {
	body := `<?xml version="1.0" encoding="US-ASCII"?><!-- c --><Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
		`<Object><Key>a&amp;b<![CDATA[<c>]]></Key></Object><Object><Key>d</Key><VersionId>v</VersionId></Object></Delete>`
	got, want := &DeleteObjectsRequest{}, &DeleteObjectsRequest{}
	require.NoError(t, unmarshalXML([]byte(body), got))
	require.NoError(t, xml.Unmarshal([]byte(strings.Replace(body, "US-ASCII", "UTF-8", 1)), want))
	require.Equal(t, want, got)
	require.Equal(t, "a&b<c>", got.Objects[0].Key)

	require.Error(t, unmarshalXML([]byte("<Delete><Object></Delete>"), got))
	require.Error(t, unmarshalXML([]byte("<Delete>"), got))
	require.Error(t, unmarshalXML([]byte("<Delete>\xff</Delete>"), got))
}

func TestUnmarshalXMLTakesTheLargestUpload(t *testing.T) {
	part := "<Part><PartNumber>1</PartNumber><ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag>" +
		"<ChecksumCRC32>AAAAAA==</ChecksumCRC32><ChecksumSHA256>AAAAAA==</ChecksumSHA256></Part>"
	body := "<CompleteMultipartUpload>" + strings.Repeat(part, s3_constants.MaxS3MultipartParts) + "</CompleteMultipartUpload>"
	parts := &CompleteMultipartUpload{}
	require.NoError(t, unmarshalXML([]byte(body), parts))
	require.Len(t, parts.Parts, s3_constants.MaxS3MultipartParts)
}

func TestXMLBodiesHaveALimitOfDepth(t *testing.T) {
	deep := nestedXML(2 * maxXMLDepth)
	_, code := extractAclFromBody("<AccessControlPolicy><Owner><ID>owner-id</ID></Owner><AccessControlList>" + deep + "</AccessControlList></AccessControlPolicy>")
	require.Equal(t, s3err.ErrInvalidRequest, code)

	env := newDeleteChecksumTestEnv(t, false)
	env.seed("kept")
	send := func(extra string) *httptest.ResponseRecorder {
		r := newDeleteChecksumRequest(t, "http://127.0.0.1:9000/warehouse?delete",
			[]byte("<Delete><Object><Key>kept</Key></Object>"+extra+"</Delete>"))
		rec := httptest.NewRecorder()
		env.handler(rec, mux.SetURLVars(r, map[string]string{"bucket": "warehouse"}))
		return rec
	}
	for _, extra := range []string{deep, strings.Repeat("<a/>", deleteMultipleObjectsLimit*xmlNodesPerItem)} {
		rec := send(extra)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "<Code>MalformedXML</Code>")
		require.True(t, env.exists("kept"))
	}
	require.Equal(t, http.StatusOK, send("").Code)
	require.False(t, env.exists("kept"))
}

func TestReadXMLBodyHasALimitOfSize(t *testing.T) {
	body := "<Retention><Mode>GOVERNANCE</Mode></Retention>" + strings.Repeat(" ", putBucketMiscConfigMaxBodyBytes)
	_, err := parseObjectRetention(httptest.NewRequest(http.MethodPut, "/b/o?retention", strings.NewReader(body)))
	require.ErrorIs(t, err, errRequestBodyTooLarge)
}
