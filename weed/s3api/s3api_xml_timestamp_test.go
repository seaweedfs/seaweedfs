package s3api

import (
	"encoding/xml"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// S3 clients such as minio-java parse LastModified with a fixed-width
// "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'" pattern, so trailing zeros in the
// fractional seconds must not be trimmed.
func TestXMLTimestampsHaveFixedMilliseconds(t *testing.T) {
	cases := []struct {
		in   time.Time
		want string
	}{
		{time.Date(2026, 9, 29, 20, 30, 4, 560_000_000, time.UTC), "2026-09-29T20:30:04.560Z"},
		{time.Date(2026, 9, 29, 20, 30, 4, 500_000_000, time.UTC), "2026-09-29T20:30:04.500Z"},
		{time.Date(2026, 9, 29, 20, 30, 4, 0, time.UTC), "2026-09-29T20:30:04.000Z"},
		{time.Date(2026, 9, 29, 20, 30, 4, 123_456_789, time.UTC), "2026-09-29T20:30:04.123Z"},
		{time.Date(2026, 9, 29, 14, 30, 4, 560_000_000, time.FixedZone("MDT", -6*3600)), "2026-09-29T20:30:04.560Z"},
	}
	for _, c := range cases {
		for name, v := range map[string]any{
			// by value, the way the handlers pass them to writeSuccessResponseXML
			"CopyObjectResult":       CopyObjectResult{ETag: "e", LastModified: c.in},
			"CopyPartResult":         CopyPartResult{ETag: "e", LastModified: c.in},
			"CopyObjectResult (ptr)": &CopyObjectResult{ETag: "e", LastModified: c.in},
			"CopyPartResult (ptr)":   &CopyPartResult{ETag: "e", LastModified: c.in},
		} {
			out, err := xml.Marshal(v)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if !strings.Contains(string(out), "<LastModified>"+c.want+"</LastModified>") {
				t.Errorf("%s(%v): got %s, want LastModified %s", name, c.in, out, c.want)
			}
		}
	}
}

func TestXMLTimestampRoundTrip(t *testing.T) {
	in := CopyObjectResult{ETag: "e", LastModified: time.Date(2026, 9, 29, 20, 30, 4, 560_000_000, time.UTC)}
	out, err := xml.Marshal(&in)
	if err != nil {
		t.Fatal(err)
	}
	var back CopyObjectResult
	if err := xml.Unmarshal(out, &back); err != nil {
		t.Fatal(err)
	}
	if !back.LastModified.Equal(in.LastModified) {
		t.Fatalf("round trip: got %v, want %v", back.LastModified, in.LastModified)
	}
}

// The listings of uploads and parts use the same format, on a server in any time zone.
func TestMultipartListingTimestampsHaveFixedMilliseconds(t *testing.T) {
	saved := time.Local
	t.Cleanup(func() { time.Local = saved })
	time.Local = time.FixedZone("UTC+05:30", 5*3600+30*60)
	at := time.Date(2026, 9, 29, 20, 30, 4, 123_456_789, time.UTC)

	upload := uploadEntry("1", "a.bin", at.Unix())
	upload.Attributes.CrtimeNs = int32(at.Nanosecond())
	out := string(s3err.EncodeXMLResponse(selectMultipartUploads(listUploadsInput("", "", "", 1000), []*filer_pb.Entry{upload})))
	if want := "<Initiated>2026-09-29T20:30:04.123Z</Initiated>"; !strings.Contains(out, want) {
		t.Errorf("ListMultipartUploads: got %s, want %s", out, want)
	}

	part := partEntry("0001.part", 5)
	part.Attributes.Mtime = at.Unix()
	parts, code := newListPartsServer(t, &fakePartsFiler{uploadEntry: upload, parts: []*filer_pb.Entry{part}}).listObjectParts(listPartsInput("1"))
	if code != s3err.ErrNone {
		t.Fatalf("listObjectParts: %v", code)
	}
	out = string(s3err.EncodeXMLResponse(parts))
	if want := "<LastModified>2026-09-29T20:30:04.000Z</LastModified>"; !strings.Contains(out, want) {
		t.Errorf("ListParts: got %s, want %s", out, want)
	}
}
