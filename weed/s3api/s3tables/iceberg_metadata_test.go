package s3tables

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/table"
)

func TestParseTableMetadataNullPartitionField(t *testing.T) {
	for _, doc := range []string{
		`{"format-version":2,"last-updated-ms":1,"partition-specs":[{"spec-id":0,"fields":[null]}]}`,
		`{"format-version":1,"last-updated-ms":1,"partition-spec":[null]}`,
	} {
		metadata, err := ParseTableMetadata([]byte(doc))
		if metadata != nil || !errors.Is(err, table.ErrInvalidMetadata) {
			t.Errorf("%s: metadata = %v, err = %v, want invalid metadata", doc, metadata, err)
		}
	}
}

func TestCheckMetadataNesting(t *testing.T) {
	field := func(name, typ string) string {
		return `{"id":1,"name":"` + name + `","required":false,"type":` + typ + `}`
	}
	structOf := func(fields string) string { return `{"type":"struct","fields":[` + fields + `]}` }
	columns := func(n int) string { return strings.Repeat(field("column", `"int"`)+",", n) + field("last", `"int"`) }
	below := func(parents int, name, fields string) string {
		start, end, _ := strings.Cut(field(name, structOf("|")), "|")
		return structOf(strings.Repeat(start, parents) + fields + strings.Repeat(end, parents))
	}
	long := strings.Repeat("n", 100<<10)

	for name, tc := range map[string]struct {
		doc     string
		refused bool
	}{
		"empty":                      {"", false},
		"flat":                       {structOf(columns(20000)), false},
		"flat with a long name":      {structOf(columns(20000) + "," + field(long, `"int"`)), false},
		"many columns in ten levels": {below(10, "customer_address", columns(10000)), false},
		"two hundred levels":         {below(200, "customer_address", columns(10)), false},
		"below a long name":          {below(1, long, columns(300)), true},
		"below a list of long name":  {structOf(field(long, `{"type":"list","element-id":2,"element-required":false,"element":`+structOf(columns(300))+`}`)), true},
		"below an escaped name": {strings.NewReplacer(`"name":"`+long, `"\u006eame":"`+long).Replace(
			below(1, long, columns(300))), true},
		"below a name after the type": {`{"type":` + structOf(columns(300)) + `,"NAME":"` + long + `"}`, true},
		"very deep":                   {below(3000, "a", columns(1)), true},
		"only brackets":               {strings.Repeat("[", 1<<20), true},
		"brackets inside a string":    {`{"doc":"` + strings.Repeat(`[\"`, 1<<20) + `"}`, false},
		"unbalanced":                  {`}]{"name`, false},
		"colons after a long key":     {`{"` + strings.Repeat("a", 4<<20) + `"` + strings.Repeat(":", 4<<20) + `}`, false},
	} {
		if err := CheckMetadataNesting([]byte(tc.doc)); errors.Is(err, ErrMetadataNesting) != tc.refused {
			t.Errorf("%s: err = %v, want refused = %v", name, err, tc.refused)
		}
	}
}

// The S3 Tables operations store the metadata as it was sent, so they check it.
func TestReadRequestBodyChecksMetadata(t *testing.T) {
	metadata := `{"metadata":{"fullMetadata":{"schemas":[{"fields":[{"name":"` + strings.Repeat("n", 100<<10) +
		`","type":{"fields":[` + strings.Repeat(`{"name":"column"},`, 300) + `{}]}}]}]}}}`
	for _, request := range []any{
		&CreateTableRequest{}, &RegisterTableRequest{}, &UpdateTableRequest{}, &CreateViewRequest{}, &UpdateViewRequest{},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(metadata))
		if err := NewS3TablesHandler().readRequestBody(r, request); !errors.Is(err, ErrMetadataNesting) {
			t.Errorf("%T: err = %v, want %v", request, err, ErrMetadataNesting)
		}
	}
}
