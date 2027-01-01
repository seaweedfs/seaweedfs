package s3tables

import (
	"errors"
	"fmt"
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
		"empty":                       {"", false},
		"flat":                        {structOf(columns(20000)), false},
		"flat with a long name":       {structOf(columns(20000) + "," + field(long, `"int"`)), false},
		"many columns in ten levels":  {below(10, "customer_address", columns(10000)), false},
		"two hundred levels":          {below(200, "customer_address", columns(10)), false},
		"below a long name":           {below(1, long, columns(300)), true},
		"below a list of long name":   {structOf(field(long, `{"type":"list","element-id":2,"element-required":false,"element":`+structOf(columns(300))+`}`)), true},
		"below an escaped name":       {strings.Replace(below(1, long, columns(300)), `"name"`, `"\u006eame"`, 1), true},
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

func TestCheckMetadataItems(t *testing.T) {
	const many = 2 * itemsAllowance
	list := func(n int, item string) string {
		return "[" + strings.Repeat(item+",", n-1) + item + "]"
	}
	for name, tc := range map[string]struct {
		doc     string
		refused bool
	}{
		"empty objects":          {`{"fields":` + list(many, "{}") + `}`, true},
		"numbers":                {`{"snapshots":` + list(many, "0") + `}`, true},
		"empty strings":          {`{"namespace":` + list(many, `""`) + `}`, true},
		"empty lists":            {list(many, "[]"), true},
		"lists of one object":    {list(many, "[{}]"), true},
		"objects in an object":   {`{"refs":{` + strings.Repeat(`"b":{},`, many) + `"c":{}}}`, true},
		"beside one large value": {`{"a":"` + strings.Repeat("x", 100*minAverageItem) + `","fields":` + list(many, "{}") + `}`, true},
		"within the allowance":   {`{"fields":` + list(itemsAllowance/2, "{}") + `}`, false},
		"items inside a string":  {`{"doc":"` + strings.Repeat("{},", many) + `"}`, false},
		// snapshot IDs that older clients send in one removal
		"snapshot ids": {`{"snapshot-ids":` + list(200_000, "3055729675574597004") + `}`, false},
		// the shortest forms of what large metadata holds
		"fields": {list(2*many, `{"id":1,"name":"a","required":true,"type":"int"}`), false},
		"structs": {list(2*many, `{"id":1,"name":"a","required":true,"type":{"type":"struct","fields":[{"id":2,"name":"b","required":true,"type":"int"}]}}`),
			false},
		"snapshots":        {list(2*many, `{"snapshot-id":1,"timestamp-ms":1,"manifest-list":"a","summary":{"operation":"append"}}`), false},
		"snapshot log":     {list(2*many, `{"snapshot-id":1,"timestamp-ms":1}`), false},
		"statistics":       {list(2*many, `{"snapshot-id":1,"statistics-path":"a","file-size-in-bytes":1,"blob-metadata":[{"type":"a","fields":[1]}]}`), false},
		"partition fields": {list(2*many, `{"source-id":1,"field-id":1000,"name":"a","transform":"day"}`), false},
	} {
		if err := CheckMetadataNesting([]byte(tc.doc)); errors.Is(err, ErrMetadataItems) != tc.refused || !tc.refused && err != nil {
			t.Errorf("%s: err = %v, want refused = %v", name, err, tc.refused)
		}
	}
}

// largeMetadata has a schema version for every hundred snapshots.
func largeMetadata(snapshots, columns, partitionFields int) []byte {
	join := func(n int, format string) string {
		var b strings.Builder
		for i := range n {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, format, i)
		}
		return b.String()
	}
	fields := join(columns, `{"id":%[1]d,"name":"c%[1]d","required":false,"type":"string"}`)
	fields = strings.Replace(fields, `"id":0,`, fmt.Sprintf(`"id":%d,`, columns), 1)
	return []byte(`{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1","location":"s3://b/t","last-sequence-number":` +
		fmt.Sprint(snapshots) + `,"last-updated-ms":1602638573590,"last-column-id":` + fmt.Sprint(columns) + `,"current-schema-id":0,"default-spec-id":0,"last-partition-id":` +
		fmt.Sprint(1000+partitionFields) + `,"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"schemas":[` +
		join(max(1, snapshots/100), `{"type":"struct","schema-id":%d,"fields":[`+strings.ReplaceAll(fields, "%", "%%")+`]}`) +
		`],"partition-specs":[{"spec-id":0,"fields":[` +
		join(partitionFields, `{"source-id":1,"field-id":1%06[1]d,"name":"p%[1]d","transform":"bucket[1%[1]d]"}`) +
		`]}],"snapshots":[` +
		join(snapshots, `{"snapshot-id":3055729675%06[1]d,"sequence-number":%[1]d,"timestamp-ms":1602638573590,"manifest-list":"s3://b/t/metadata/snap-%[1]d.avro","summary":{"operation":"append","added-records":"1"},"schema-id":0}`) +
		`],"snapshot-log":[` +
		join(snapshots, `{"snapshot-id":3055729675%06d,"timestamp-ms":1602638573590}`) + `]}`)
}

func TestParseLargeTableMetadata(t *testing.T) {
	data := largeMetadata(20_000, 1000, 10)
	metadata, err := ParseTableMetadata(data)
	if err != nil {
		t.Fatalf("%d bytes: %v", len(data), err)
	}
	if len(metadata.Snapshots()) != 20_000 || len(metadata.Schemas()) != 200 {
		t.Errorf("parsed %d snapshots and %d schemas", len(metadata.Snapshots()), len(metadata.Schemas()))
	}
}

func TestPartitionFieldLimit(t *testing.T) {
	if err := checkPartitionFields(largeMetadata(1, 1, maxPartitionFields)); err != nil {
		t.Error(err)
	}
	// Long enough that the number of items is not what refuses it.
	field := `{"source-id":1,"name":"a","transform":"void"}`
	fields := strings.Repeat(field+",", maxPartitionFields) + field
	for _, doc := range []string{
		`{"format-version":2,"partition-specs":[{"fields":[` + field + `]},{"fields":[` + fields + `]}]}`,
		`{"format-version":1,"partition-spec":[` + fields + `]}`,
		// A key that comes again, in any case, takes nothing off the count.
		`{"format-version":2,"partition-specs":[{"fields":[` + fields + `]}],"PARTITION-SPECS":[]}`,
		`{"format-version":2,"partition-specs":[{"fields":[` + fields + `],"Fields":[]}]}`,
	} {
		if _, err := ParseTableMetadata([]byte(doc)); !errors.Is(err, table.ErrInvalidMetadata) || !strings.Contains(err.Error(), "partition fields") {
			t.Errorf("%.40s: %v", doc, err)
		}
		// What cannot be read back is not written.
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"metadata":{"fullMetadata":`+doc+`}}`))
		if err := NewS3TablesHandler().readRequestBody(r, &UpdateTableRequest{}); err == nil || !strings.Contains(err.Error(), "partition fields") {
			t.Errorf("request with %.40s: %v", doc, err)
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

// The metadata is stored without its white space, so it is checked without.
func TestWhiteSpaceAllowsNoMoreItems(t *testing.T) {
	doc := `{"metadata":{"fullMetadata":{` + strings.Repeat(" ", 400_000) + `"a":[{}` + strings.Repeat(",{}", 119_999) + `]}}}`
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(doc))
	if err := NewS3TablesHandler().readRequestBody(r, &UpdateTableRequest{}); !errors.Is(err, ErrMetadataItems) {
		t.Errorf("err = %v, want %v", err, ErrMetadataItems)
	}
}

func TestEveryListItemCounts(t *testing.T) {
	for doc, want := range map[string]int64{
		`[]`:                       0,
		`[ ]`:                      0,
		`[1]`:                      1,
		`[[0],[0]]`:                4,
		`[{},{}]`:                  2,
		`[ {"a":[ "x", "y" ]} ]`:   3,
		`{"a":{},"b":[{"c":[]}]}`:  3,
		`{"a":"[1,2,3]","b":[[]]}`: 2,
	} {
		if items, err := countMetadataItems([]byte(doc)); err != nil || items != want {
			t.Errorf("%s has %d items (%v), want %d", doc, items, err, want)
		}
	}
}
