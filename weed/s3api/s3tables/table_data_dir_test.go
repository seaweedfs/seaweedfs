package s3tables

import (
	"path"
	"testing"
)

func TestTableDataDir(t *testing.T) {
	for _, c := range []struct{ format, loc, want string }{
		{FormatIceberg, "s3://warehouse/sales/orders/metadata/v1.metadata.json", "warehouse/sales/orders"},
		{FormatIceberg, "s3://warehouse/sales/orders/metadata/00003-9f1c.metadata.json", "warehouse/sales/orders"},
		{FormatIceberg, "s3://warehouse/ns/tbl", "warehouse/ns/tbl"},
		{FormatIceberg, "s3://warehouse/custom/metadata/v1.metadata.json", "warehouse/custom"},
		{FormatIceberg, "", ""},
		// buckets, namespaces and tables may be called metadata
		{FormatIceberg, "s3://metadata/metadata/metadata/metadata/v1.metadata.json", "metadata/metadata/metadata"},
		{FormatIceberg, "s3://metadata/sales/orders", "metadata/sales/orders"},
		{FormatIceberg, "s3://warehouse/metadata/orders/v1.metadata.json", "warehouse/metadata/orders/v1.metadata.json"},
		{FormatIceberg, "s3://warehouse/metadata//", "warehouse/metadata"},
		{"", "s3://warehouse/metadata/orders/data/x", "warehouse/metadata/orders/data/x"},
		{FormatLance, "s3://warehouse/metadata/orders", "warehouse/metadata/orders"},
		{FormatLance, "s3://warehouse/sales/metadata/orders/", "warehouse/sales/metadata/orders"},
		{FormatLance, "s3://warehouse/metadata///", "warehouse/metadata"},
		{FormatLance, "s3://metadata/sales/orders", "metadata/sales/orders"},
	} {
		want := c.want
		if want != "" {
			want = path.Join(TablesPath, want)
		}
		if got := TableDataDir(c.format, c.loc); got != want {
			t.Errorf("TableDataDir(%q, %q) = %q, want %q", c.format, c.loc, got, want)
		}
	}
}

func TestMetadataVersionFromLocationUniqueSuffix(t *testing.T) {
	cases := map[string]int{
		"s3://bkt/ns/t/metadata/v1-0a1b2c3d-4e5f-6789-abcd-ef0123456789.metadata.json": 1,
		"s3://bkt/ns/t/metadata/v4.metadata.json":                                      4,
		"s3://bkt/ns/t/metadata/v4-0a1b2c3d-4e5f-6789-abcd-ef0123456789.metadata.json": 4,
		"s3://bkt/ns/t/metadata/00007-0a1b2c3d.metadata.json":                          7,
		"s3://bkt/ns/t/metadata/whatever.metadata.json":                                1,
	}
	for location, want := range cases {
		if got := metadataVersionFromLocation(location); got != want {
			t.Errorf("metadataVersionFromLocation(%q) = %d, want %d", location, got, want)
		}
	}
}

func TestTableLocation(t *testing.T) {
	for name, tc := range map[string]struct {
		resp GetTableResponse
		want string
	}{
		"metadata":  {GetTableResponse{MetadataLocation: "s3://b/ns/t-1/metadata/v2.metadata.json", WarehouseLocation: "s3://b/ns/t-0"}, "s3://b/ns/t-1"},
		"warehouse": {GetTableResponse{WarehouseLocation: "s3://b/ns/t-0/"}, "s3://b/ns/t-0"},
		"legacy":    {GetTableResponse{}, "s3://b/ns/t"},
		// A metadata file at metadata/ under the bucket names no table
		// directory; the bucket root holds every table's files.
		"bucket root": {GetTableResponse{MetadataLocation: "s3://b/metadata/custom.json"}, "s3://b/ns/t"},
		"dataset":     {GetTableResponse{MetadataLocation: "s3://b/ns/vectors"}, "s3://b/ns/vectors"},
		"lance":       {GetTableResponse{Format: FormatLance, MetadataLocation: "s3://b/metadata/t"}, "s3://b/metadata/t"},
	} {
		if got := TableLocation(tc.resp, "b", []string{"ns"}, "t"); got != tc.want {
			t.Errorf("%s: TableLocation = %q, want %q", name, got, tc.want)
		}
	}
}
