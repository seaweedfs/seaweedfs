package command

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestMetadataLogGap(t *testing.T) {
	logStart := time.Date(2026, 11, 30, 3, 7, 0, 0, time.UTC)
	logs := map[string][]*filer_pb.Entry{
		filer.SystemLogDir: {
			{Name: "2026-12-01", IsDirectory: true},
			{Name: "2026-11-30", IsDirectory: true},
			{Name: "2026-11-29", IsDirectory: true},
			{Name: "not-a-day", IsDirectory: true},
		},
		filer.SystemLogDir + "/2026-11-29": {},
		filer.SystemLogDir + "/2026-11-30": {
			{Name: "05-00.0000000a"},
			{Name: "03-07.0000000b"},
		},
	}
	child := func(name string, commitTsNs int64, mtime time.Time) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, CommitTsNs: commitTsNs, Attributes: &filer_pb.FuseAttributes{Mtime: mtime.Unix()}}
	}
	before, after := logStart.Add(-time.Hour), logStart.Add(time.Hour)

	tests := []struct {
		name       string
		dirs       map[string][]*filer_pb.Entry
		sourcePath string
		exclude    []string
		offsetTsNs int64
		want       string
	}{
		{name: "no metadata log", dirs: map[string][]*filer_pb.Entry{"/buckets": {child("old", before.UnixNano(), before)}}, sourcePath: "/buckets"},
		{name: "position inside the log", offsetTsNs: after.UnixNano()},
		{name: "position at the oldest file", offsetTsNs: logStart.UnixNano()},
		{name: "position before the log", offsetTsNs: before.UnixNano(), want: "after the saved sync position 2026-11-30T02:07:00Z"},
		{name: "position before a file whose TTL ran out", dirs: map[string][]*filer_pb.Entry{filer.SystemLogDir + "/2026-11-30": {
			{Name: "03-07.0000000b", Attributes: &filer_pb.FuseAttributes{Crtime: logStart.Unix()}},
			{Name: "05-00.0000000a", Attributes: &filer_pb.FuseAttributes{Crtime: logStart.Add(2 * time.Hour).Unix(), TtlSec: 3600}},
		}}, offsetTsNs: after.UnixNano(), want: "changes made between 2026-11-30T04:07:00Z and "},
		{name: "every kept day expired", dirs: map[string][]*filer_pb.Entry{filer.SystemLogDir: {{Name: "2026-11-29", IsDirectory: true}}}, offsetTsNs: after.UnixNano(), want: "after the saved sync position 2026-11-30T04:07:00Z"},
		{name: "fresh sync, every entry in the log", dirs: map[string][]*filer_pb.Entry{"/buckets": {child("recent", after.UnixNano(), before)}}, sourcePath: "/buckets"},
		{name: "fresh sync, entry changed before the log", dirs: map[string][]*filer_pb.Entry{"/buckets": {child("recent", after.UnixNano(), after), child("historical", before.UnixNano(), before)}}, sourcePath: "/buckets", want: "/buckets/historical was last changed at 2026-11-30T02:07:00Z"},
		{name: "fresh sync, entry without commit time", dirs: map[string][]*filer_pb.Entry{"/buckets": {child("historical", 0, before)}}, sourcePath: "/buckets", want: "/buckets/historical"},
		{name: "fresh sync, a file whose TTL ran out after the oldest", dirs: map[string][]*filer_pb.Entry{
			"/buckets": {child("recent", after.UnixNano(), after)},
			filer.SystemLogDir + "/2026-11-30": {
				{Name: "03-07.0000000b", Attributes: &filer_pb.FuseAttributes{Crtime: logStart.Unix()}},
				{Name: "05-00.0000000b", Attributes: &filer_pb.FuseAttributes{Crtime: logStart.Add(2 * time.Hour).Unix(), TtlSec: 3600}},
			}}, sourcePath: "/buckets", want: "changes made between 2026-11-30T03:07:00Z and "},
		{name: "fresh sync of the root skips the log directory", dirs: map[string][]*filer_pb.Entry{"/": {child("topics", before.UnixNano(), before)}}, sourcePath: "/"},
		{name: "fresh sync skips excluded entries", dirs: map[string][]*filer_pb.Entry{"/buckets": {child("archive", before.UnixNano(), before), child("recent", after.UnixNano(), after)}}, sourcePath: "/buckets", exclude: []string{"/buckets/archive"}},
		{name: "fresh sync skips the sync cursors", dirs: map[string][]*filer_pb.Entry{"/etc/seaweedfs": {child("filer_sync", before.UnixNano(), before)}}, sourcePath: "/etc/seaweedfs"},
		{name: "fresh sync skips multipart uploads", dirs: map[string][]*filer_pb.Entry{"/buckets/b": {child(".uploads", before.UnixNano(), before)}}, sourcePath: "/buckets/b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dirs := map[string][]*filer_pb.Entry{}
			if tt.name != "no metadata log" {
				for k, v := range logs {
					dirs[k] = v
				}
			}
			for k, v := range tt.dirs {
				dirs[k] = v
			}
			got, err := metadataLogGap(context.Background(), &verifyTestInnerClient{entriesByDir: dirs}, tt.sourcePath, tt.exclude, tt.offsetTsNs)
			if err != nil {
				t.Fatalf("metadataLogGap: %v", err)
			}
			if tt.want == "" {
				if got != "" {
					t.Fatalf("got gap %q, want none", got)
				}
				return
			}
			if !strings.Contains(got, tt.want) {
				t.Fatalf("got gap %q, want it to mention %q", got, tt.want)
			}
		})
	}
}

func TestExpiredLogSpan(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	fileOf := func(filerId, hhmm string, ttl time.Duration) *filer_pb.Entry {
		created, err := time.Parse("2006-01-02 15:04", "2026-12-01 "+hhmm)
		if err != nil {
			t.Fatal(err)
		}
		return &filer_pb.Entry{Name: strings.ReplaceAll(hhmm, ":", "-") + "." + filerId, Attributes: &filer_pb.FuseAttributes{Crtime: created.Add(30 * time.Second).Unix(), TtlSec: int32(ttl.Seconds())}}
	}
	file := func(hhmm string, ttl time.Duration) *filer_pb.Entry { return fileOf("0000000a", hhmm, ttl) }
	at := func(hhmm string) int64 {
		ts, err := time.Parse("2006-01-02 15:04", "2026-12-01 "+hhmm)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixNano()
	}
	tests := []struct {
		name   string
		files  []*filer_pb.Entry
		offset int64
		from   string
	}{
		{name: "steady TTL", files: []*filer_pb.Entry{file("11:10", time.Hour), file("11:30", time.Hour), file("11:50", time.Hour)}, offset: at("11:15")},
		{name: "position in a kept file written after it", files: []*filer_pb.Entry{
			{Name: "10-59.0000000a", Attributes: &filer_pb.FuseAttributes{Crtime: time.Unix(0, at("11:00")).Unix() + 10, TtlSec: 3600}},
			file("11:30", time.Hour),
		}, offset: at("10:59") + int64(50*time.Second)},
		{name: "TTL newly applied, expired after kept files", files: []*filer_pb.Entry{file("09:00", 0), file("09:30", 0), file("11:10", time.Hour)}, offset: at("09:15"), from: "2026-12-01T09:30:30Z"},
		{name: "TTL newly applied, expired after the position", files: []*filer_pb.Entry{file("09:00", 0), file("11:10", time.Hour)}, offset: at("10:00"), from: "2026-12-01T10:00:00Z"},
		{name: "TTL newly applied, nothing expired yet", files: []*filer_pb.Entry{file("10:30", 0), file("11:02", 0), file("11:10", time.Hour), file("11:50", time.Hour)}, offset: at("10:45")},
		{name: "TTL shortened", files: []*filer_pb.Entry{file("09:00", 7*24*time.Hour), file("11:20", time.Hour)}, offset: at("09:30"), from: "2026-12-01T09:30:00Z"},
		{name: "another filer's newer file does not hide an expired span", files: []*filer_pb.Entry{
			fileOf("0000000b", "09:00", 0), fileOf("0000000a", "11:00", 0), fileOf("0000000b", "11:10", time.Hour),
		}, offset: at("09:15"), from: "2026-12-01T09:15:00Z"},
		{name: "a restarted filer's first file follows the old log", files: []*filer_pb.Entry{
			fileOf("0000000a", "09:00", 0), fileOf("0000000a", "11:05", 0), fileOf("0000000c", "11:10", time.Hour),
		}, offset: at("09:15")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &verifyTestInnerClient{entriesByDir: map[string][]*filer_pb.Entry{filer.SystemLogDir + "/2026-12-01": tt.files}}
			from, to, ttl, err := expiredLogSpan(context.Background(), client, []string{"2026-12-01"}, tt.offset, now)
			if err != nil {
				t.Fatalf("expiredLogSpan: %v", err)
			}
			if tt.from == "" {
				if ttl != 0 {
					t.Fatalf("got span %v..%v, want none", from, to)
				}
				return
			}
			if got := from.UTC().Format(time.RFC3339); got != tt.from || !to.Equal(now.Add(-ttl)) {
				t.Fatalf("got span %s..%v (TTL %v), want it from %s", got, to, ttl, tt.from)
			}
		})
	}
}
