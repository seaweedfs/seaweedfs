package dash

import (
	"mime"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestResolveEntryMimePrefersStoredMime(t *testing.T) {
	entry := &filer_pb.Entry{
		Name: "report.txt",
		Attributes: &filer_pb.FuseAttributes{
			Mime: " application/pdf; charset=binary ",
		},
	}

	if got := ResolveEntryMime(entry); got != "application/pdf" {
		t.Fatalf("ResolveEntryMime() = %q, want %q", got, "application/pdf")
	}
}

func TestResolveEntryMimePrefersStoredMimeMalformedParameter(t *testing.T) {
	entry := &filer_pb.Entry{
		Name: "report.txt",
		Attributes: &filer_pb.FuseAttributes{
			Mime: "APPLICATION/PDF; bad",
		},
	}

	if got := ResolveEntryMime(entry); got != "application/pdf" {
		t.Fatalf("ResolveEntryMime() = %q, want %q", got, "application/pdf")
	}
}

func TestResolveEntryMimeFallsBackToFilename(t *testing.T) {
	entry := &filer_pb.Entry{Name: "archive.zip"}

	if got := ResolveEntryMime(entry); got != "application/zip" {
		t.Fatalf("ResolveEntryMime() = %q, want %q", got, "application/zip")
	}
}

func TestResolveEntryMimeReturnsDirectoryMime(t *testing.T) {
	entry := &filer_pb.Entry{
		Name:        "folder",
		IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{
			Mime: "application/json",
		},
	}

	if got := ResolveEntryMime(entry); got != "inode/directory" {
		t.Fatalf("ResolveEntryMime() = %q, want %q", got, "inode/directory")
	}
}

func TestResolveEntryMimeWhitespaceMimeFallsBackToFilename(t *testing.T) {
	entry := &filer_pb.Entry{
		Name: "archive.zip",
		Attributes: &filer_pb.FuseAttributes{
			Mime: "   ",
		},
	}

	if got := ResolveEntryMime(entry); got != "application/zip" {
		t.Fatalf("ResolveEntryMime() = %q, want %q", got, "application/zip")
	}
}

func TestTsFilesAreVideoOutsideTheAdminPages(t *testing.T) {
	if got := mime.TypeByExtension(".ts"); got != "video/mp2t" {
		t.Errorf("the filer serves a .ts file as %q, want %q", got, "video/mp2t")
	}
	if got := ResolveEntryMime(&filer_pb.Entry{Name: "app.ts"}); got != "text/typescript" {
		t.Errorf("ResolveEntryMime() = %q, want %q", got, "text/typescript")
	}
}
