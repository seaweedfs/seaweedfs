package shell

import (
	"bytes"
	"strings"
	"testing"
)

// fs.tree returned success with the totals of what it could read when a
// directory below failed to list, so a partial tree looked complete. The rest
// is still listed, and the command now fails.
func TestFsTreeFailsWhenADirectoryIsNotListed(t *testing.T) {
	filerServer := newFsDuTestFilerServer()
	filerServer.addFile("/d/a/one", 1)
	filerServer.addFile("/d/b/two", 1)
	filerServer.addFile("/d/c", 1)
	commandEnv, cleanup := newFsTestCommandEnv(t, filerServer)
	defer cleanup()

	const tree = "d\n├──a\n│   └──one\n├──b\n│   └──two\n└──c\n"
	var output bytes.Buffer
	if err := (&commandFsTree{}).Do([]string{"/d"}, commandEnv, &output); err != nil {
		t.Fatalf("fs.tree returned error: %v", err)
	}
	if want := tree + "3 directories, 3 files\n"; output.String() != want {
		t.Fatalf("fs.tree printed\n%s\nwant\n%s", output.String(), want)
	}

	filerServer.failing["/d/a"] = true
	output.Reset()
	err := (&commandFsTree{}).Do([]string{"/d"}, commandEnv, &output)
	if err == nil || !strings.HasPrefix(err.Error(), "list /d/a: ") {
		t.Fatalf("fs.tree returned %v, want the failed listing of /d/a", err)
	}
	if want := strings.Replace(tree, "│   └──one\n", "", 1); output.String() != want {
		t.Fatalf("fs.tree printed\n%s\nwant\n%s", output.String(), want)
	}
}
