package app

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
)

// The page removes the permissions for a deleted bucket only after a yes.
func TestDeleteBucketOffersToRemovePermissions(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	var script []byte
	for _, name := range []string{"admin.js", "s3tables.js"} {
		content, err := os.ReadFile("../../static/js/" + name)
		if err != nil {
			t.Fatal(err)
		}
		script = append(append(script, content...), '\n')
	}
	stored := credential.BucketUser{Username: "<u>alice</u>", Actions: []string{"Read:b"}}
	inFile := credential.BucketUser{Username: "file", Actions: []string{"Read:b"}, IsStatic: true}
	deletedTable := "DELETE /api/s3tables/buckets?bucket=arn%3Ab"
	deletedFolder, deletedFolders := "DELETE /api/files/delete", "DELETE /api/files/delete-multiple"
	deleted, removed := "DELETE /api/s3/buckets/b", "DELETE /api/s3/buckets/b/permissions"
	for name, tc := range map[string]struct {
		users       []credential.BucketUser
		confirm     bool
		tableBucket bool
		folders     []string // deleted in the file browser
		warning     string
		failing     map[string]string // requests by path, and their error
		failures    []string
		requests    []string
	}{
		"no user":         {confirm: true, requests: []string{deleted}},
		"yes":             {users: []credential.BucketUser{stored, inFile}, confirm: true, requests: []string{deleted, removed}},
		"no":              {users: []credential.BucketUser{stored}, requests: []string{deleted}},
		"table, no user":  {tableBucket: true, requests: []string{deletedTable}},
		"table, yes":      {users: []credential.BucketUser{stored}, confirm: true, tableBucket: true, requests: []string{deletedTable, removed}},
		"table, no":       {users: []credential.BucketUser{stored}, tableBucket: true, requests: []string{deletedTable}},
		"users of a file": {users: []credential.BucketUser{inFile}, confirm: true, requests: []string{deleted}},
		"folder, no user": {folders: []string{"b"}, confirm: true, requests: []string{deletedFolder}},
		"folder, yes":     {folders: []string{"b"}, users: []credential.BucketUser{stored}, confirm: true, requests: []string{deletedFolder, removed}},
		"folder, no":      {folders: []string{"b"}, users: []credential.BucketUser{stored}, requests: []string{deletedFolder}},
		"folders, yes":    {folders: []string{"b", "c"}, users: []credential.BucketUser{stored}, confirm: true, requests: []string{deletedFolders, removed, "DELETE /api/s3/buckets/c/permissions"}},
		"folders, no":     {folders: []string{"b", "c"}, users: []credential.BucketUser{stored}, requests: []string{deletedFolders}},
		"folders, one refused": {folders: []string{"b", "c"}, users: []credential.BucketUser{stored}, confirm: true, requests: []string{deletedFolders, removed, "DELETE /api/s3/buckets/c/permissions"},
			failing: map[string]string{"/api/s3/buckets/c/permissions": "<u>in use</u>"}, failures: []string{`Bucket &quot;c&quot;: &lt;u&gt;in use`}},
		"folders, one without an answer": {folders: []string{"b", "c"}, users: []credential.BucketUser{stored}, confirm: true, requests: []string{deletedFolders, removed, "DELETE /api/s3/buckets/c/permissions"},
			failing: map[string]string{"/api/s3/buckets/b/permissions": "lost"}, failures: []string{`Bucket &quot;b&quot;: Network error`}},
		"folders, users unknown": {folders: []string{"b", "c"}, warning: "Cannot tell", requests: []string{deletedFolders}},
	} {
		t.Run(name, func(t *testing.T) {
			input, err := json.Marshal(map[string]any{"script": string(script), "users": tc.users, "confirm": tc.confirm, "tableBucket": tc.tableBucket, "folders": tc.folders, "warning": tc.warning, "failing": tc.failing})
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(node, "testdata/delete_bucket.js")
			cmd.Stdin = bytes.NewReader(input)
			cmd.Stderr = os.Stderr
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("run the script: %v", err)
			}
			var got struct {
				Requests, Shown []string
				Reloads         int
			}
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.Requests, tc.requests) {
				t.Errorf("requests %q, want %q", got.Requests, tc.requests)
			}
			text := strings.Join(got.Shown, "\n")
			for _, user := range tc.users {
				if !strings.Contains(text, strings.NewReplacer("<", "&lt;", ">", "&gt;").Replace(user.Username)) {
					t.Errorf("%s is not shown in %q", user.Username, text)
				}
			}
			if tc.warning != "" && (!strings.Contains(text, `"b", "c"`) || !strings.Contains(text, tc.warning)) {
				t.Errorf("the buckets and %q are not shown in %q", tc.warning, text)
			}
			for _, failure := range tc.failures {
				if !strings.Contains(text, failure) {
					t.Errorf("%q is not shown in %q", failure, text)
				}
			}
			if got.Reloads != 1 || strings.Contains(text, "picked-meanwhile") {
				t.Errorf("%d reloads, %q", got.Reloads, text)
			}
			if strings.Contains(text, "<u>") {
				t.Errorf("a name is shown as HTML: %q", text)
			}
		})
	}
}
