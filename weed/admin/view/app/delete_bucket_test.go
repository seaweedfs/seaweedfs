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
	deleted, removed := "DELETE /api/s3/buckets/b", "DELETE /api/s3/buckets/b/permissions"
	for name, tc := range map[string]struct {
		users       []credential.BucketUser
		confirm     bool
		tableBucket bool
		requests    []string
	}{
		"no user":         {confirm: true, requests: []string{deleted}},
		"yes":             {users: []credential.BucketUser{stored, inFile}, confirm: true, requests: []string{deleted, removed}},
		"no":              {users: []credential.BucketUser{stored}, requests: []string{deleted}},
		"table, no user":  {tableBucket: true, requests: []string{deletedTable}},
		"table, yes":      {users: []credential.BucketUser{stored}, confirm: true, tableBucket: true, requests: []string{deletedTable, removed}},
		"table, no":       {users: []credential.BucketUser{stored}, tableBucket: true, requests: []string{deletedTable}},
		"users of a file": {users: []credential.BucketUser{inFile}, confirm: true, requests: []string{deleted}},
	} {
		t.Run(name, func(t *testing.T) {
			input, err := json.Marshal(map[string]any{"script": string(script), "users": tc.users, "confirm": tc.confirm, "tableBucket": tc.tableBucket})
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
			if got.Reloads != 1 || strings.Contains(text, "picked-meanwhile") {
				t.Errorf("%d reloads, %q", got.Reloads, text)
			}
			if strings.Contains(text, "<u>") {
				t.Errorf("a name is shown as HTML: %q", text)
			}
		})
	}
}
