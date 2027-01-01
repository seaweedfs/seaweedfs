package app

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

// userFormCase opens the edit form on Actions, or the create form without them,
// then picks Permissions on Buckets (none: all buckets) if any, and saves.
type userFormCase struct {
	Actions     []string `json:"actions,omitempty"`
	Permissions []string `json:"permissions,omitempty"`
	Buckets     []string `json:"buckets,omitempty"`
	Policies    []string `json:"policies,omitempty"` // attached ones
	Listed      []string `json:"listed,omitempty"`   // that the form has to choose from
	Slow        []string `json:"slow,omitempty"`     // the same, in a list that loads after the page
}

type userFormResult struct {
	Saved    []string `json:"saved"`
	Policies []string `json:"policies"`
	Shown    struct {
		Permissions []string `json:"permissions"`
		Buckets     []string `json:"buckets"`
	} `json:"shown"`
	Alerts []string `json:"alerts"`
}

func runUserForm(t *testing.T, cases []userFormCase) []userFormResult {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	var page bytes.Buffer
	if err := ObjectStoreUsers(dash.ObjectStoreUsersData{}).Render(context.Background(), &page); err != nil {
		t.Fatalf("render users page: %v", err)
	}
	input, err := json.Marshal(map[string]any{
		"page": page.String(),
		"buckets": []map[string]string{
			{"type": "s3", "name": "photos"}, {"type": "s3", "name": "logs"},
			{"type": "s3tables", "name": "sales"}, {"type": "s3tables", "name": "hr"},
		},
		"cases": cases,
	})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(node, "testdata/user_form.js")
	cmd.Stdin = bytes.NewReader(input)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("run the form: %v", err)
	}
	var results []userFormResult
	if err := json.Unmarshal(out, &results); err != nil || len(results) != len(cases) {
		t.Fatalf("%d results for %d cases, %v: %s", len(results), len(cases), err, out)
	}
	return results
}

func sameActions(got, want []string) bool {
	got, want = slices.Clone(got), slices.Clone(want)
	slices.Sort(got)
	slices.Sort(want)
	return slices.Equal(got, want)
}

func TestUserFormSavesPermissionsOnSelectedBuckets(t *testing.T) {
	tests := []struct {
		form userFormCase
		want []string
	}{
		{userFormCase{Permissions: []string{"S3TablesAdmin"}, Buckets: []string{"s3tables:sales"}},
			[]string{"s3tables:*:sales"}},
		{userFormCase{Permissions: []string{"Read", "S3TablesAdmin", "GetTable"}, Buckets: []string{"s3:photos", "s3tables:sales", "s3tables:hr"}},
			[]string{"Read:photos", "s3tables:*:sales", "s3tables:*:hr", "s3tables:GetTable:sales", "s3tables:GetTable:hr"}},
		{userFormCase{Permissions: []string{"Admin", "S3TablesAdmin"}, Buckets: []string{"s3:photos"}},
			[]string{"Admin:photos"}},
		{userFormCase{Permissions: []string{"S3TablesAdmin"}, Buckets: []string{"s3:photos"}}, nil},
		{userFormCase{Permissions: []string{"Admin", "S3TablesAdmin", "Read", "GetTable"}},
			[]string{"Admin", "s3tables:*", "Read", "s3tables:GetTable"}},
		// An existing user that gets limited to one table bucket.
		{userFormCase{Actions: []string{"s3tables:*"}, Permissions: []string{"S3TablesAdmin"}, Buckets: []string{"s3tables:sales"}},
			[]string{"s3tables:*:sales"}},
	}
	var cases []userFormCase
	for _, tt := range tests {
		cases = append(cases, tt.form)
	}
	for i, got := range runUserForm(t, cases) {
		if !sameActions(got.Saved, tests[i].want) {
			t.Errorf("%+v saves %q, want %q", tests[i].form, got.Saved, tests[i].want)
		}
		if (len(tests[i].want) == 0) != (len(got.Alerts) > 0) {
			t.Errorf("%+v alerts %q", tests[i].form, got.Alerts)
		}
	}
}

// Saving the edit form without a change keeps every action as it is stored.
func TestUserFormKeepsStoredActions(t *testing.T) {
	var cases []userFormCase
	for _, actions := range [][]string{
		{"Admin"},
		{"*"},
		{"Read", "Write"},
		{"Read:photos", "Write:photos"},
		{"Read:photos", "Write:logs"},
		{"Admin:photos", "Admin:logs"},
		{"Admin:sales"},
		{"Read:photos/2026/*"},
		{"Read:photo*", "*:a*", "Admin:*-prod"},
		{"Read:"},
		{"Read", "Write:photos"},
		{"Admin", "Read:photos", "s3tables:*:sales"},
		{"s3tables:*"},
		{"s3tables:*:sales"},
		{"s3tables:*:sales", "s3tables:*:hr", "s3tables:GetTable:sales", "s3tables:GetTable:hr"},
		{"s3tables:*:sales", "s3tables:GetTable:hr"},
		{"s3tables:*:sales", "Read:photos"},
		{"s3tables:*:sales", "Read"},
		{"s3tables:*:not-listed"},
		{"s3tables:*:sal*"},
		{"s3tables:GetTable"},
		{"s3tables:GetTable:sales"},
		{"s3tables:UpdateTable:sales"},
		{"s3tables:Get*"},
		// Close to what the form writes, but not the same grant.
		{"s3tables:*:"},
		{"s3tables:GetTable:"},
		{"s3tables:Admin"},
		{"s3tables:Read"},
		{"s3tables:Read:sales"},
		{"s3tables:S3TablesAdmin"},
		{"s3tables:S3TablesAdmin:sales"},
		{"S3TablesAdmin"},
		{"GetTable"},
		{"GetTable:photos"},
		{"s3:*"},
		{"s3:GetObject"},
		{"s3vectors:*"},
		{"s3vectors:QueryVectors:sales"},
		{"iam:*"},
		{"iam:CreateUser:arn:aws:iam:::user/new"},
		{"Read:arn:aws:s3:::photos/*"},
		{"arn:aws:s3:::photos"},
	} {
		cases = append(cases, userFormCase{Actions: actions})
	}
	for i, got := range runUserForm(t, cases) {
		if !sameActions(got.Saved, cases[i].Actions) {
			t.Errorf("%q is saved as %q, alerts %q", cases[i].Actions, got.Saved, got.Alerts)
		}
	}
}

func TestUserFormShowsS3TablesAdminOfBuckets(t *testing.T) {
	got := runUserForm(t, []userFormCase{{Actions: []string{"s3tables:*:sales", "s3tables:*:hr"}}})[0]
	if !slices.Equal(got.Shown.Permissions, []string{"S3TablesAdmin"}) || !slices.Equal(got.Shown.Buckets, []string{"s3tables:sales", "s3tables:hr"}) {
		t.Errorf("edit form shows %q on %q", got.Shown.Permissions, got.Shown.Buckets)
	}
}

// Saving the edit form without a change keeps the attached policies that it has no option for, and
// does not attach those of the user edited before.
func TestUserFormKeepsAttachedPolicies(t *testing.T) {
	cases := []userFormCase{
		{Policies: []string{"listed"}, Listed: []string{"listed", "other"}},
		{Policies: []string{"listed", "elsewhere"}, Listed: []string{"listed", "other"}},
		{Policies: []string{"elsewhere"}},
		{Listed: []string{"listed", "other"}},
		{Policies: []string{"listed", "elsewhere"}, Slow: []string{"listed", "other"}},
	}
	for i := range cases {
		cases[i].Actions = []string{"Read"}
	}
	for i, got := range runUserForm(t, cases) {
		if !sameActions(got.Policies, cases[i].Policies) {
			t.Errorf("case %d: policies %q are saved as %q, alerts %q", i, cases[i].Policies, got.Policies, got.Alerts)
		}
	}
}
