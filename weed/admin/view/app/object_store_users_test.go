package app

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"strings"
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

	Details map[string]any `json:"details,omitempty"` // what else the server tells of the user
	Answer  map[string]any `json:"answer,omitempty"`  // the user in the answer to the save

	// What changes of the user as it joins the group devs or leaves it.
	Regrouped []map[string]any `json:"regrouped,omitempty"`
}

type userFormResult struct {
	Saved    []string `json:"saved"`
	Policies []string `json:"policies"`
	Shown    struct {
		Permissions []string `json:"permissions"`
		Buckets     []string `json:"buckets"`
		Note        string   `json:"note"`
		Regrouped   []string `json:"regrouped"` // the note after each of these changes
	} `json:"shown"`
	Alerts  []string `json:"alerts"`
	Details string   `json:"details"` // the details dialog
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
		"page": page.String(), "escapeHtml": escapeHtmlScript(t),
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

// The details and the edit form tell which policies apply, and a save tells what still gives access.
func TestUserFormShowsPoliciesAndAccessLeft(t *testing.T) {
	results := runUserForm(t, []userFormCase{
		{Actions: []string{"Read:photos"}},
		{
			Actions: []string{"Read:photos"}, Policies: []string{"attached"},
			Details: map[string]any{
				"policies_decide": true, "inline_policy_names": []string{"<u>own</u>"}, "group_policies": []string{"policy shared of group devs"},
				"policies_error": "no answer",
			},
			Permissions: []string{"Read"}, Buckets: []string{"s3:logs"},
			Answer: map[string]any{
				"access_left":       []map[string]any{{"source": "inline policy <u>own</u>", "actions": []string{"s3:GetObject"}, "buckets": []string{"photos"}}},
				"access_left_error": "no answer",
			},
		},
	})
	if got := results[0]; got.Shown.Note != "" || strings.Contains(got.Details, "alert") || len(got.Alerts) > 0 {
		t.Errorf("user without policies: note %q, alerts %q, details %s", got.Shown.Note, got.Alerts, got.Details)
	}
	got := results[1]
	for shown, parts := range map[string][]string{
		got.Shown.Note:                {"policy attached", "inline policy <u>own</u>", "policy shared of group devs", "no answer"},
		got.Details:                   {"attached", "&lt;u&gt;own&lt;/u&gt;", "policy shared of group devs", "no answer"},
		strings.Join(got.Alerts, " "): {"inline policy &lt;u&gt;own&lt;/u&gt;", "s3:GetObject", "photos", "no answer"},
	} {
		for _, part := range parts {
			if !strings.Contains(shown, part) {
				t.Errorf("%q is not in %q", part, shown)
			}
		}
	}
	if strings.Contains(got.Details+strings.Join(got.Alerts, ""), "<u>") {
		t.Errorf("a name is shown as HTML: %q %q", got.Details, got.Alerts)
	}
}

// The policies of a group count as soon as the user is in it, and not any longer once it is out.
func TestUserFormNoteFollowsTheGroups(t *testing.T) {
	joined := map[string]any{"groups": []string{"devs"}, "policies_decide": true, "group_policies": []string{"policy shared of group devs"}}
	left := map[string]any{"groups": []string{}, "policies_decide": false, "group_policies": []string{}}
	shown := runUserForm(t, []userFormCase{{Actions: []string{"Read"}, Regrouped: []map[string]any{joined, left}}})[0].Shown
	if len(shown.Regrouped) != 2 || shown.Note != "" || !strings.Contains(shown.Regrouped[0], "policy shared of group devs") || shown.Regrouped[1] != "" {
		t.Errorf("the note is %q at first, then %q", shown.Note, shown.Regrouped)
	}
}
