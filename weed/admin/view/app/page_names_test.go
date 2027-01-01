package app

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/a-h/templ"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

// Names that workers and clients choose are shown as text on the pages that a
// script fills in.
func TestPagesFilledByScriptShowNamesAsText(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not installed")
	}
	escape := escapeHtmlScript(t)

	const name = `<u class="x">name</u>`
	type object = map[string]any
	for page, tc := range map[string]struct {
		component templ.Component
		definedIn string
		run       string
		answers   object
		filled    map[string]int // element: how many names it shows
	}{
		"worker lane": {
			component: PluginLane("plugin", "default"), definedIn: "renderWorkers",
			answers: object{
				"/api/plugin/scheduler-status": object{"scheduler": object{"current_phase": name, "current_job_type": name, "job_types": []object{{"job_type": name}}}},
				"/api/plugin/scheduler-states": []object{{"lane": "default", "job_type": name, "last_run_status": name}},
				"/api/plugin/workers":          []object{{"WorkerID": name, "Address": name, "Capabilities": object{name: object{}}}},
			},
			filled: map[string]int{"plugin-lane-scheduler-status": 3, "plugin-lane-job-types": 2, "plugin-lane-workers": 3},
		},
		"worker lane that cannot load": {
			component: PluginLane("plugin", "default"), definedIn: "renderWorkers",
			filled: map[string]int{"plugin-lane-scheduler-status": 0, "plugin-lane-job-types": 0, "plugin-lane-workers": 0},
		},
		"topics": {
			component: Topics(dash.TopicsData{}), definedIn: "loadTopicDetails", run: "loadTopicDetails('a')",
			answers: object{"/admin/topics/": object{"name": name, "created": name, "retention": object{"enabled": true, "value": name, "unit": name}}},
			filled:  map[string]int{"details-a": 4},
		},
		"policies": {
			component: Policies(dash.PoliciesData{}), definedIn: "displayPolicyDetails",
			run:    "viewPolicy('a')",
			filled: map[string]int{"viewPolicyContent": 0},
		},
	} {
		t.Run(page, func(t *testing.T) {
			var html bytes.Buffer
			if err := tc.component.Render(context.Background(), &html); err != nil {
				t.Fatal(err)
			}
			answers := tc.answers
			if answers == nil {
				answers = object{}
			}
			input, err := json.Marshal(object{
				"page": html.String(), "escapeHtml": escape, "answers": answers,
				"call": object{"defined_in": tc.definedIn, "run": tc.run},
			})
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(node, "testdata/page_names.js")
			cmd.Stdin = bytes.NewReader(input)
			cmd.Stderr = os.Stderr
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("run the page: %v", err)
			}
			var inserted map[string]string
			if err := json.Unmarshal(out, &inserted); err != nil {
				t.Fatal(err)
			}
			for element, names := range tc.filled {
				got := inserted[element]
				if strings.Contains(got, "<u ") || strings.Contains(got, "<u>") {
					t.Errorf("%s: a name is inserted as HTML: %s", element, got)
				}
				if n := strings.Count(got, "&lt;u class=&quot;x&quot;&gt;name&lt;/u&gt;"); n != names {
					t.Errorf("%s: shows %d names, want %d: %s", element, n, names, got)
				}
				if names == 0 && !strings.Contains(got, "&lt;u&gt;no answer&lt;/u&gt;") {
					t.Errorf("%s: the error is not shown: %s", element, got)
				}
			}
		})
	}
}

// escapeHtmlScript returns the function that the pages take from admin.js.
func escapeHtmlScript(t *testing.T) string {
	t.Helper()
	script, err := os.ReadFile("../../static/js/admin.js")
	if err != nil {
		t.Fatal(err)
	}
	_, escape, found := strings.Cut(string(script), "\nfunction escapeHtml(")
	escape, _, closed := strings.Cut(escape, "\n}\n")
	if !found || !closed {
		t.Fatal("no escapeHtml in admin.js")
	}
	return "function escapeHtml(" + escape + "\n}"
}
