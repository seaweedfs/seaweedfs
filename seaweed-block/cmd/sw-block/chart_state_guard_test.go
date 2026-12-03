package main

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"text/template"

	"gopkg.in/yaml.v3"
)

// renderBlockmasterGuards executes the guard block at the head of the chart's
// blockmaster template (everything before its first manifest) with the
// chart's own values.yaml, changed by edit, and the Helm functions it uses:
// fail, default, dict and lookup, whose answer for the release's existing
// blockmaster Deployment is running (nil: none). It returns the template's
// fail message, "" when the render is admitted.
func renderBlockmasterGuards(t *testing.T, edit func(values map[string]any), running map[string]any) string {
	t.Helper()
	chart := filepath.Join("..", "..", "charts", "seaweed-block")
	raw, err := os.ReadFile(filepath.Join(chart, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	values := map[string]any{}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	edit(values)
	tmpl, err := os.ReadFile(filepath.Join(chart, "templates", "blockmaster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	head, _, found := strings.Cut(string(tmpl), "apiVersion: apps/v1")
	if !found || !strings.Contains(head, "lookup") {
		t.Fatal("the blockmaster template's guard block was not found before its Deployment")
	}
	funcs := template.FuncMap{
		"fail": func(msg string) (string, error) { return "", &templateFail{msg} },
		"dict": func() map[string]any { return map[string]any{} },
		"default": func(d any, given ...any) any {
			if len(given) == 0 || given[0] == nil {
				return d
			}
			if v := reflect.ValueOf(given[0]); (v.Kind() == reflect.Map || v.Kind() == reflect.Slice || v.Kind() == reflect.String) && v.Len() == 0 {
				return d
			}
			return given[0]
		},
		"lookup": func(apiVersion, kind, namespace, name string) map[string]any {
			if apiVersion != "apps/v1" || kind != "Deployment" || namespace != "sw" || name != "sw-blockmaster" || running == nil {
				return map[string]any{} // Helm answers an absent object with an empty map
			}
			return running
		},
	}
	tp, err := template.New("blockmaster").Funcs(funcs).Parse(head)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	err = tp.Execute(&out, map[string]any{"Values": values, "Release": map[string]any{"Namespace": "sw"}})
	var f *templateFail
	if errors.As(err, &f) {
		return f.msg
	}
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	return ""
}

type templateFail struct{ msg string }

func (f *templateFail) Error() string { return f.msg }

func blockmasterDeploymentWith(volume map[string]any) map[string]any {
	return map[string]any{"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
		"volumes": []any{map[string]any{"name": "tls", "secret": map[string]any{}}, volume}}}}}
}

// The chart's state-path guards, rendered: a state path needs blockmaster
// pinned by hostname (none, or a broader selector, is refused); an existing
// release whose blockmaster runs with ephemeral state is not switched to a
// state path without the acknowledgement; a release already on a state path,
// or one that stays ephemeral, is admitted.
func TestChartStatePathGuardsRender(t *testing.T) {
	section := func(v map[string]any, k string) map[string]any { return v[k].(map[string]any) }
	pinned := func(v map[string]any) {
		section(v, "blockmaster")["nodeSelector"] = map[string]any{"kubernetes.io/hostname": "n1"}
	}
	ephemeralRun := blockmasterDeploymentWith(map[string]any{"name": "state", "emptyDir": map[string]any{}})
	hostPathRun := blockmasterDeploymentWith(map[string]any{"name": "state", "hostPath": map[string]any{"path": "/var/lib/sw-block/k8s"}})
	const hostnameRefusal, ackRefusal = "set blockmaster.nodeSelector.kubernetes.io/hostname", "set restartPersistence.acknowledgeEphemeralDataLoss=true"
	for _, c := range []struct {
		name    string
		edit    func(map[string]any)
		running map[string]any
		want    string
	}{
		{"default values, no selector", func(map[string]any) {}, nil, hostnameRefusal},
		{"a broader selector", func(v map[string]any) {
			section(v, "blockmaster")["nodeSelector"] = map[string]any{"kubernetes.io/os": "linux"}
		}, nil, hostnameRefusal},
		{"pinned by hostname, new release", pinned, nil, ""},
		{"pinned, over an ephemeral release, no acknowledgement", pinned, ephemeralRun, ackRefusal},
		{"pinned, over an ephemeral release, acknowledged", func(v map[string]any) {
			pinned(v)
			section(v, "restartPersistence")["acknowledgeEphemeralDataLoss"] = true
		}, ephemeralRun, ""},
		{"pinned, over a release already on a state path", pinned, hostPathRun, ""},
		{"ephemeral stays ephemeral", func(v map[string]any) {
			section(v, "blockmaster")["stateHostPath"] = ""
			section(v, "blockmaster")["nodeSelector"] = map[string]any{"kubernetes.io/os": "linux"}
		}, ephemeralRun, ""},
	} {
		got := renderBlockmasterGuards(t, c.edit, c.running)
		if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
			t.Errorf("%s: render refused %q, want %q", c.name, got, c.want)
		}
	}
}
