package main

import (
	"strings"
	"testing"
)

// renderBlockmasterGuards renders the chart's blockmaster template with the
// chart's own values.yaml, changed by edit, while lookup answers the
// release's existing blockmaster Deployment with running (nil: none). It
// returns the template's fail message, "" when the render is admitted.
func renderBlockmasterGuards(t *testing.T, edit func(values map[string]any), running map[string]any) string {
	t.Helper()
	_, refused := renderChart(t, "blockmaster.yaml", edit, running)
	return refused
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
	const aboveRefusal = "restartPersistence.stateHostPath is above blockmaster.stateHostPath"
	volumes := func(p string) func(map[string]any) {
		return func(v map[string]any) { pinned(v); section(v, "restartPersistence")["stateHostPath"] = p }
	}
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
		{"volumes path above the master's (v1.1.0's default base)", volumes("/var/lib/sw-block/k8s"), nil, aboveRefusal},
		{"volumes path above the master's, trailing slash", volumes("/var/lib/sw-block/k8s/"), nil, aboveRefusal},
		{"volumes path is the root", volumes("/"), nil, aboveRefusal},
		{"volumes path equal to the master's (kept v1.1.0 layout)", volumes("/var/lib/sw-block/k8s/master"), nil, ""},
		{"volumes path empty (beside the master's)", volumes(""), nil, ""},
		{"volumes path above the master's once cleaned", volumes("/var/lib/sw-block/k8s/x/.."), nil, aboveRefusal},
		{"volumes path beside the master's, a common name prefix", volumes("/var/lib/sw-block/k8s/mast"), nil, ""},
		{"volumes path below the master's", volumes("/var/lib/sw-block/k8s/master/volumes"), nil, ""},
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
