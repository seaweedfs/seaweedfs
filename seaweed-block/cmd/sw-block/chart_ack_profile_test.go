package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"gopkg.in/yaml.v3"
)

// renderedAckProfile is the profile that the rendered blockmaster starts every
// volume with (best-effort when the chart passes none), or the chart's refusal.
func renderedAckProfile(t *testing.T, edit func(values map[string]any)) (profile, refused string) {
	t.Helper()
	text, refused := renderChartText(t, "blockmaster.yaml", func(v map[string]any) {
		v["blockmaster"].(map[string]any)["nodeSelector"] = map[string]any{"kubernetes.io/hostname": "n1"}
		edit(v)
	}, nil)
	if _, rest, ok := strings.Cut(text, "--launcher-replication-ack="); ok {
		profile, _, _ = strings.Cut(rest, `"`)
		return profile, refused
	}
	return "best-effort", refused
}

// The values name the profile the volumes acknowledge writes with. The chart
// renders it or refuses: it never installs best-effort volumes for values that
// say sync-quorum.
func TestChartRendersTheAckProfileOrRefuses(t *testing.T) {
	for _, c := range []struct {
		profile string
		flag    bool
		refused bool
	}{
		{"best-effort", false, false},
		{"best-effort", true, false},
		{"sync-quorum", true, false},
		{"sync-all", true, false},
		{"sync-quorum", false, true},
		{"sync-all", false, true},
	} {
		got, refused := renderedAckProfile(t, func(v map[string]any) {
			v["replication"].(map[string]any)["ackProfile"] = c.profile
			v["compat"].(map[string]any)["launcherReplicationAckFlag"] = c.flag
		})
		if c.refused {
			if !strings.Contains(refused, "requires compat.launcherReplicationAckFlag=true") {
				t.Errorf("%s without the flag: rendered %s, refused %q; want a refusal that names the flag", c.profile, got, refused)
			}
		} else if refused != "" || got != c.profile {
			t.Errorf("%s, flag %t: rendered %s, refused %q", c.profile, c.flag, got, refused)
		}
	}
	// Values that name no profile ask for none.
	if got, refused := renderedAckProfile(t, func(v map[string]any) { delete(v["replication"].(map[string]any), "ackProfile") }); refused != "" || got != "best-effort" {
		t.Errorf("no profile: rendered %s, refused %q", got, refused)
	}
}

// Values generated for a profile install it as they are.
func TestGeneratedHelmValuesInstallTheirAckProfile(t *testing.T) {
	old := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide})
	defer func() { opsGenerateHelmValuesRunCommand = old }()
	for _, profile := range []string{"best-effort", "sync-quorum", "sync-all"} {
		out := filepath.Join(t.TempDir(), "values.yaml")
		var stdout, stderr bytes.Buffer
		if code := run([]string{"ops", "generate-helm-values", "--out", out, "--replication-factor", "3", "--ack-profile", profile}, &stdout, &stderr); code != ops.VolumeStatusExitOK {
			t.Fatalf("%s: exit %d: %s", profile, code, stderr.String())
		}
		if warned := strings.Contains(stdout.String(), "warning=ack profile"); warned != (profile != "best-effort") {
			t.Errorf("%s: warned %t about volumes that run best-effort:\n%s", profile, warned, stdout.String())
		}
		raw, err := os.ReadFile(out)
		if err != nil {
			t.Fatal(err)
		}
		generated := map[string]any{}
		if err := yaml.Unmarshal(raw, &generated); err != nil {
			t.Fatal(err)
		}
		if got, refused := renderedAckProfile(t, func(v map[string]any) { mergeValues(v, generated) }); refused != "" || got != profile {
			t.Errorf("values generated for %s: rendered %s, refused %q", profile, got, refused)
		}
	}
}

// mergeValues lays a values file over the chart's own values, as Helm does.
func mergeValues(values, over map[string]any) {
	for k, v := range over {
		into, isMap := values[k].(map[string]any)
		if from, ok := v.(map[string]any); ok && isMap {
			mergeValues(into, from)
			continue
		}
		values[k] = v
	}
}
