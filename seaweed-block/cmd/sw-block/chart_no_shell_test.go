package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const chartBlockImage, chartCSIImage = "ghcr.io/seaweedfs/seaweed-block", "ghcr.io/seaweedfs/seaweed-block-csi"

func pinnedBlockmaster(v map[string]any) {
	v["blockmaster"].(map[string]any)["nodeSelector"] = map[string]any{"kubernetes.io/hostname": "n1"}
}

// chartContainers renders a template of the chart and returns the containers
// of its pods by name, first containers too.
func chartContainers(t *testing.T, name string, edit func(map[string]any)) map[string]map[string]any {
	t.Helper()
	all := map[string]map[string]any{}
	for _, doc := range renderChartTemplate(t, name, edit) {
		spec, _ := doc["spec"].(map[string]any)
		template, _ := spec["template"].(map[string]any)
		pod, _ := template["spec"].(map[string]any)
		for _, list := range []string{"initContainers", "containers"} {
			containers, _ := pod[list].([]any)
			for _, c := range containers {
				c := c.(map[string]any)
				all[c["name"].(string)] = c
			}
		}
	}
	return all
}

func stringsOf(v any) (out []string) {
	list, _ := v.([]any)
	for _, s := range list {
		out = append(out, fmt.Sprint(s))
	}
	return out
}

// The chart prepares blockmaster's directory with our own program in our own
// image: no shell, and no image of another registry.
func TestTheChartPreparesBlockmastersDirectoryWithoutAShell(t *testing.T) {
	containers := chartContainers(t, "blockmaster.yaml", pinnedBlockmaster)
	if containers["blockmaster"] == nil {
		t.Fatal("no container blockmaster")
	}
	image, prepared := containers["blockmaster"]["image"], 0
	for name, c := range containers {
		if c["image"] != image {
			t.Errorf("container %s has the image %v, blockmaster has %v", name, c["image"], image)
		}
		command := stringsOf(c["command"])
		if len(command) != 1 || !strings.HasPrefix(command[0], "/usr/local/bin/") {
			t.Errorf("container %s starts %q, not a program of ours", name, command)
		}
		// The mounted directory alone: blockmaster makes its two stores in it itself.
		want := []string{"prepare-dir", "--base", "/var/lib/sw-block", "--path", "/var/lib/sw-block", "--owner", "65532:65532"}
		if slices.Equal(command, []string{"/usr/local/bin/sw-block"}) && slices.Equal(stringsOf(c["args"]), want) &&
			fmt.Sprint(c["securityContext"]) == "map[runAsUser:0]" {
			prepared++
		}
	}
	if prepared != 1 {
		t.Errorf("%d containers prepare blockmaster's directory, want 1", prepared)
	}
}

// The second image is gone. A values file that still sets it is refused by
// name, so nobody believes that their copy of it is in use.
func TestTheChartRefusesTheOldPermissionsImage(t *testing.T) {
	values, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, no := range []string{"busybox", "statePermissionsImage"} {
		if strings.Contains(string(values), no) {
			t.Errorf("the default values still name %q", no)
		}
	}
	_, refused := renderChart(t, "blockmaster.yaml", func(v map[string]any) {
		pinnedBlockmaster(v)
		v["blockmaster"].(map[string]any)["statePermissionsImage"] = map[string]any{"repository": "mirror.example/busybox", "tag": "1.36"}
	}, nil)
	if !strings.Contains(refused, "blockmaster.statePermissionsImage") {
		t.Errorf("refused: %q; want a refusal that names blockmaster.statePermissionsImage", refused)
	}
}

// A chart and the images it starts belong together: by default it names the
// version tag of its own release, never a tag that moves. A tag or a digest
// in the values wins.
func TestTheChartsDefaultImagesAreThoseOfItsRelease(t *testing.T) {
	chart, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	_, version, _ := strings.Cut(string(chart), "\nappVersion:")
	version, _, _ = strings.Cut(version, "\n")
	version = strings.Trim(version, " \r\"")
	if !regexp.MustCompile(`^\d+\.\d+\.\d+(-[0-9A-Za-z.]+)?$`).MatchString(version) {
		t.Errorf("appVersion %q is no version of a release", version)
	}
	images := func(edit func(map[string]any)) (block, launched, csi string) {
		t.Helper()
		master := chartContainers(t, "blockmaster.yaml", func(v map[string]any) { pinnedBlockmaster(v); edit(v) })["blockmaster"]
		for _, a := range stringsOf(master["args"]) {
			if i, ok := strings.CutPrefix(a, "--launcher-image="); ok {
				launched = i
			}
		}
		for _, c := range chartContainers(t, "csi-node.yaml", edit) {
			if i := fmt.Sprint(c["image"]); strings.HasPrefix(i, chartCSIImage) {
				csi = i
			}
		}
		return fmt.Sprint(master["image"]), launched, csi
	}
	set := func(key, value string) func(map[string]any) {
		return func(v map[string]any) {
			v["image"].(map[string]any)[key], v["csiImage"].(map[string]any)[key] = value, value
		}
	}
	for _, c := range []struct {
		name, end string
		edit      func(map[string]any)
	}{
		{"default", ":v" + version, func(map[string]any) {}},
		{"a release", ":v9.9.9", func(v map[string]any) { v["test appVersion"] = "9.9.9" }},
		{"a candidate", ":v9.9.9-rc.1", func(v map[string]any) { v["test appVersion"] = "9.9.9-rc.1" }},
		{"a tag", ":v9.9.9", set("tag", "v9.9.9")},
		{"a digest", "@sha256:0123", set("digest", "sha256:0123")},
	} {
		if block, launched, csi := images(c.edit); block != chartBlockImage+c.end || launched != block || csi != chartCSIImage+c.end {
			t.Errorf("%s: images %s, launched %s, %s; want them to end in %s", c.name, block, launched, csi, c.end)
		}
	}
}

// Generated values name an image only when the caller does. Otherwise the
// chart's default holds: the program names no image of its own.
func TestGeneratedHelmValuesLeaveTheImagesToTheChart(t *testing.T) {
	old := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide})
	defer func() { opsGenerateHelmValuesRunCommand = old }()
	generate := func(extra ...string) map[string]any {
		t.Helper()
		var stdout, stderr bytes.Buffer
		path := filepath.Join(t.TempDir(), "values.yaml")
		if exit := run(append([]string{"ops", "generate-helm-values", "--out", path, "--target-node", "node-b", "--node-limit", "1"}, extra...), &stdout, &stderr); exit != 0 {
			t.Fatalf("exit %d: %s", exit, stderr.String())
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		values := map[string]any{}
		if err := yaml.Unmarshal(b, &values); err != nil {
			t.Fatal(err)
		}
		return values
	}
	values := generate()
	for _, key := range []string{"image", "csiImage"} {
		if v, there := values[key]; there {
			t.Errorf("without --image and --csi-image the values set %s: %v", key, v)
		}
	}
	values = generate("--image", "mirror.example/block:v9.9.9", "--csi-image", "mirror.example/csi:v9.9.9")
	for key, repository := range map[string]string{"image": "mirror.example/block", "csiImage": "mirror.example/csi"} {
		if v, _ := values[key].(map[string]any); v["repository"] != repository || v["tag"] != "v9.9.9" {
			t.Errorf("%s: %v, want %s:v9.9.9", key, values[key], repository)
		}
	}
}
