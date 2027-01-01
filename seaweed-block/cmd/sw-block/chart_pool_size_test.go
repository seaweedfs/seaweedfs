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

// clusterSpecPool renders the cluster spec and returns its first node's pool.
func clusterSpecPool(t *testing.T, edit func(node map[string]any)) map[string]any {
	t.Helper()
	nodes, refused := clusterSpecNodes(t, edit)
	if refused != "" {
		t.Fatalf("refused: %s", refused)
	}
	return nodes[0]["pools"].([]any)[0].(map[string]any)
}

// A node's pool is free up to its totalBytes, unless freeBytes says otherwise.
// A fixed default for freeBytes kept a larger pool at 1 GiB, and blockmaster
// refuses a smaller one: more free than total.
func TestChartPoolIsFreeUpToTotalBytes(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		total, free, wantAll, wantBe int // -1 = not set
	}{
		{"neither", -1, -1, 1 << 30, 1 << 30},
		{"a larger pool", 5 << 30, -1, 5 << 30, 5 << 30},
		{"a smaller pool", 1 << 29, -1, 1 << 29, 1 << 29},
		{"a node that takes no new volume", 5 << 30, 0, 5 << 30, 0},
		{"both", 5 << 30, 2 << 30, 5 << 30, 2 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := clusterSpecPool(t, func(n map[string]any) {
				delete(n, "totalBytes")
				delete(n, "freeBytes")
				if tc.total >= 0 {
					n["totalBytes"] = tc.total
				}
				if tc.free >= 0 {
					n["freeBytes"] = tc.free
				}
			})
			if pool["total_bytes"] != tc.wantAll || pool["free_bytes"] != tc.wantBe {
				t.Fatalf("total %v free %v, want %d and %d", pool["total_bytes"], pool["free_bytes"], tc.wantAll, tc.wantBe)
			}
		})
	}
}

// blockmaster reads the cluster spec only at its start. An upgrade that
// changes blockNodes changes its pod template, so Kubernetes starts it again;
// one that changes nothing there does not.
func TestChartStartsBlockmasterAgainWhenBlockNodesChange(t *testing.T) {
	podTemplate := func(edit func(v map[string]any)) string {
		docs, refused := renderChart(t, "blockmaster.yaml", func(v map[string]any) {
			v["blockmaster"].(map[string]any)["nodeSelector"] = map[string]any{"kubernetes.io/hostname": "n1"}
			edit(v)
		}, nil)
		if refused != "" {
			t.Fatalf("refused: %s", refused)
		}
		for _, d := range docs {
			if d["kind"] == "Deployment" {
				b, err := yaml.Marshal(d["spec"].(map[string]any)["template"])
				if err != nil {
					t.Fatal(err)
				}
				return string(b)
			}
		}
		t.Fatal("no Deployment")
		return ""
	}
	before := podTemplate(func(map[string]any) {})
	if podTemplate(func(v map[string]any) { v["storageClass"].(map[string]any)["name"] = "other" }) != before {
		t.Fatal("a StorageClass name changes blockmaster's pod template")
	}
	if podTemplate(func(v map[string]any) {
		v["blockNodes"].([]any)[0].(map[string]any)["totalBytes"] = 5 << 30
	}) == before {
		t.Fatal("a new pool size leaves blockmaster's pod template as it was")
	}
	if podTemplate(func(v map[string]any) {
		v["blockNodes"] = append(v["blockNodes"].([]any), map[string]any{"name": "n2", "internalIP": "192.0.2.12"})
	}) == before {
		t.Fatal("a new node leaves blockmaster's pod template as it was")
	}
}

// The generated values use the keys that the chart reads: what --pool-size
// gives is the size of every node's pool in the cluster spec. Without it the
// command says what does not fit.
func TestOpsGenerateHelmValuesPoolSizeReachesTheClusterSpec(t *testing.T) {
	old := opsGenerateHelmValuesRunCommand
	defer func() { opsGenerateHelmValuesRunCommand = old }()
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide})
	generate := func(args ...string) (values, stdout, stderr string, code int) {
		out := filepath.Join(t.TempDir(), "values.yaml")
		var o, e bytes.Buffer
		code = run(append([]string{"ops", "generate-helm-values", "--out", out}, args...), &o, &e)
		b, err := os.ReadFile(out)
		if err != nil && code == ops.VolumeStatusExitOK {
			t.Fatal(err)
		}
		return string(b), o.String(), e.String(), code
	}
	const warning = "warning=a volume larger than 1GiB gets no replica"
	for _, tc := range []struct {
		args []string
		want int
	}{
		{nil, 1 << 30},
		{[]string{"--pool-size", "500GiB"}, 500 << 30},
		{[]string{"--pool-size", "2TiB"}, 2 << 40},
	} {
		raw, stdout, stderr, code := generate(tc.args...)
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("%v: exit %d: %s", tc.args, code, stderr)
		}
		if got := strings.Contains(stdout, warning); got != (tc.args == nil) {
			t.Errorf("%v: warning printed: %t\n%s", tc.args, got, stdout)
		}
		var values map[string]any
		if err := yaml.Unmarshal([]byte(raw), &values); err != nil {
			t.Fatal(err)
		}
		nodes := values["blockNodes"].([]any)
		if len(nodes) < 2 {
			t.Fatalf("%d nodes", len(nodes))
		}
		for _, n := range nodes {
			pool := clusterSpecPool(t, func(into map[string]any) {
				clear(into)
				for k, v := range n.(map[string]any) {
					into[k] = v
				}
			})
			if pool["total_bytes"] != tc.want || pool["free_bytes"] != tc.want {
				t.Errorf("%v: %v: total %v free %v, want %d", tc.args, n.(map[string]any)["name"], pool["total_bytes"], pool["free_bytes"], tc.want)
			}
		}
	}
	if _, _, stderr, code := generate("--pool-size", "lots"); code != ops.VolumeStatusExitInvalid || !strings.Contains(stderr, `invalid --pool-size "lots"`) {
		t.Errorf("--pool-size lots: exit %d: %s", code, stderr)
	}
}
