package scripts_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestReleaseGateRefusesArtifactRootWithWhitespace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash script")
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash not available")
	}
	script := filepath.Join(repoRoot(t), "scripts", "testops-run-protocol-release-gate.sh")
	for _, root := range []string{"/srv/test artifacts", "/srv/test\tartifacts"} {
		artifacts := filepath.Join(t.TempDir(), "gate")
		cmd := exec.Command(bash, script, t.TempDir())
		cmd.Env = append(os.Environ(),
			"SW_BLOCK_SSH_KEY=/k",
			"SW_BLOCK_NODE_HOST=192.0.2.10",
			"SW_BLOCK_NODE_USER=tester",
			"SW_BLOCK_NODE_ARTIFACT_ROOT="+root,
			"SW_BLOCK_ARTIFACT_DIR="+artifacts,
			"SWBLOCK_CMD=/nonexistent-swblock",
		)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("artifact root %q accepted; output:\n%s", root, out)
		}
		if !strings.Contains(string(out), "must not contain whitespace") {
			t.Fatalf("artifact root %q: unexpected output:\n%s", root, out)
		}
		if _, err := os.Stat(artifacts); !os.IsNotExist(err) {
			t.Fatalf("artifact root %q: %s created before the check (stat err %v)", root, artifacts, err)
		}
	}

	ps, err := os.ReadFile(filepath.Join(repoRoot(t), "scripts", "testops-run-protocol-release-gate.ps1"))
	if err != nil {
		t.Fatal(err)
	}
	check := strings.Index(string(ps), `$NodeArtifactRoot -match '\s'`)
	mkdir := strings.Index(string(ps), "New-Item -ItemType Directory")
	if check < 0 || mkdir < 0 || check > mkdir {
		t.Fatalf(".ps1 must refuse a NodeArtifactRoot with whitespace before it creates directories (check at %d, New-Item at %d)", check, mkdir)
	}
}
