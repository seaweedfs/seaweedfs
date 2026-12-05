"""Local-only checks for the nested-module CI port; no Go suites or publishing."""
from pathlib import Path
import copy
import importlib.util
import os
import subprocess
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


class PortTests(unittest.TestCase):
    def test_relative_documentation_links_are_checked(self):
        text = (ROOT / ".github/workflows/block-test.yml").read_text()
        marker = "      - name: Relative documentation links\n"
        self.assertEqual(text.count(marker), 1)
        step = text.split(marker, 1)[1].split("\n      - name:", 1)[0]
        self.assertIn("if: matrix.suite == 'unit'", step)
        self.assertIn("python3 -B ../.github/block/scripts/doc-links-check-test.py", step)
        self.assertIn("python3 -I ../.github/block/scripts/doc-links-check.py .", step)
        self.assertNotIn("continue-on-error", step)
        self.assertNotIn("|| true", step)

    def test_root_workflows_use_module_run_and_action_paths(self):
        for name in ("test", "spec-trace", "post-merge-review", "known-bugs"):
            text = (ROOT / (".github/workflows/block-" + name + ".yml")).read_text()
            self.assertIn("working-directory: seaweed-block", text)
            if name == "post-merge-review":
                self.assertIn("runs-on: ubuntu-latest", text)
                self.assertNotIn("BLOCK_RUNNER_LABEL", text)
            else:
                self.assertIn("vars.BLOCK_RUNNER_LABEL", text)
                self.assertIn("|| 'ubuntu-latest'", text)
            if "go-version-file:" in text: self.assertIn("go-version-file: seaweed-block/go.mod", text)
            if name != "known-bugs":
                self.assertIn('"seaweed-block/**"', text)
                self.assertIn('".github/workflows/block-*.yml"', text)
        test = (ROOT / ".github/workflows/block-test.yml").read_text()
        self.assertIn("- master", test)
        self.assertIn("git diff --relative --name-only HEAD^1 HEAD -- .", test)
        self.assertIn("go test (linux)", test)
        self.assertIn("process-level tests (real binaries)", test)
        post = (ROOT / ".github/workflows/block-post-merge-review.yml").read_text()
        self.assertIn("working-directory: ${{ github.workspace }}", post)

    def test_release_tag_namespace_and_artifact_identity(self):
        text = (ROOT / ".github/workflows/block-release.yml").read_text()
        self.assertIn('"seaweed-block/v*"', text)
        self.assertNotIn('tags:\n      - "v*"', text)
        self.assertIn("git tag -l 'seaweed-block/v*'", text)
        self.assertIn('docker pull "${BLOCK_IMAGE}@${BLOCK_DIGEST}"', text)
        self.assertIn('gh release create "$GITHUB_REF_NAME"', text)
        self.assertIn('--latest=false', text)
        self.assertIn("runs-on: ubuntu-latest", text)
        self.assertNotIn("BLOCK_RUNNER_LABEL", text)
        self.assertIn('sw-block-${version}-linux-amd64.tar.gz', text)
        self.assertNotIn("go build", text)
        self.assertLess(text.index("refusing to publish: release notes"), text.index("docker/build-push-action"))
        for name in ("sw-block", "blockcsi"):
            recipe = (ROOT / (".github/dockerfiles/block-" + name + ".Dockerfile")).read_text()
            self.assertIn("WORKDIR /src/seaweed-block", recipe)
            self.assertIn("COPY . /src", recipe)
            self.assertGreater(recipe.index("RUN bash scripts/refuse-lab-binary.sh"), recipe.rindex("go build"))

    def test_nested_git_paths_and_blobs_stay_module_relative(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); module = root / "seaweed-block"; module.mkdir()
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=root, timeout=15)
            git("init", "-b", "master")
            git("config", "user.name", "Example"); git("config", "user.email", "example@example.invalid")
            git("config", "commit.gpgsign", "false")
            (module / "core").mkdir(); (module / "docs").mkdir()
            code = module / "core/a.go"; code.write_text("package a\nconst N=1\n")
            (root / "host.go").write_text("package host\n")
            git("add", "."); git("commit", "-m", "base")
            base = git("rev-parse", "HEAD").decode().strip()
            (module / "docs/a.md").write_text("documentation\n")
            git("add", "."); git("commit", "-m", "docs")
            docs = git("rev-parse", "HEAD").decode().strip()
            def run(name, *args):
                return subprocess.check_output(["bash", str(HERE / name), *args], cwd=module, timeout=20)
            self.assertEqual(run("docs-only-scope.sh", base, docs), b"docs_only 1\n")
            code.write_text("package a\nconst N=2\n")
            (root / "host.go").write_text("package host\nconst Changed=true\n")
            git("add", "."); git("commit", "-m", "code")
            head = git("rev-parse", "HEAD").decode().strip()
            self.assertEqual(run("post-merge-review-changed.sh", docs, head), b"M\0core/a.go\0")
            self.assertTrue(run("chunkstore-scope.sh", docs, head).startswith(b"skip 1"))
            blobs = root / "blobs"
            run("changed-go-blobs.sh", docs, head, str(blobs))
            self.assertEqual((blobs / "old/core/a.go").read_text(), "package a\nconst N=1\n")
            self.assertEqual((blobs / "new/core/a.go").read_text(), "package a\nconst N=2\n")
            self.assertFalse((blobs / "new/host.go").exists())
            control = root / ".github/workflows/block-test.yml"
            control.parent.mkdir(parents=True)
            control.write_text("name: Block Test\n")
            git("add", ".github"); git("commit", "-m", "CI control")
            control_head = git("rev-parse", "HEAD").decode().strip()
            self.assertIn(b".github/workflows/block-test.yml\0", run("post-merge-review-changed.sh", docs, control_head))
            self.assertTrue(run("docs-only-scope.sh", base, control_head).startswith(b"run "))
            checker = root / ".github/block/scripts/public-text-check.sh"
            checker.parent.mkdir(parents=True)
            checker.write_text("pattern='disk" + "station'\n")
            git("add", ".github"); git("commit", "-m", "checker pattern")
            pattern_head = git("rev-parse", "HEAD").decode().strip()
            title, body = root / "title.txt", root / "body.txt"
            title.write_text("CI scope"); body.write_text("Checker patterns")
            self.assertEqual(run("public-text-check.sh", control_head, pattern_head, str(title), str(body)), b"public-text: clean\n")


    def test_safe_merge_refuses_wrong_head_base_and_incomplete_jobs(self):
        spec = importlib.util.spec_from_file_location("safe_merge", HERE / "safe-merge-check.py")
        check = importlib.util.module_from_spec(spec); spec.loader.exec_module(check)
        pr = {"number": 1, "state": "open", "draft": False, "mergeable": True, "base": {"ref": "master"}, "head": {"sha": "head"}}
        run = {"name": "Block Test", "head_sha": "head", "status": "completed", "conclusion": "success", "pull_requests": [{"number": 1, "base": {"sha": "base"}}]}
        jobs = [{"name": n, "conclusion": "success"} for n in check.JOBS]
        check.validate(pr, run, jobs, "base")
        for key, value in (("head_sha", "other"), ("conclusion", "cancelled"), ("name", "Other Test")):
            wrong = copy.deepcopy(run); wrong[key] = value
            with self.assertRaises(ValueError): check.validate(pr, wrong, jobs, "base")
        with self.assertRaises(ValueError): check.validate(pr, run, jobs, "moved")
        with self.assertRaises(ValueError): check.validate(pr, run, jobs[:1], "base")
        failed = copy.deepcopy(jobs); failed[0]["conclusion"] = "failure"
        with self.assertRaises(ValueError): check.validate(pr, run, failed, "base")

    def test_batch_preserves_pinned_base_heads_order_and_evidence(self):
        spec = importlib.util.spec_from_file_location("safe_merge", HERE / "safe-merge-check.py")
        check = importlib.util.module_from_spec(spec); spec.loader.exec_module(check)
        with tempfile.TemporaryDirectory() as tmp:
            evidence = Path(tmp) / "acceptance"; evidence.write_text("review accepted")
            prs = [{"number": n, "state": "open", "draft": False, "base": {"ref": "master"}, "head": {"sha": str(n)}} for n in (1, 2)]
            manifest = {"base": "base", "head": "batch", "prs": [{"number": p["number"], "head": p["head"]["sha"], "evidence": str(evidence)} for p in prs]}
            check.validate_batch(manifest, prs, "base")
            with self.assertRaises(ValueError): check.validate_batch(manifest, prs, "moved")
            with self.assertRaises(ValueError): check.validate_batch(manifest, list(reversed(prs)), "base")
            wrong = copy.deepcopy(prs); wrong[0]["head"]["sha"] = "new"
            with self.assertRaises(ValueError): check.validate_batch(manifest, wrong, "base")
            evidence.write_text("")
            with self.assertRaises(ValueError): check.validate_batch(manifest, prs, "base")


if __name__ == "__main__": unittest.main()
