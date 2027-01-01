"""The gate is green in two cases only, and it always reports."""
import importlib.util
import itertools
from pathlib import Path
import re
import subprocess
import sys
import unittest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
WORKFLOW = ROOT / ".github/workflows/block-test.yml"

spec = importlib.util.spec_from_file_location("gate", HERE / "block-gate.py")
gate = importlib.util.module_from_spec(spec); spec.loader.exec_module(gate)


class GateTests(unittest.TestCase):
    def test_green_in_two_cases_only(self):
        results = ("success", "failure", "cancelled", "skipped", "")
        got = [c for c in itertools.product(results, ("yes", "no", ""), results) if gate.green(*c)]
        self.assertEqual(got, [("success", "yes", "success"), ("success", "no", "skipped")])
        for case, status in ((("success", "yes", "success"), 0), (("success", "yes", "skipped"), 1), (("failure", "", "skipped"), 1)):
            run = subprocess.run([sys.executable, str(HERE / "block-gate.py"), "judge", *case], stdout=subprocess.PIPE)
            self.assertEqual(run.returncode, status, case)

    def test_scope(self):
        for name in ("seaweed-block/a.go", "seaweed-block/docs/deep/a.md", ".github/workflows/block-test.yml", ".github/block/scripts/x.py", ".github/dockerfiles/block-image.Dockerfile"):
            self.assertTrue(gate.touched(["weed/a.go", name]), name)
        self.assertFalse(gate.touched(["weed/seaweed-block/a.go", ".github/workflows/go.yml", "README.md", "seaweed-block-notes.md"]))
        run = subprocess.run([sys.executable, str(HERE / "block-gate.py"), "scope", "no-such-commit", "HEAD"], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.assertNotEqual(run.returncode, 0)
        self.assertNotIn(b"touched", run.stdout)

    def test_workflow_always_reports(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        pull, push = text.split("\njobs:", 1)[0].split("\n  push:\n")
        self.assertNotIn("paths", pull)
        self.assertEqual(re.findall(r'- "(.*)"', push.split("\n    branches:", 1)[0]), list(gate.PATHS))
        job = text.split("\n  gate:\n", 1)[1]
        self.assertIn("    needs: [scope, test]\n", job)
        self.assertIn("    if: always() && github.event_name == 'pull_request'\n", job)


if __name__ == "__main__":
    unittest.main()
