#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("test-wait-ratchet.py")
spec = importlib.util.spec_from_file_location("ratchet", SCRIPT)
ratchet = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ratchet)

HEADER = "# c\npath\tfunc\tkind\tn\n"
BASE = HEADER + "a_test.go\tTestA\tsleep\t2\na_test.go\tTestB\taddr0\t1\n"


class RatchetTests(unittest.TestCase):
    def test_same_or_fewer_passes(self):
        self.assertEqual(ratchet.check(BASE, BASE), [])
        self.assertEqual(ratchet.check(BASE, HEADER + "a_test.go\tTestA\tsleep\t1\n"), [])

    def test_counts_may_move_between_functions_of_one_file(self):
        moved = HEADER + "a_test.go\tTestA\tsleep\t1\na_test.go\tTestC\tsleep\t1\na_test.go\tTestB\taddr0\t1\n"
        self.assertEqual(ratchet.check(BASE, moved), [])

    def test_growth_fails(self):
        for name, head in {
            "count": HEADER + "a_test.go\tTestA\tsleep\t3\na_test.go\tTestB\taddr0\t1\n",
            "new path": BASE + "b_test.go\tTestA\tsleep\t1\n",
            "new kind": BASE + "a_test.go\tTestA\tafter-recv\t1\n",
        }.items():
            with self.subTest(name=name):
                problems = ratchet.check(BASE, head)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("may only shrink", problems[0])

    def test_no_base_list_bootstraps_and_a_removed_list_fails(self):
        self.assertEqual(ratchet.check(None, BASE), [])
        self.assertEqual(len(ratchet.check(BASE, None)), 1)

    def test_reads_git_objects(self):
        with tempfile.TemporaryDirectory() as tmp:
            def git(*args):
                subprocess.run(["git", "-C", tmp, *args], check=True, capture_output=True)
            git("init", "-q")
            git("config", "user.email", "t@example.invalid")
            git("config", "user.name", "t")
            p = Path(tmp) / ratchet.ALLOWLIST
            p.parent.mkdir(parents=True)
            p.write_bytes(BASE.encode())
            git("add", "-A")
            git("commit", "-q", "-m", "base")
            p.write_bytes((BASE + "b_test.go\tTestA\tsleep\t1\n").encode())
            git("commit", "-q", "-am", "grow")
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD~1", "HEAD"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
            self.assertIn("b_test.go: sleep total 1, base 0", r.stdout)
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD~1", "HEAD~1"], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)


if __name__ == "__main__":
    unittest.main()
