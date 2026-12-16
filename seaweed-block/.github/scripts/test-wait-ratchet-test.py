#!/usr/bin/env python3
import importlib.util
import os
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

    def test_a_malformed_list_is_a_read_error(self):
        for name, text in {
            "no header": "a_test.go\tTestA\tsleep\t1\n",
            "wrong header": "path\tkind\n" + "a_test.go\tTestA\tsleep\t1\n",
            "three columns": HEADER + "a_test.go\tsleep\t1\n",
            "count not a number": HEADER + "a_test.go\tTestA\tsleep\tmany\n",
            "count zero": HEADER + "a_test.go\tTestA\tsleep\t0\n",
            "unknown kind": HEADER + "a_test.go\tTestA\tnap\t1\n",
            "count not ASCII": HEADER + "a_test.go\tTestA\tsleep\t\u00b2\n",
            "count too long": HEADER + "a_test.go\tTestA\tsleep\t" + "9" * 5000 + "\n",
            "count above the Go parser's range": HEADER + "a_test.go\tTestA\tsleep\t9223372036854775808\n",
            "two 4300-digit counts in one (path, kind)": HEADER + "a_test.go\tTestA\tsleep\t" + "9" * 4300 + "\na_test.go\tTestB\tsleep\t" + "9" * 4300 + "\n",
        }.items():
            with self.subTest(name=name):
                with self.assertRaises(ratchet.ReadError):
                    ratchet.totals(text)
        self.assertEqual(ratchet.totals(BASE.replace("\n", "\r\n")), ratchet.totals(BASE))
        top = HEADER + "a_test.go\tTestA\tsleep\t9223372036854775807\n"  # the Go parser's largest
        self.assertEqual(ratchet.totals(top), {("a_test.go", "sleep"): 9223372036854775807})
        # Every count the Go check reads (strconv.Atoi) reads the same here.
        for written, value in {"00000000000000000001": 1, "+7": 7, "0009223372036854775807": 9223372036854775807}.items():
            with self.subTest(count=written):
                self.assertEqual(ratchet.totals(HEADER + f"a_test.go\tTestA\tsleep\t{written}\n"), {("a_test.go", "sleep"): value})
        for bad in ("0", "000", "+", "+0", "-1", "++1", "1_0", " 1"):
            with self.subTest(count=bad):
                with self.assertRaises(ratchet.ReadError):
                    ratchet.totals(HEADER + f"a_test.go\tTestA\tsleep\t{bad}\n")

    def test_the_local_gate_of_record_runs_the_ratchet(self):
        gate = (Path(__file__).resolve().parents[3] / ".github" / "block" / "scripts" / "check-pr-base.sh").read_text()
        self.assertIn('.github/scripts/test-wait-ratchet.py "$mb" "$head"', gate)

    def test_no_base_list_bootstraps_and_a_removed_list_fails(self):
        self.assertEqual(ratchet.check(None, BASE), [])
        self.assertEqual(ratchet.check(None, None), [])
        with self.assertRaises(ratchet.ReadError):
            ratchet.check(None, "not a header\n")  # a present head list is still validated
        self.assertEqual(len(ratchet.check(BASE, None)), 1)

    def test_reads_git_objects(self):
        with tempfile.TemporaryDirectory() as tmp:
            # A global config that signs commits with a program that is not
            # there: the fixture repository must not inherit it.
            hostile = Path(tmp) / "global.gitconfig"
            hostile.write_text("[commit]\n\tgpgsign = true\n[gpg]\n\tprogram = no-such-signer\n")
            env = {**os.environ, "GIT_CONFIG_GLOBAL": str(hostile)}
            repo = Path(tmp) / "repo"
            repo.mkdir()
            tmp = str(repo)

            def git(*args):
                subprocess.run(["git", "-C", tmp, *args], check=True, capture_output=True, env=env)
            git("init", "-q")
            git("config", "commit.gpgsign", "false")
            git("config", "user.email", "t@example.invalid")
            git("config", "user.name", "t")
            p = Path(tmp) / ratchet.ALLOWLIST
            p.parent.mkdir(parents=True)
            p.write_bytes(BASE.encode())
            git("add", "-A")
            git("commit", "-q", "-m", "base")
            p.write_bytes((BASE + "b_test.go\tTestA\tsleep\t1\n").encode())
            git("commit", "-q", "-am", "grow")
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD~1", "HEAD"], cwd=tmp, capture_output=True, text=True, env=env)
            self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
            self.assertIn("b_test.go: sleep total 1, base 0", r.stdout)
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD~1", "HEAD~1"], cwd=tmp, capture_output=True, text=True, env=env)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            for bad in ("no-such-rev", "HEAD~5"):
                with self.subTest(base=bad):
                    r = subprocess.run([sys.executable, "-I", str(SCRIPT), bad, "HEAD"], cwd=tmp, capture_output=True, text=True, env=env)
                    self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
                    self.assertIn("is not a commit", r.stderr)
                    self.assertNotIn("no growth", r.stdout)
            p.write_bytes(BASE.encode() + b"#\xff\n")  # a byte that is not UTF-8
            git("commit", "-q", "-am", "bad byte")
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD~1", "HEAD"], cwd=tmp, capture_output=True, text=True, env=env)
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("not UTF-8", r.stderr)
            git("reset", "-q", "--hard", "HEAD~1")
            git("rm", "-q", ratchet.ALLOWLIST)
            git("commit", "-q", "-m", "drop")
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD", "HEAD"], cwd=tmp, capture_output=True, text=True, env=env)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)  # absent at a valid commit: bootstrap
            sub = Path(tmp) / "seaweed-block"
            sub.mkdir(exist_ok=True)  # the list's directory left the work tree with it
            r = subprocess.run([sys.executable, "-I", str(SCRIPT), "HEAD~2", "HEAD~1"], cwd=sub, capture_output=True, text=True, env=env)
            self.assertEqual(r.returncode, 1, r.stdout + r.stderr)  # run from the module directory, as CI does


if __name__ == "__main__":
    unittest.main()
