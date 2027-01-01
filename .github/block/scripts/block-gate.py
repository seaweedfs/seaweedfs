"""The two decisions behind the check "block gate" of block-test.yml.

Usage: block-gate.py scope BASE HEAD
       block-gate.py judge SCOPE_RESULT TOUCHED TEST_RESULT

scope prints touched=yes when the change has a file that the block module, its
workflows or its images are made of, else touched=no. An error exits nonzero:
the scope job is then red, and so is the gate.
judge exits 0 for exactly two cases: a block file changed and both suites
passed, or no block file changed and they were skipped for that. Suites that
failed, were cancelled, or were skipped for another reason (a draft) are red.
"""
from fnmatch import fnmatchcase
import subprocess
import sys

# The paths that block-test.yml has for master; block-gate-test.py holds them equal.
PATHS = ("seaweed-block/**", ".github/workflows/block-*.yml", ".github/block/**", ".github/dockerfiles/block-*.Dockerfile")


def touched(names):
    return any(fnmatchcase(name, path) for name in names for path in PATHS)


def green(scope, touched, tests):
    return scope == "success" and (touched, tests) in (("yes", "success"), ("no", "skipped"))


def main(argv):
    if len(argv) == 4 and argv[1] == "scope":
        out = subprocess.run(["git", "diff", "--name-only", "--no-renames", "-z", argv[2], argv[3]], check=True, stdout=subprocess.PIPE).stdout
        names = [n for n in out.decode("utf-8", "surrogateescape").split("\0") if n]
        if not names: raise SystemExit("block-gate: the change has no file")
        print("touched=" + ("yes" if touched(names) else "no"))
        return 0
    if len(argv) == 5 and argv[1] == "judge":
        ok = green(*argv[2:])
        print(f"block-gate: scope {argv[2]}, block files changed: {argv[3] or 'unknown'}, suites {argv[4]}: {'green' if ok else 'RED'}")
        return int(not ok)
    print(__doc__.strip(), file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
