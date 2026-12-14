#!/usr/bin/env python3
"""The test wait allowlist only shrinks across a pull request.

Usage: test-wait-ratchet.py BASE HEAD

Reads seaweed-block/internal/testutil/waitcheck/sites.tsv at BASE and HEAD as Git
objects (nothing from the pull request is run) and fails when, for any
(path, kind), the head's total count is above the base's. Counts may move
between functions of one file; a new path or kind is growth. No list at
BASE: nothing to ratchet yet.
"""
import subprocess
import sys

ALLOWLIST = "seaweed-block/internal/testutil/waitcheck/sites.tsv"


def read(rev):
    """The allowlist text at rev, or None when it has none."""
    r = subprocess.run(["git", "show", f"{rev}:{ALLOWLIST}"], capture_output=True, text=True)
    return r.stdout if r.returncode == 0 else None


def totals(text):
    out = {}
    header = False
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        if not header:
            header = True  # the column header
            continue
        path, _func, kind, n = line.split("\t")
        out[(path, kind)] = out.get((path, kind), 0) + int(n)
    return out


def check(base_text, head_text):
    """Problems, or [] when the head does not grow the base."""
    if base_text is None:
        return []
    if head_text is None:
        return [f"{ALLOWLIST} was removed"]
    base, head = totals(base_text), totals(head_text)
    return [f"{path}: {kind} total {n}, base {base.get((path, kind), 0)}: the allowlist may only shrink; use the waits helpers"
            for (path, kind), n in sorted(head.items()) if n > base.get((path, kind), 0)]


def main(argv):
    if len(argv) != 3:
        print(__doc__.strip().splitlines()[2], file=sys.stderr)
        return 2
    problems = check(read(argv[1]), read(argv[2]))
    for p in problems:
        print(p)
    if not problems:
        print("test wait allowlist: no growth")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
