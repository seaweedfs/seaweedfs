#!/usr/bin/env python3
"""The test wait allowlist only shrinks across a pull request.

Usage: test-wait-ratchet.py BASE HEAD

Reads seaweed-block/internal/testutil/waitcheck/sites.tsv at BASE and HEAD as Git
objects (nothing from the pull request is run) and fails when, for any
(path, kind), the head's total count is above the base's. Counts may move
between functions of one file; a new path or kind is growth. No list at
BASE: nothing to ratchet yet. A revision that is not a commit, or a list
that cannot be read, exits 2: a failed read is never a pass.
"""
import subprocess
import sys

ALLOWLIST = "seaweed-block/internal/testutil/waitcheck/sites.tsv"
HEADER = "path\tfunc\tkind\tn"
KINDS = {"sleep", "after-recv", "addr0", "absent-long"}
MAX_COUNT = 2**63 - 1  # the largest count the Go check reads (strconv.Atoi)


class ReadError(Exception):
    """A revision that is not a commit, or a list that cannot be read."""


def git(*args):
    """A Git command's result, its output as bytes (decoded by the caller)."""
    return subprocess.run(["git", *args], capture_output=True)


def message(b):
    return b.decode("utf-8", "replace").strip()


def read(rev):
    """The allowlist text at rev, or None when rev, a valid commit, has none."""
    if git("rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}").returncode != 0:
        raise ReadError(f"{rev} is not a commit")
    r = git("show", f"{rev}:{ALLOWLIST}")
    if r.returncode == 0:
        try:
            return r.stdout.decode("utf-8")  # strict: a changed byte could change a key
        except UnicodeDecodeError as err:
            raise ReadError(f"{ALLOWLIST} at {rev} is not UTF-8 ({err.reason} at byte {err.start})") from None
    listed = git("ls-tree", "--full-tree", "--name-only", rev, "--", ALLOWLIST)
    if listed.returncode == 0 and not listed.stdout.strip():
        return None
    raise ReadError(f"cannot read {ALLOWLIST} at {rev}: {message(r.stderr or listed.stderr)}")


def parse_count(n):
    """The count strconv.Atoi reads from n (an optional "+", then ASCII
    digits), or 0 when it reads none. Significant digits are bounded before
    conversion, to the Go check's range, not by the interpreter's limit."""
    digits = n[1:] if n.startswith("+") else n
    if not digits or not (digits.isascii() and digits.isdigit()):
        return 0
    significant = digits.lstrip("0") or "0"
    if len(significant) > len(str(MAX_COUNT)):
        return 0
    return int(significant)


def totals(text):
    """Per (path, kind) totals of a list; a malformed list is a ReadError."""
    out = {}
    header = False
    for no, line in enumerate(text.replace("\r\n", "\n").split("\n"), 1):
        if not line or line.startswith("#"):
            continue
        if not header:
            if line != HEADER:
                raise ReadError(f"line {no}: header {line!r}, want {HEADER!r}")
            header = True
            continue
        cols = line.split("\t")
        if len(cols) != 4:
            raise ReadError(f"line {no}: {len(cols)} columns, want 4")
        path, _func, kind, n = cols
        if kind not in KINDS:
            raise ReadError(f"line {no}: unknown kind {kind!r}")
        count = parse_count(n)
        if count < 1 or count > MAX_COUNT:
            raise ReadError(f"line {no}: count {n[:20]!r} is not a positive number")
        out[(path, kind)] = out.get((path, kind), 0) + count
    if not header:
        raise ReadError("no header")
    return out


def check(base_text, head_text):
    """Problems, or [] when the head does not grow the base."""
    if base_text is None:
        if head_text is not None:
            totals(head_text)  # a present head list is still checked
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
    try:
        problems = check(read(argv[1]), read(argv[2]))
    except ReadError as err:
        print(f"test wait allowlist: {err}", file=sys.stderr)
        return 2
    for p in problems:
        print(p)
    if not problems:
        print("test wait allowlist: no growth")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
