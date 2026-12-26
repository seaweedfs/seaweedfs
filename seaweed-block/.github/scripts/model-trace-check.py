#!/usr/bin/env python3
"""Check Model citations against a base-owned, exact-path TSV mapping."""
import re
import sys
from pathlib import Path, PurePosixPath

IDENT = r"[A-Za-z_][A-Za-z0-9_]*"
ACTION = re.compile(rf"{IDENT}\.{IDENT}")
NONE_CLASSES = ("text-and-tests", "old-form-unreachable", "not-a-safety-bound", "outside-model-scope")
NONE_ROW = re.compile(rf"NONE: ({'|'.join(NONE_CLASSES)}): (\S.{{8,}}\S)")
NOT_ACCEPTED_ROW = re.compile(r"NOT ACCEPTED: slice [0-9A-Za-z.]+: (\S.{8,}\S)")
PURE = re.compile(rf"NONE \(pure function of ({IDENT})\)")
OUTSIDE = re.compile(rf"NONE \(outside the modules of ([^\s:;()]+): {IDENT}(?:\.{IDENT})?\)")


def read_mapping(path):
    mapping = {}
    previous = None
    for number, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        columns = line.split("\t")
        if len(columns) != 2:
            raise ValueError(f"mapping line {number}: expected PATH<TAB>Module.Action")
        file, action = columns
        is_none = action.startswith("NONE:") or action.startswith("NOT ACCEPTED:")
        parts = PurePosixPath(file).parts
        if (not file or file.startswith("/") or "\\" in file or ":" in file
                or any(part in (".", "..") for part in file.split("/"))
                or str(PurePosixPath(file)) != file or not parts):
            raise ValueError(f"mapping line {number}: expected a repository-relative exact path")
        if is_none and not (NONE_ROW.fullmatch(action) or NOT_ACCEPTED_ROW.fullmatch(action)):
            raise ValueError(f"mapping line {number}: a NONE row is 'NONE: <class>: <reason>' with class one of "
                             f"{', '.join(NONE_CLASSES)} and a reason of at least 10 characters")
        if not is_none and not ACTION.fullmatch(action):
            raise ValueError(f"mapping line {number}: invalid Module.Action")
        if previous is not None and line <= previous:
            raise ValueError(f"mapping line {number}: rows must be sorted and unique; sort and deduplicate the union")
        previous = line
        if is_none:
            continue  # a NONE row annotates the path; it is no action and waives nothing
        mapping.setdefault(file, set()).add(action)
    if not mapping:
        raise ValueError("model mapping is empty; populate it before enabling this gate")
    return mapping


def check(model, paths, mapping):
    # A list permits one citation for each mapped file in a multi-module PR.
    # Full matches prevent prose, quoted examples, or a prefixed NONE excuse
    # from accidentally satisfying a mapped-file obligation.
    citations = {part.strip() for part in model.split(";")}
    actions = {part for part in citations if ACTION.fullmatch(part)}
    pure = {match.group(1) for part in citations if (match := PURE.fullmatch(part))}
    outside = {match.group(1) for part in citations if (match := OUTSIDE.fullmatch(part))}
    problems = []
    for file in sorted(set(paths)):
        expected = mapping.get(file)
        if expected and not (actions & expected or file in outside or any(a.split(".")[0] in pure for a in expected)):
            names = "; ".join(sorted(expected))
            problems.append(f"{file}: Model must cite {names}, NONE (pure function of its module)"
                            f" or NONE (outside the modules of {file}: <function>)")
    return problems


def main():
    if len(sys.argv) != 3:
        print("usage: model-trace-check.py MAPPING MODEL < nul-separated-paths", file=sys.stderr)
        return 2
    try:
        mapping = read_mapping(sys.argv[1])
        raw = sys.stdin.buffer.read()
        if raw and not raw.endswith(b"\0"):
            raise ValueError("unterminated changed path")
        paths = [p.decode("utf-8") for p in raw.split(b"\0")[:-1]]
        if any(not p for p in paths):
            raise ValueError("empty changed path")
        for path in paths:
            if path.startswith("seaweed-block/"):
                raise ValueError(f"{path} is not relative to the module: no row of the map can match it")
        problems = check(sys.argv[2], paths, mapping)
    except (OSError, UnicodeError, ValueError) as error:
        print(f"spec-trace: {error}", file=sys.stderr)
        return 2
    for problem in problems:
        print(f"spec-trace: {problem}")
    return int(bool(problems))


if __name__ == "__main__":
    sys.exit(main())
