"""Block merge readiness check. Run from a clean, trusted master checkout.

Usage (inside seaweed-block/):
    python3 ../.github/block/scripts/safe-merge-check.py PR
    python3 ../.github/block/scripts/safe-merge-check.py --record LOG_DIR PR
    python3 ../.github/block/scripts/safe-merge-check.py --record LOG_DIR --batch MANIFEST

Recording mode saves validator output locally and posts a receipt to the PR.
"""
import json
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = "seaweedfs/seaweedfs"
WORKFLOW_PATH = ".github/workflows/block-test.yml"
JOBS = {"go test (linux)", "process-level tests (real binaries)"}


def validate(pr, run, jobs, current):
    if pr["state"] != "open" or pr["draft"] or pr["mergeable"] is not True:
        raise ValueError("PR must be open, ready and mergeable")
    if pr["base"]["ref"] != "master": raise ValueError("expected master base")
    if run.get("path") != WORKFLOW_PATH or run["name"] != "Block Test" or run["head_sha"] != pr["head"]["sha"]:
        raise ValueError("wrong workflow or head")
    if run["status"] != "completed" or run["conclusion"] != "success":
        raise ValueError("Block Test is not successful")
    bases = [p["base"]["sha"] for p in run["pull_requests"] if p["number"] == pr["number"]]
    if bases != [current]: raise ValueError("tested base is not current master")
    required = [j for j in jobs if j["name"] in JOBS]
    if len(required) != 2 or {j["name"] for j in required} != JOBS or any(j["conclusion"] != "success" for j in required):
        raise ValueError("both block test jobs must succeed")


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", "repos/" + REPO + "/" + path]))


def successful_run(pr, current):
    runs = api("actions/runs?head_sha=" + pr["head"]["sha"] + "&event=pull_request&per_page=100")["workflow_runs"]
    runs = [r for r in runs if r.get("path") == WORKFLOW_PATH and r["name"] == "Block Test"]
    if not runs: raise ValueError("no Block Test run")
    run = max(runs, key=lambda r: (r["created_at"], r["id"]))
    pages = json.loads(subprocess.check_output(["gh", "api", "--paginate", "--slurp", "repos/" + REPO + "/actions/runs/" + str(run["id"]) + "/jobs?per_page=100"]))
    validate(pr, run, [j for page in pages for j in page["jobs"]], current)
    return run


def check_control_paths(base, head):
    # Inspect both sides of renames and fail on enumeration errors. These PRs
    # need independent workflow review; their own Actions results cannot waive it.
    # Diff from the merge base: master's later control changes are not the PR's,
    # and the tested merge commit already ran them.
    bases = subprocess.check_output(["git", "merge-base", "--all", base, head]).decode("ascii").splitlines()
    if len(bases) != 1:
        raise ValueError("ambiguous_merge_base: expected exactly one merge base")
    paths = subprocess.check_output(["git", "diff", "--no-renames", "--name-only", "-z", bases[0], head]).split(b"\0")
    controls = [p.decode("utf-8", errors="replace") for p in paths if p.startswith((b".github/workflows/", b".github/block/", b".github/dockerfiles/block-", b"seaweed-block/.github/"))]
    if controls:
        raise ValueError("workflow_review_required: CI controls changed: " + ", ".join(controls))


def fetch_review_head(pr, current):
    if subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != current:
        raise ValueError("run from trusted current master checkout")
    if subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"], text=True).strip():
        raise ValueError("run from a clean master checkout: tracked files are modified")
    subprocess.run(["git", "-c", "fetch.fsckObjects=true", "fetch", "--no-tags", "origin", "+refs/pull/" + str(pr["number"]) + "/head:refs/remotes/block-review/head"], check=True)
    actual = subprocess.check_output(["git", "rev-parse", "refs/remotes/block-review/head"], text=True).strip()
    if actual != pr["head"]["sha"]: raise ValueError("PR head moved; recheck")
    check_control_paths(current, actual)
    return actual


def post_merge_review_requested(pr):
    return any(label["name"].casefold() == "post-merge-review" for label in pr["labels"])


def record_local_check(pr_number, base, head, labelled, cmd, log_root):
    log_dir = log_root / "block-merge"
    log_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="wb", prefix=f"pr-{int(pr_number)}-", suffix=".log",
                                     dir=log_dir, delete=False) as output:
        result = subprocess.run(cmd, stdout=output, stderr=subprocess.STDOUT)
        log_path = Path(output.name)

    print(f"Local validation log: {log_path}", file=sys.stderr)
    command = f'bash ../.github/block/scripts/check-pr-base.sh {base} {head} "$BODY_FILE" "$TITLE_FILE"'
    if labelled:
        command += " post-merge-review"
    receipt = (
        f"Local block validation for head `{head}` against base `{base}`.\n\n"
        f"```sh\n{command}\n```\n"
        f"Exit status: `{result.returncode}`\n\n"
        f"Log: `block-merge/{log_path.name}` (relative to the merge evidence directory)."
    )
    subprocess.run(["gh", "api", "--method", "POST", f"repos/{REPO}/issues/{int(pr_number)}/comments",
                    "-f", "body=" + receipt, "--jq", ".html_url"], check=True, stdout=sys.stderr)
    result.check_returncode()


def local_checks(pr, current, log_root=None):
    actual = fetch_review_head(pr, current)
    with tempfile.TemporaryDirectory() as tmp:
        body, title = Path(tmp) / "body", Path(tmp) / "title"
        body.write_text(pr["body"] or "", encoding="utf-8")
        title.write_text(pr["title"], encoding="utf-8")
        cmd = ["bash", str(Path(__file__).resolve().with_name("check-pr-base.sh")), current, actual, str(body), str(title)]
        labelled = post_merge_review_requested(pr)
        if labelled:
            cmd.append("post-merge-review")
        if log_root is None:
            subprocess.run(cmd, check=True)
        else:
            record_local_check(pr["number"], current, actual, labelled, cmd, log_root)


def recheck_pr(pr):
    latest = api("pulls/" + str(pr["number"]))
    if latest["head"]["sha"] != pr["head"]["sha"]:
        raise ValueError("head moved; recheck")
    if post_merge_review_requested(latest) != post_merge_review_requested(pr):
        raise ValueError("post-merge-review label changed; recheck")


def validate_batch(manifest, prs, current):
    if manifest["base"] != current: raise ValueError("master moved since batch creation")
    if not manifest["head"] or len(manifest["prs"]) < 2: raise ValueError("expected pinned batch and at least two PRs")
    numbers = [p["number"] for p in manifest["prs"]]
    if len(set(numbers)) != len(numbers) or numbers != [p["number"] for p in prs]:
        raise ValueError("batch PR order differs or repeats")
    for saved, pr in zip(manifest["prs"], prs):
        if pr["state"] != "open" or pr["draft"] or pr["base"]["ref"] != "master" or pr["head"]["sha"] != saved["head"]:
            raise ValueError("batch member is not ready or its head changed")
        if not Path(saved["evidence"]).is_file() or not Path(saved["evidence"]).read_text().strip():
            raise ValueError("batch member has no acceptance evidence")


def main(args):
    log_root = None
    if args[:1] == ["--record"]:
        if len(args) < 3 or args[2] == "--verify-tree":
            raise ValueError("expected --record LOG_DIR PR or --record LOG_DIR --batch MANIFEST")
        log_root = Path(args[1]).resolve()
        args = args[2:]
    current = api("git/ref/heads/master")["object"]["sha"]
    if len(args) == 2 and args[0] == "--verify-tree":
        tree = api("git/commits/" + current)["tree"]["sha"]
        if tree != args[1]: raise ValueError("master tree differs from the tested batch")
        print(json.dumps({"tree_matches": True, "master": current, "tree": tree}))
        return
    if len(args) == 2 and args[0] == "--batch":
        manifest = json.loads(Path(args[1]).read_text())
        prs = [api("pulls/" + str(p["number"])) for p in manifest["prs"]]
        validate_batch(manifest, prs, current)
        batch = api("pulls/" + str(manifest["batch_pr"]))
        if batch["head"]["sha"] != manifest["head"]: raise ValueError("batch head changed")
        fetch_review_head(batch, current)
        run = successful_run(batch, current)
        for pr in prs: local_checks(pr, current, log_root)
        if api("git/ref/heads/master")["object"]["sha"] != current: raise ValueError("master moved; recheck")
        tree = api("git/commits/" + manifest["head"])["tree"]["sha"]
        # A rerun can invalidate the earlier success while local checks execute.
        run = successful_run(batch, current)
        for pr in prs + [batch]: recheck_pr(pr)
        print(json.dumps({"ready": True, "base": current, "head": manifest["head"], "run": run["id"], "tree": tree, "order": [p["number"] for p in prs]}))
        return
    if len(args) != 1 or not args[0].isdecimal(): raise ValueError("expected PR, --batch MANIFEST or --verify-tree TREE")
    pr = api("pulls/" + args[0])
    run = successful_run(pr, current)
    local_checks(pr, current, log_root)
    if api("git/ref/heads/master")["object"]["sha"] != current: raise ValueError("master moved; recheck")
    # Refresh the latest run and both jobs after every potentially slow check.
    run = successful_run(pr, current)
    recheck_pr(pr)
    print(json.dumps({"ready": True, "head": pr["head"]["sha"], "base": current, "run": run["id"], "merge_mode": "squash"}))


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (IndexError, KeyError, ValueError, OSError, subprocess.SubprocessError) as error:
        print("REFUSED: " + str(error), file=sys.stderr)
        sys.exit(1)
