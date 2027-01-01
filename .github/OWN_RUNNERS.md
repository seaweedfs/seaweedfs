# Tests on our own runners

A few test suites run on our own machines when a commit lands on `master`, because
GitHub's shared job queue is often hours long and most master runs were replaced by a
newer push before they started.

**Pull requests never run there.** This repository is public, and a pull request runs
the workflow file from its own branch, so its author chooses `runs-on`. Three things
keep such a job off our machines:

1. `runs-on` picks our runner only for a push to `master`. This alone protects
   nothing, because a pull request can edit it.
2. The runner group accepts only the listed workflow files as they are on `master`.
   A change to that list takes a few minutes to apply.
3. Each machine checks every job before its first step and ends it unless it is a push
   to `master` of this repository.

The runner account has no `sudo` and no Docker access, `/tmp` is private and emptied
after each job, and the network around the machines is blocked.

## Turning it off

Delete the repository variable `MASTER_PUSH_RUNNER`. Every new run then uses
GitHub-hosted runners; no commit is needed. Do this when our runners are down: a job
waiting for them does not fall back by itself.

## Moving another suite

- It must not need `sudo`, Docker or any secret, and must declare
  `permissions: contents: read`.
  The one exception is `cancel-closed-pr-runs.yml`, whose token may cancel runs: on
  GitHub's runners it waited in the queue it is meant to shorten. It runs no code from
  the repository.
- Run Go tests with `-count=1`. These machines keep Go's cache, and Go does not notice
  that the `weed` program a test starts has changed, so it can replay an old pass.
- Copy the `runs-on` and `cancel-in-progress` lines from a suite that already runs there.
  A newer push then waits for the started run instead of cancelling it. Never use a
  runner label of ours in any other condition.
- Add the workflow file to the runner group's list.
- The machines are small (2 cores, 8 GB) and run one job each. Keep long builds out.
