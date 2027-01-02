# Which tests run on a pull request

GitHub gives this organization a small, shared number of machines. Running every
suite on every push kept hundreds of jobs waiting, so the tests are split in two.

**Quick set, on every push.** The Go unit tests as a 32-bit build, the Ceph S3 tests on
the default store and those for versioning and object lock, end-to-end, FUSE, and the
suites that watch only a narrow part of the code. A pull request starts the ones whose
paths it touches.

**Full set, with the label `full-ci`.** The broad suites, such as S3 Go, S3 Tables, IAM,
Rust vectors, Java, EC and vacuum, and the other Go jobs: vet, the 64-bit unit tests
with the long tests and the databases, and the builds for Windows, macOS and FreeBSD.
The Ceph S3 tests on the SQL store, the CORS and copy tests, and the code scan with
CodeQL belong to it too. So do the macOS and Windows builds of the vector engine: without
the label, a pull request that touches the engine gets one Linux build with its unit tests.
A maintainer adds the label when the pull request is ready to merge. The label starts
only the suites whose paths the pull request touches. While the label is on, every push
and every other label you add runs the full set again, so add it last and leave it on
until the merge.

Without the label these suites show as skipped. **Skipped means not tested, not passed.**

Add the label early when a change is risky for one of these suites, or when it edits the
suite's own tests.

Every night the full set also runs on `master`. A failure there that no pull request
showed usually came from a change merged without the label.

The Go and Ceph S3 workflows also run after a push to `master`. A run that has started
there finishes, and only the newest push waits for it, so not every commit gets its own
run. A failure can come from any commit since that workflow last passed.

## Which paths start a suite

A suite starts only for code that it can exercise. A list that begins with `weed/**`
names after it, with `!`, the packages that the suite does not use: the FUSE suites
skip the S3 gateway, IAM, the shell and the workers, and the EC suite skips the mount. A
new package starts every such suite until someone excludes it. Later lines win, so an
exception to a `!` line goes below it.

A pull request that changes only versions in `go.mod` and `go.sum` is compiled, with all
build tags and as a 32-bit build, and runs no suites. They run with the new versions on
`master`. Add `full-ci` when an update is risky.

## Moving a suite

A suite belongs in the full set when it starts on most pull requests and does not test
one narrow area. Copy the `schedule` and `types` lines and the `if` of every job
from a suite that is already in it, such as `s3-iam-tests.yml`.
