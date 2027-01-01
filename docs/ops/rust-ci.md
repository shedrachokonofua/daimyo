# Rust CI

Build, Clippy and both regular Rust test jobs use the pinned
`so/ci-templates` Rust cache component. A runner locks one slot per
project, protection level and job, independent of the runner's concurrency
index. Unprotected jobs use `/ci/tmp`. Protected jobs use their own
runner's `/var/cache/cargo` mount. The two volumes have different owners
and backing directories. No job waits on a busy slot.

Each job keeps its own checkout, Cargo configuration and credentials.
The slot stores compiled output and registry downloads separately. Unchanged
source files in both Daimyo and the prepared Molecule checkout recover their
previous timestamps by content. Cargo checks dependencies and flags.
`crates/daimyo-store/build.rs` watches the migrations directory. The cache
timestamps the directory by membership and content so deletes, renames and
branch reversions rebuild the embedded SQLx migrations. A change to offline
`.sqlx` metadata, Cargo configuration, compiler or checkout path resets
compiled output while keeping registry downloads.

## Troubleshooting

- The job log says either `Rust cache enabled` or `Cargo using job storage`.
  Job storage means the cache is disabled, busy, unavailable or low on space.
  Set `DAIMYO_LOCAL_CACHE=0` for a clean run.
- The build keeps incremental state for the engine and API. Above 8 GiB
  it drops incremental data first and clears only the target if still
  oversized. Admission reserves the controller's 80 GiB floor plus 8 GiB
  per active slot on this mount, using measured free space. Low space
  leaves the warm slot intact. The MR volume
  reaps idle slots after 24 hours. Protected slots persist on their own
  volume.
- The full workspace test target can exceed 12 GiB. While holding its
  slot lock, the job runs `cargo clean --workspace --offline` after tests
  to discard workspace outputs and retain compiled dependencies. The
  smaller engine job can keep its binaries too. Both run the tests on
  each invocation. An interrupted job may leave a large target for the
  next slot-size check.
- Verification jobs use GitLab archives keyed by ref protection, job,
  profile, lockfile and toolchain. The ref flag keeps normal MR writes
  apart from main even when GitLab gives both the same suffix. They
  still share a medium runner. The optimized models and deep kernel tests archive
  release dependencies. Debug tests archive debug dependencies. A local
  archive can miss when GitLab assigns the job to another concurrency
  index. The four heavy jobs disable these archives.
- Runner cleans the working tree at job end after cache upload. This
  releases temporary targets even when the checkout sits idle.
  The Git metadata, cache archives and mounted slots remain available.
- Heavy jobs retry once for a GitLab runner system failure. A compiler,
  service or test failure remains visible and gets no automatic retry.
- The image reads the workspace compiler channel and component list from
  `rust-toolchain.toml`. Its build checks rustc, Cargo, rustfmt and Clippy
  offline. A base image update leaves the workspace compiler unchanged.
- If `deploy/ci` or `rust-toolchain.toml` changes, run
  `bash scripts/check-ci-image.sh` to print the
  new `DAIMYO_CI_INPUTS` value for `.gitlab-ci.yml`. The changing pipeline uses
  its SHA image. Subsequent pipelines use the content tag published on main
  so nodes with an old cached `latest` use the current tools.
  Every main pipeline checks for that tag and builds it if missing, including
  when a later merge canceled the original image preparation.

## Test selection

`rust-preflight` rejects duplicate numeric SQLx versions and incomplete
up/down pairs before starting any heavy Rust job. Run
`python3 scripts/ci_rust.py check` from the repository root to reproduce it.

On detached, unprotected merge requests that only change package-local Rust
sources, CI tests the changed packages and every transitive workspace
consumer. Cargo metadata includes dev, build, optional and target-specific
dependencies. A sidecar edit also runs Molecule tests. Build and Clippy
still check the entire workspace.

Run `python3 scripts/ci_rust.py plan` in the job to see the selection.
`"packages": null` means full coverage. Missing or unrelated history, a
checkout mismatch, manifests, migrations, shared inputs, unknown paths,
protected refs, tags and explicit branch pipelines all use full tests.
Set `DAIMYO_FULL_TESTS=1` to force them. The workspace and engine jobs
partition that selection. A binaries-only pipeline has one combined job.

When `main` is red, a selected merge request run can pass while a skipped
package still fails on `main`. A repair for a red `main` must have a full
run before merge. Check `python3 scripts/ci_rust.py plan`: it shows
`"packages": null` for a full run.

The workspace and engine jobs end their script output with
`== Rust test recap ==`, on success and on failure. A log reader that only
shows the end of a long job log still shows it.

- The first part repeats the complete output of each `tests/<name>.rs`
  binary whose file the MR adds or changes, under `crates/` or `bins/`.
  Packages that share a file name are all repeated. The limit is 100 KiB.
  A binary that does not fit is named there, and its output stays higher up.
- The second part lists every test binary that ran, and doc tests, with
  its `test result` line. `no test result line` means it did not report
  one, for example after a crash.

Without a usable MR base, such as on main, only the second part is printed.
The recap never changes the job result: the script exits with Cargo's
status, or 128 plus the signal number.

The native workspace defaults to two libtest workers. The engine suite
sets `LIBTEST_THREAD_LIMIT=4` on both MR and protected runners. The
thread selector honors a smaller live budget, `CARGO_BUILD_JOBS` or
`RUST_TEST_THREADS`. Without a runner budget it falls back to two.
Lower `RUST_TEST_THREADS` to reduce concurrency without changing coverage.

Compare cache restore, script and archive durations separately in the
GitLab trace. Measure the full pipeline separately from the build job.

## Dagger 1 MR checks

`pilot:dagger-1` is advisory and manual on unprotected MRs. After the
dedicated socket is verified, `DAGGER_MR_AUTO=1` enables automatic execution.
The client and module use the same immutable so/ci-templates revision as
the rest of the pipeline. The authoritative test jobs remain independent.

GitLab runs `scripts/prepare-molecule.sh` in the digest-pinned Rust image
on the MR engine. This gives the script Python 3.11 or newer even when
the CLI image has no Python. The check waits for Rust preflight when
present. It can run after the one-day revision artifact expires.

On an authorized MR worker, use a fresh Daimyo checkout, so/ci-templates
at the ref in `.gitlab/ci/images.yml`, the matching CLI and a 0022 umask.
If you already prepared Molecule locally, omit `--prepare-molecule`.

```sh
export DAGGER_ENGINE=unix:///run/dagger-mr-v1/engine.sock
export MOLECULE_GIT_URL=https://gitlab.home.shdr.ch/so/molecule.git
bash "$TEMPLATES/tests/dagger-1/daimyo.sh" "$PWD" --prepare-molecule --groups budgets canary
```

The groups share one generated client and an engine package archive.
Successful results are cached separately. Each execution gets its own
Postgres, JetStream and RustFS. For a fresh budgets run, replace
`--groups budgets canary` with `test --daimyo=true --filter 'binary(=budgets)'`.
Agents without socket access can read the job for their exact commit with
`ci_status`. Its result covers these two suites only.

`pilot:dagger-1:workspace` is a separate manual parity check on unprotected
MRs. It stays manual even with `DAGGER_MR_AUTO=1`. Select it on a revision
that runs both full native test jobs. The pinned client builds the full
workspace archive with at most two Cargo workers to keep concurrent links
within the pilot memory budget. It then runs nextest with fresh services
and at most four workers. Lower runner limits still apply.
Compare the test names by suite in `dagger-workspace.xml` with both native
jobs at that SHA. A matching total alone cannot detect a swapped test.
The job requires test cases and a zero nextest status in
`dagger-workspace.exit`. GitLab keeps both files on test failure.
Native jobs remain required.

## Protected images

The native and Molecule jobs pass the runner's `CARGO_BUILD_JOBS` into
BuildKit. The planner, dependency cook and component stages consume it
as a build argument. Each Cargo invocation has its own limit. Separate
images and stages may still compile at the same time. The opt-in branch
build passes the same argument when available. Direct builds without an
argument keep Cargo's default. The final runtime images inherit no limit.

Protected tags rebuild every image. On main, test directories, benches,
examples and property-test regressions do not trigger a native or Molecule
compilation. The existing `tag-unchanged` job still publishes each release
image under the commit SHA. A missing source tag fails publication.
Builds already required by a commit stay non-interruptible. In particular,
`daimyoctl` embeds its matching sidecar revision.

Run `bash scripts/check-molecule-inputs.sh` after a workspace debug build.
It checks the Molecule dependency graph, rejects unknown package directories
and checks the five binaries' compiler dependency files for test inputs.
