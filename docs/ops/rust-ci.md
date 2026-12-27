# Rust CI

Build and Clippy check the whole workspace using the pinned
`so/ci-templates` Rust cache component. Each runner locks a separate slot
per project, protection level and job. Unprotected jobs use `/ci/tmp`.
Protected jobs use their own runner's `/var/cache/cargo` mount. The two
volumes have different owners and backing directories. No job waits on a
busy slot. GitLab archives remain disabled for these two jobs.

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
  oversized. Admission reserves 80 GiB for the build host, 16 GiB for
  the two possible writers in the other lane and 8 GiB per active slot
  in this one. Low space leaves the warm slot intact. The MR volume
  reaps idle slots after 24 hours. Protected slots persist on their own
  volume. Tests continue using their separate GitLab cache archives.
- Heavy jobs retry once for a GitLab runner system failure. A compiler,
  service or test failure remains visible and gets no automatic retry.
- If `deploy/ci` changes, run `bash scripts/check-ci-image.sh` to print the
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

Compare cache restore, script and archive durations separately in the
GitLab trace. Measure the full pipeline separately from the build job.

## Protected images

Protected tags rebuild every image. On main, test directories, benches,
examples and property-test regressions do not trigger a native or Molecule
compilation. The existing `tag-unchanged` job still publishes each release
image under the commit SHA. A missing source tag fails publication.
Builds already required by a commit stay non-interruptible. In particular,
`daimyoctl` embeds its matching sidecar revision.

Run `bash scripts/check-molecule-inputs.sh` after a workspace debug build.
It checks the Molecule dependency graph, rejects unknown package directories
and checks the five binaries' compiler dependency files for test inputs.
