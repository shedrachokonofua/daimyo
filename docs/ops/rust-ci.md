# Rust CI

The build and Clippy jobs run the whole workspace. Each job holds a separate
directory lock in the runner's existing `/ci/tmp` volume. A slot belongs to
one project, ref protection level and job type on one node. Jobs on other
nodes warm their own slots. No job waits for another job's lock.

The checkout in `/ci/builds` is new on every run. The job uses rsync checksums
to copy changes to a stable path, preserving timestamps on unchanged inputs.
Cargo then decides which crates need to rebuild. The slot also holds Cargo's
home and target directory. Changes to the toolchain, Rust flags, SQLx metadata,
migrations, Cargo configuration or Molecule preparation reset the slot.

## Troubleshooting

- The job log says either `Cargo using node-local` or `Cargo using job storage`.
  Job storage means the cache is disabled, busy, unavailable or low on space.
  Set `DAIMYO_LOCAL_CACHE=0` for a clean run.
- The build keeps incremental state for the engine and API. Above 8 GiB it
  drops incremental data first and clears the slot if still oversized. With less than
  16 GiB free it clears its own locked slot and uses job storage. These checks
  happen at job start. The runner removes idle temporary directories after
  24 hours. Test jobs continue using GitLab cache archives.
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
