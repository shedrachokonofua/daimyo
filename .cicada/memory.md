# Repository memory — daimyo

Durable traps for autonomous and interactive agents (this repo has no root `AGENTS.md`). Keep this file ≤40 lines, public-safe, and free of volatile state; edits require a human-reviewed MR.

## Builds, Offline SQLx & Pinned Molecule
- CI compiles and checks with `SQLX_OFFLINE=true` against committed `.sqlx/`. After changing any compile-time SQLx query, run `task sqlx:prepare` against the dev stack and commit updated `.sqlx/` files.
- Run `bash scripts/prepare-molecule.sh` before `cargo clippy`, `build`, `test`, or `sqlx:prepare` (as `Taskfile.yml` does).
- If a new local crate enters `daimyo-molecule`'s dependency graph, add `<path>/**/*` to `build:daimyo-molecule` `paths` in `.gitlab/ci/images.yml`; `scripts/check-molecule-inputs.sh` fails `build` otherwise.

## CI Services, Caching & Runner Traps
- Reach CI `services:` (`postgres`, `minio`) by their `alias` hostname, never loopback.
- NATS JetStream runs inside the test job (`127.0.0.1:4222`, monitor `:8222`), not as a service container (the service container intermittently failed to start).
- Non-shell CI images (e.g., `ci-oci`) require `entrypoint: [""]`. Keep protected image/publish jobs gated by `protected_rules` (default branch/tags), never unprotected MR jobs.
- CI sets `RUST_TEST_THREADS=2` because runner pods have 2 CPUs and wider concurrency starves lease renewals.
- Before workspace tests, run `psql "$DAIMYO_TEST_DATABASE_URL" -f deploy/dev/initdb.sql` so API/engine roles exist, and ensure the `s3://daimyo-dev` bucket exists.
- `scripts/ci-cargo.sh` reuses a locked per-`(project, protected, job)` cache slot in `$TMPDIR` because `/ci/builds` is a fresh `emptyDir` with new mtimes.

## Database, RLS & Migrations
- `crates/daimyo-store/migrations/` is append-only; check the highest migration number on `origin/main` before adding one. Keep migrations additive for older servers during rollout.
- Servers hold a run row while querying related tables on a second connection. When migrating shared tables (e.g., `tasks` and `workflow_runs`), lock all required tables up front with a short `lock_timeout` (`100ms`) in a retry loop (see `0151_lease_groups.sql`) to avoid deadlocks.
- Tenant tables enforce PostgreSQL row-level security per org; singleton loops use Postgres advisory locks. Never bypass RLS or drop org scoping in recall/memory queries.
- Local peer-auth superuser access uses `-U postgres -d daimyo`, not `-U daimyo`.

## Prompt Cache & Memory Injection
- Do not mutate static `system_prompt` or skill catalogs mid-session; prompt-prefix mutations bust provider prompt caches.
- `daimyo-workload` injects `MEMORY.md` plus the 3 newest journals via user input (not `system_prompt`) on new runner processes, mtime changes, and every `30` turns (`GIVEN_AGAIN_AFTER_TURNS = 30`). Respect caps: `200` lines / `25 KiB` index; `150` lines / `12 KiB` journal.

## Public Mirror Safety
- This repository is public and mirrored to GitHub on protected branches. Never commit private IPs, secrets, tokens, emails, or internal-only hostnames.
