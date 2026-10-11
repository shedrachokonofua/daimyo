# E2E campaign 2, area S: operations (disposable installs)

Tester: TestS. Date: 2026-10-11. Scope: `docs/ops/upgrades.md` followed literally, the chart migrate hook, `--atomic`, `scripts/nats-coordinated-restart.sh`, CNPG fresh install, owner-password source, CNPG ScheduledBackup. Prod (`daimyo-system`, `org-qa`) was read-only. All mutations ran in three disposable installs, all torn down.

## Inputs

| Role | Chart | Images (by digest, from the registry API) |
|---|---|---|
| Old release | `b370c7671` (`deploy/helm/daimyo`, `git archive`) | server `sha256:39f48214…6005`, sidecar `sha256:49e0fc89…a9df5`. Migrations 0001–0022, a clean prefix. |
| New release | `3c85bf7` (prod's chart) | server `c3244e3` = `sha256:76afcc50…9599`, sidecar `sha256:c3858741…dc5c`. |
| CNPG install | `adab513` (renders ScheduledBackup) | same `c3244e3` images. |
| Echo agent | — | `c3244e3` echo-agent `sha256:c97db96d…3140` |

Charts were exported with `git archive` from the Coder repo. Helper scripts live in the Mac scratch dir `/tmp/s-ops` (not committed). Helm is v4.2.2 on the Mac, and that version matters for D1 and D5.

Disposable installs (all torn down; see Cleanup):
- **A** `daimyo-e2e-bcfa3403` (org `e2ebcfa3`): dev-postgres, 3-node NATS, 2 server replicas. Old → new upgrade, failed migration, NATS restart.
- **B** `daimyo-e2e-3783cb29`: first CNPG attempt. Abandoned after my own variable-expansion bug (see "Own errors"). Not counted as evidence.
- **C** `daimyo-e2e-cd9eeadd` (org `e2ecd9ee`): fresh CNPG install, owner secret, backups.

## Checks

| ID | Check | Result | Evidence |
|---|---|---|---|
| S-1 | Upgrade old → new through the migrate hook with new migrations (0024–0027) | **PASS** | A: revision 2 (old, 0001–0022), then revision 3 (new). Hook recorded migrations 24–27 at 07:26:31Z, before the server pods rolled (07:26:35Z). Pods rolled to the `c3244e3` digest. `_sqlx_migrations` = 27 with 26 rows, since 0023 never existed. Post-upgrade: `/readyz` 200, JWKS for the org served, echo task `succeeded` (`result.echo` matched), MCP `initialize` 200 with `protocolVersion` 2025-06-18. The literal upgrade used Helm's default server-side apply plus `--atomic`, with no workaround. |
| S-1a | CRD step from the runbook (`kubectl apply --server-side --force-conflicts=false -f crds/`) | **PASS (dry run only)** | `--dry-run=server` passed. Warning on every CRD: `failed to migrate kubectl.kubernetes.io/last-applied-configuration … conflict with "kubectl-client-side-apply"`. A real apply was **not** run: the CRDs are cluster-wide and shared with prod, and the e2e rules forbid touching them. Content is identical from c3244e3 through adab513 (`git diff --stat` empty). Live CRDs match c3244e3 except the last-applied annotation (`kubectl diff`, 12 changed lines, all annotation blobs). So the real step would be a no-op for the schema. |
| S-2 | A failed migration leaves old pods running (`--atomic`) | **PASS** | Old release (b370c7671) at 0001–0022. Planted `CREATE INDEX approvals_tool_task_allow_idx` so migration 24's own `CREATE INDEX` collides. Upgrade to `c3244e3`: hook Job failed (`relation "approvals_tool_task_allow_idx" already exists`, from the hook pod log). Helm rolled back to revision 2 (`Rollback to 2` = revision 4). Server pods before and after: same UIDs `ac08fa41…`, `21c4e7e7…`, same start `07:34:15Z`, same old digest. Echo on the old pods during the failed upgrade: `succeeded`. Migrations stayed at 22 (the 0024 transaction rolled back). Dropped the index and retried: succeeded (revision 5, migrations 27). |
| S-2a | Failure message quality | **FAIL (minor)** | The Helm error is `pre-upgrade hooks failed: … Job Failed. failed: 4/1`. The actual SQL error only appears in the failed hook pod's logs. Four failed migrate pods were left after the rollback (backoffLimit 3). |
| S-3 | `scripts/nats-coordinated-restart.sh` in a disposable install (3-node NATS) | **FAIL** (script) | (a) `--wait-helm` never returns: after 300 s it reports `helm release … still 'True'`. (b) Without `--wait-helm`, step 1 aborts at once: `The StatefulSet … is invalid: spec.updateStrategy.rollingUpdate: … only allowed for updateStrategy 'RollingUpdate'`. The merge patch keeps the existing `rollingUpdate: {partition: 0}`. The script exits before touching any pod (pod UIDs and StatefulSet strategy unchanged). See D5. |
| S-3a | Remaining script steps, run by hand (same as the script's body) | **PASS (manual)** | Patch `{"type":"OnDelete","rollingUpdate":null}`, delete the three NATS pods together (all deleted within 1 s), `/healthz` ok on all three within 3–24 s (`wget` in the `nats` container works), restore `RollingUpdate` with `partition 0`, echo task still succeeds. New pod start times 07:33:21–33Z. |
| S-3b | `--wipe-jetstream` | **BLOCKED** | It runs after the step-1 patch, which fails the same way (S-3). Not run, to avoid destroying JetStream state for nothing. |
| S-4 | Fresh install with the chart's hook on (dev-postgres, old chart) | **FAIL (known gap, confirmed)** | `helm install` with defaults failed in two ways. (a) Server-side apply rejected the hook Job: `field not declared in schema` at `…initContainers[name="wait-for-db"].resources.securityContext` (D1). (b) With `--server-side=false`, the Job ran and hit its 600 s `activeDeadlineSeconds` (`DeadlineExceeded`). At that moment `dev-postgres` StatefulSet and Service did not exist yet, so `wait-for-db` could not connect (D2). Before the install, the default `crds/` install also failed on the shared CRDs (`conflict … kubectl-client-side-apply`; D6). Workaround used: `--skip-crds`, `--server-side=false`, `migrate.enabled=false` for the first install, then `helm upgrade` with the hook on. |
| S-5 | Owner-password source (`<cluster>-app`) | **PASS** | Render: chart `3c85bf7` and `adab513` mount `daimyo-pg-app` for `pg-owner` (the render-config initContainer and migrate hook). The old chart `b370c7671` mounts `secrets.postgres` (the superuser secret), which is the bug 3c85bf7 fixed. Live (C): `pg-owner` volume in the server pod = `daimyo-pg-app`. The hook's migrations ran as owner (`daimyo`) and succeeded. `daimyo-pg-app` keys: `password`, `username`, `uri`, `pgpass`, and more. |
| S-5a | CNPG managed roles `daimyo_api` / `daimyo_engine` | **FAIL (major)** | Chart default `secrets.postgresApi/postgresEngine` = `daimyo-postgres-api` / `-engine`, and the chart comment says CNPG generates them when absent. CNPG does not: `managedRolesStatus.cannotReconcile: username key doesn't exist inside the secret` (D3). In a first attempt, I pointed both at `daimyo-e2e-postgres` (the superuser password). Server then failed `password authentication failed for user "daimyo_api"`. Fixed by creating basic-auth Secrets with `username` and `password` before the install. Roles then `reconciled`. |
| S-5b | `cnpg.storageClass` default | **FAIL (major)** | Chart default `cnpg.storageClass: null`. aether admission policy `cnpg-require-ceph-rbd-storage` blocks the Cluster: `CloudNativePG PGDATA storage must explicitly use ceph-rbd`. Prod sets `storageClass: ceph-rbd` explicitly. Fixed with `--set cnpg.storageClass=ceph-rbd` (D4). |
| S-6 | CNPG fresh install (C), full path | **PASS, with workarounds** | Hook off, then Cluster `Cluster in healthy state` in ~90 s (2 instances). `ContinuousArchiving: Continuous archiving is working`. Hook-on `helm upgrade --atomic`: migrations 0001–0027 applied as owner, release `deployed` at revision 2. Server pods Ready. Echo `succeeded`, JWKS, `/readyz` 200, MCP `initialize` 200. |
| S-6a | Literal fresh install with the hook on (CNPG) | **FAIL (known gap, confirmed)** | `INSTALLATION FAILED: failed pre-install: … Job/…-migrate not ready … DeadlineExceeded`. Cluster, `-rw` Service, and `daimyo-pg-app` did not exist at hook time (D2). |
| S-7 | CNPG ScheduledBackup renders (adab513), default values | **PASS** | `helm template` renders `ScheduledBackup` `<cluster>-daily`, `schedule: "0 0 3 * * *"`, `method: barmanObjectStore`, and `backup.retentionPolicy: "30d"` on the Cluster. With `cnpg.backup.enabled=false` no ScheduledBackup renders. |
| S-7a | ScheduledBackup runs (C, schedule overridden to every 2 min) | **PASS** | Backup `daimyo-pg-daily-20261011080400` `completed`, `lastSuccessfulBackup=08:04:34Z`, a second Backup `running`. Objects in the disposable bucket: `s3://daimyo-e2e/cnpg-cd9eeadd/daimyo-pg/{base/20261011T080430,wals/…}`. Nothing written to prod's `daimyo-backups`. |
| S-7b | Retention (`30d`) prunes old backups | **BLOCKED** | CNPG retention is day-granular, so pruning cannot be observed in one session. Not verified. |

## Defects

**D1. Migrate hook Job fails server-side apply on fresh installs (Helm 4).** Severity: major.
- Repro: `helm install <rel> deploy/helm/daimyo -n <ns> --set migrate.enabled=true` on a cluster with Helm 4.2.2 (default `--server-side`).
- Evidence: `failed pre-install: … server-side apply failed for object … batch/v1, Kind=Job: failed to create typed patch object: …initContainers[name="wait-for-db"].resources.securityContext: field not declared in schema`. With `--server-side=false` the API server drops the field with `Warning: unknown field "spec.template.spec.initContainers[0].resources.securityContext"` and the container runs without its security context (PodSecurity restricted warnings).
- Cause: `templates/_dbinit.tpl` (wait-for-db) nests `securityContext` under `resources:`. Present in `b370c7671`, `3c85bf7` and `adab513`.
- Note: the same Job applied fine as an upgrade under server-side apply (A, S-1). So the failure is install-only, not consistent across operations.
- Component: chart (`deploy/helm/daimyo/templates/_dbinit.tpl`).

**D2. The migrate hook cannot succeed on a fresh install.** Severity: major.
- Repro: fresh install, hook on, dev-postgres or CNPG. Pre-install hooks run before any release resource (the DB Service/StatefulSet/Cluster) exists.
- Evidence: Job `DeadlineExceeded` at 600 s (`activeDeadlineSeconds`), with no `dev-postgres` StatefulSet or Service (A) and no CNPG Cluster, `-rw` Service or `daimyo-pg-app` (B, C). The runbook (`docs/ops/upgrades.md`, "a fresh install whose CNPG Cluster is still creating its `-rw` Service succeeds") and the chart's `wait-for-db` comment are wrong: the Service does not exist yet.
- Workaround used: first install with `migrate.enabled=false`, then `helm upgrade` with the hook on (applied 0001–0022 in A, 0001–0027 in C).
- Component: chart hook ordering; runbook.

**D3. CNPG-managed role Secrets are not created, and the chart says they are.** Severity: major.
- Repro: `cnpg.enabled=true`, chart defaults for `secrets.postgresApi/postgresEngine`, no pre-created Secrets.
- Evidence: `managedRolesStatus.cannotReconcile: {"daimyo_api":["username key doesn't exist inside the secret"], …}`. Roles stay `pending-reconciliation`. The chart's `cnpg.yaml`/`values.yaml` comments say CNPG generates the passwords "when they do not exist yet". CNPG does not generate them, and `username` must be present.
- Also: when I pointed those names at a Secret with only `password`, the server failed `password authentication failed for user "daimyo_api"`.
- Component: chart (`cnpg.yaml` comments, `values.yaml` `secrets.*`) and the runbook (no CNPG secret prerequisites).

**D4. Fresh CNPG install with chart defaults is rejected by aether policy.** Severity: major.
- Repro: `cnpg.enabled=true` with defaults (`cnpg.storageClass: null`).
- Evidence: `resource Cluster/<ns>/daimyo-pg was blocked due to the following policies: cnpg-require-ceph-rbd-storage … PGDATA storage must explicitly use ceph-rbd`. Prod's Cluster sets `storageClass: ceph-rbd`, so the prod values file must set it; the chart default does not.
- Component: chart default (`values.yaml` `cnpg.storageClass`), or the prod values file. Not documented in the runbook.

**D5. `scripts/nats-coordinated-restart.sh` cannot run.** Severity: major (blocks the documented NATS procedure; no state change, so not critical).
- (a) `--wait-helm`: `helm status "$release" -o json | sed -n 's/.*"status": *"\([^"]*\)".*/\1/p' | head -1` matches the first `"status"` in the JSON, which is a `"True"` (not `info.status`, which is `deployed`). The loop waits until the deadline and dies with `still 'True' after 300s`. Repro: `scripts/nats-coordinated-restart.sh --wait-helm <ctx> <ns> <release>` on any deployed release.
- (b) Step 1: `kubectl patch statefulset … --type merge -p '{"spec":{"updateStrategy":{"type":"OnDelete"}}}'` keeps the existing `rollingUpdate: {partition: 0}`. The API rejects it: `spec.updateStrategy.rollingUpdate: Invalid value: … only allowed for updateStrategy 'RollingUpdate'`. Every run fails at step 1, since the StatefulSet always carries `rollingUpdate` (also after the script's own restore step). Repro: `scripts/nats-coordinated-restart.sh <ctx> <ns> <release>` on any install.
- Fix hint for the owner: the patch needs `"rollingUpdate": null` (verified by hand in S-3a).
- Component: `scripts/nats-coordinated-restart.sh`.

**D6. Fresh `helm install` of the chart conflicts with the shared CRDs, and the runbook says the chart does not install CRDs.** Severity: major.
- Repro: `helm install <rel> deploy/helm/daimyo -n <ns>` (no `--skip-crds`) on a cluster where the daimyo CRDs were created or applied client-side (aether).
- Evidence: `INSTALLATION FAILED: failed to install CRD crds/daimyo-agents.yaml: conflict occurred while applying object … conflict with "kubectl-client-side-apply" … .spec.versions`.
- The runbook says "The CRDs in `deploy/helm/daimyo/crds/` are not installed by the chart", but Helm installs `crds/` on the first install unless `--skip-crds` is passed. The runbook never mentions `--skip-crds`.
- Component: runbook (`docs/ops/upgrades.md`) and the chart's `crds/` layout.

**D7. Runbook is stale in three places.** Severity: minor.
- `--atomic` is deprecated in Helm 4.2.2 (`Flag --atomic has been deprecated, use --rollback-on-failure instead`).
- The runbook says to derive digests with `crane digest`. `crane` is not installed on the Mac; the registry API (`glab api projects/so%2Fdaimyo/registry/repositories/<id>/tags/<sha>`) gave the digests. Also, old SHAs often have no tag (e.g. `161b2b0c` has no `daimyo-server` tag), so the rollout target must be a tagged commit.
- The NATS ordering is contradictory: "run it after `helm upgrade` … or let it wait", but `--atomic` implies `--wait`, so the StatefulSet would roll during the upgrade before the script parks it. [INFERENCE from the script's code; not tested with a NATS config change.]

**D8. Migrate Job failure is opaque.** Severity: minor. See S-2a. The Helm error reads `Job Failed. failed: 4/1` with no migration error; the cause is in the failed hook pod's logs. Failed hook pods remain after rollback.

**D9. The e2e gate never exercises the migrate hook.** Severity: minor (process gap, not a product defect). `scripts/e2e-aether.sh` runs `helm template | kubectl apply`, disables `migrate.enabled`, and runs its own migration Job. So no campaign run has ever used a Helm release, and no run has tested upgrade, `--atomic` or the hook.

## Own errors (not defects)

- Install B: `source sets.sh … --set secrets.postgres=$REL-pg-super` expanded `$REL` before it was set. That produced `superuserSecret: -pg-super`, `endpointURL: http://e2e-s3..svc.cluster.local:9000`, and a broken WAL archive (`barman-cloud-check-wal-archive exit status 4`). Also, a role Secret named `-pg-api` and a hook stuck on it. Install C used the correct values, and archiving reports working. Install B was torn down.
- My first A install used `image.tag` from an empty shell variable, so the server pods pulled `daimyo-server:0.1.0` (`ErrImagePull`). Reinstalled with literal digests.

## Prod observations (read-only)

- Prod `daimyo-pg` cluster: `Cluster in healthy state`, `storageClass: ceph-rbd`, `lastSuccessfulBackup 2026-10-11T05:26:24Z` (a base backup exists).
- Prod has a completed Job pod `daimyo-migrate-0016-hcmqp` (20h old) in `daimyo-system`. Not mine; a leftover from an earlier manual migrate.
- Prod CRDs are identical to c3244e3 through adab513 (see S-1a).

## Cleanup

Every install was torn down by exact name (`teardown.sh`): helm releases, namespaces `daimyo-e2e-<id>`, `org-e2e<id5>`, `e2e<id5>-tasks`, Orgs `e2ebcfa3`, `e2e3783c`, `e2ecd9ee`, deploy tokens 112, 118, 119 (`revoked`/gone). Verified: no namespaces, ClusterRoles or ClusterRoleBindings left; no PVs. The seven shared daimyo CRDs are still present and unchanged (the CRD step was dry-run only). No prod resource was created, changed or deleted.

## Checks summary

PASS: S-1, S-1a (dry run), S-2, S-3a (manual steps), S-5, S-6, S-7, S-7a
FAIL: S-2a (minor), S-3 (script), S-4 (known gap, confirmed), S-5a, S-5b, S-6a (known gap, confirmed)
BLOCKED: S-3b (behind S-3), S-7b (retention needs more than one day)
