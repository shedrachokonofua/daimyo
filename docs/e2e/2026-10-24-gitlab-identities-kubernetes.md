# GitLab identities and Kubernetes grant — production E2E (2026-10-24)

Proof that branch `grants-gitlab-kube` (design:
`docs/specs/2026-10-24-gitlab-identities-and-kubernetes-grant-design.md`)
runs in production: group git grants, per-agent GitLab identities with
per-task tokens, and the read-only Kubernetes grant.

## Shipped

- `grants-gitlab-kube` merged to `main` as `7f40da5` (11 commits from
  `a9f5ac4` to `7f40da5`). `main` then advanced to `0e818b8f` (two G22
  commits), `8a300c3` (kubectl in the coding harness images), `f55ca3b`
  (review fixes for this feature) and `9f56762` (a separate `omp-dev`
  harness image).
- Migrations `git_identities` and `git_memberships` are in the production
  database (`0045_workload_identity.sql` and the identity migrations applied
  by the chart's pre-upgrade migrate hook at revision 81). The live schema is
  at migration 46.

## Images deployed (digests, from the cluster)

| image | digest | built from |
| --- | --- | --- |
| daimyo-server | `sha256:917d1590c02695f47af86a0f6b383459f9e1c0a350520d8069d35e2b241caab4` | `f55ca3b`, tag `f55ca3b5215e…` (pipeline 8182) |
| daimyo-sidecar | `sha256:d07e327d211b328282873f940c945012a794be957e22e48bea5bb84d03647037` | `f55ca3b` build is byte-identical to the deployed `7f40da5`/`0e818b8f` one |
| daimyo-harness-omp | `sha256:324cc0c40c661fcf87e269cde49cf4ff63aa0e4390ec180bd6b037637e7e0d8b` | `8a300c3` (pipeline 8160), tag `8a300c3ca070…`; carries kubectl v1.36.5 |
| daimyo-harness-claude-code | `sha256:34bdeefdd0502ce4ce39b66f86358217b6ac31e8f5bb493027edb28fecabb3cf` | `8a300c3` (pipeline 8160), same tag |
| daimyo-harness-workflow-runner | `sha256:0779a1c1b27fea8b2ff1bdfd2f04ea924a9ffc4c6319cceee2f5dc0219bbfc30` | unchanged |
| daimyo-harness-omp-dev | `sha256:102be5e0cc74bc4979cf9f10fae0bbf060b52f5a952fcf619a078e45c58ec595` | `9f56762` (pipeline 8193), tag `9f56762752b5…` — recorded, not deployed |

Pipeline 8182 (`f55ca3b`) ran `build:daimyo-server` 38105, `build:daimyo-sidecar`
38106 and `build:daimyoctl` 38107, all successful, as were the whole check
stage plus `rust-test`, `rust-test-engine` and `python-test`. The pipeline's
only red job is `ts-test` (`script_failure`), which is why the publish job
skipped; the image jobs do not depend on it.

Pipeline 8193 (`9f56762`) rebuilt `build:harness-omp` as well and produced
`sha256:324cc0c4…` again (the deployed digest) before moving the `main`
tag to it; the deployed harness pins stay valid.

## Cluster changes (aether)

Applied with targeted plans from an isolated copy of the aether tree, because
aether's working tree carried another session's uncommitted Talos change.
For the stage A/B plans the copy held that file at the committed state, so
the plans contained only the listed resources. By the revision 84 plan the
other session had applied its sysctl, so the copy kept the line (matching
state) for the plan to stay limited to `helm_release.daimyo`.

### CRDs

`orgs.daimyo.shdr.ch` and `agents.daimyo.shdr.ch` were applied from
`../daimyo/deploy/helm/daimyo/crds` (helm does not upgrade CRDs from
`crds/`). Field-level comparison of the live schemas against the chart
afterwards shows no extra or missing paths on either CRD. The live
`Agent.spec.grants` list carries the `git` (`repo`, `access`) and
`kubernetes` (`serviceAccount`) variants.

### Helm release

| revision | when | server | sidecar | harness (omp / claude-code) | git config |
| --- | --- | --- | --- | --- | --- |
| 81 | 20:17 | `1239299a…` | `d07e327d…` | `903d25b8…` / `6e763a95…` | `git.adminTokenSecret` |
| 82 | 20:23 | `65b37f3e…` | `d07e327d…` | `903d25b8…` / `6e763a95…` | (other session's digest bump) |
| 83 | 21:39 | `65b37f3e…` | `d07e327d…` | `324cc0c4…` / `34bdeefd…` | `git.adminTokenSecret` |
| 84 | 23:34 | `917d1590…` | `d07e327d…` | `324cc0c4…` / `34bdeefd…` | `git.adminTokenSecret` |

Revision 83's plan contained exactly one change
(`module.home.module.kubernetes.helm_release.daimyo ['update']`) and its
values diff was the server tag alignment plus the two harness digests; the
chart re-rendered `daimyo-config` with `[git.adminTokenSecret] path =
"daimyo/gitlab-admin"` and the new `harness.images`.

Revision 84 pinned the review-fix server (`917d1590…`, `f55ca3b`, pipeline
8182) and left the sidecar digest alone (same build). Its plan, made from
the isolated copy of the aether tree with only the server tag changed,
contained exactly one resource (`helm_release.daimyo`, in-place) whose values
diff was the one `tag` line. Applied as aether `9659c0a daimyo f55ca3b:
review fixes for the git identities and kubernetes grants (deploy server
917d1590, helm rev 84)`. Two replicas Ready on the new digest, `/healthz`
200, migrations at 46.

### RBAC, namespaces and network

- ServiceAccount `personal-tasks/dev`, `automountServiceAccountToken: false`.
- ClusterRoleBinding `daimyo-personal-dev-view` → ClusterRole `view`.
- ClusterRole `cluster-read` (9 rules: nodes, persistentvolumes,
  storageclasses, CRDs, ingressclasses, priorityclasses,
  vulnerability/configaudit/exposedsecret reports, cilium policies and
  tracing policies, volume snapshots, cert-manager resources), bound by
  `daimyo-personal-dev-cluster-read` to `personal-tasks/dev`.
- Role + RoleBinding `personal-tasks/daimyo-token-request`
  (`serviceaccounts/token` `create` on `dev`) to
  `daimyo-system/daimyo-server`.
- Org `personal` (generation 4): `git: {identity: perAgent, allowedRepos:
  [so/*, seven30/*]}`, `kubernetes: {serviceAccounts: [dev]}`.
- OpenBao policy `daimyo-server` now includes
  `kv/data/daimyo/gitlab-admin` (`read`); the KV entry holds the
  `daimyo-broker` admin token (GitLab user id 3944, `is_admin: true`).
- Network, every task namespace (`personal`, `seven30`, `qa`, `cicada`):
  - `daimyo-tasks-egress`: no `egressDeny` any more (11 allow entries in
    `personal-tasks`, 7 elsewhere),
  - `daimyo-tasks-kubernetes-deny`: `egressDeny toEntities [kube-apiserver]`
    for `daimyo.shdr.ch/kubernetes NotIn [true]`,
  - `daimyo-tasks-kubernetes-allow`: `egress toEntities [kube-apiserver]`
    for `daimyo.shdr.ch/kubernetes = true`.

Stage B was a targeted plan of
`module.home.module.kubernetes.kubernetes_manifest.daimyo_tasks_egress`:
four in-place updates, `before` `egressDeny: [{toEntities: [kube-apiserver]}]`
→ `after` `null`, allow entries unchanged (11/7/7/7). Applied; the live
objects no longer carry `egressDeny`.

### Pods without the grant still cannot reach the API server

Checked twice, before and after the final run: `kubectl -n personal-tasks exec
<orion session pod> -c agent -- bash -c 'curl -sk --max-time 6
https://kubernetes.default.svc/version; echo EXIT=$?'` → no body,
`EXIT=28`. The pod carries `daimyo.shdr.ch/agent/org/project/task` labels and
no `daimyo.shdr.ch/kubernetes`, the selector of `daimyo-tasks-kubernetes-deny`.

## Identity reset before the run

The first run had created `daimyo-personal-grant-smoke` (hyphens) under the
pre-fix naming. Before the final run:

- GitLab user 3945 deleted with `hard_delete=true` (gone; the derived email
  `grant-smoke.personal@daimyo.invalid` freed for re-creation).
- Postgres, one transaction:
  `git_identities` and `git_memberships` for `personal`/`grant-smoke` each
  one row before, zero after (`DELETE 1` twice, `COMMIT`).

## E2E run

`daimyoctl run --server https://daimyo.home.shdr.ch personal/personal/grant-smoke.run
--file <twelve commands> --follow`, task `01M5RJDM5R3BJSR5DZ51M3DE3B`,
state `succeeded` 78 s after admission. One task, one shell session, twelve cases.
Agent `grant-smoke`: harness `omp` (`324cc0c4…`), model `moira/flash`,
`git = { repo = "so/*", access = "write" }`, `kubernetes = { serviceAccount =
"dev" }`. The task ran in `personal-tasks` with `KUBECONFIG` and the derived
`GIT_AUTHOR_*` set by the launcher.

| # | case | exit | output |
| --- | --- | --- | --- |
| 1 | clone `so/daimyo-grant-smoke` | 0 | `Cloning into 'granted'...` |
| 2 | commit | 0 | author `daimyo_personal_grant-smoke <grant-smoke.personal@daimyo.invalid>` |
| 3 | `git push -o merge_request.create … HEAD:smoke-final` | 0 | `View merge request for smoke-final: …/-/merge_requests/2`, `* [new branch] HEAD -> smoke-final` |
| 4 | `git push origin HEAD:main` | 1 | `GitLab: You are not allowed to push code to protected branches on this project.` `! [remote rejected] HEAD -> main (pre-receive hook declined)` |
| 5 | clone `seven30/ivy` into a writable directory | 128 | `remote: forbidden` / `fatal: … The requested URL returned error: 403` |
| 6 | control clone of `so/daimyo-grant-smoke` | 0 | `Cloning into 'control-clone'...` |
| 7 | `kubectl get pods -A \| head` | 0 | the header and nine pods across namespaces |
| 8 | `kubectl get nodes` | 0 | eight nodes, `v1.36.5` |
| 9 | `kubectl -n orion logs deploy/orion --tail=5` | 0 | orion log lines |
| 10 | `kubectl get secrets -A` | 1 | `Error from server (Forbidden): secrets is forbidden: User "system:serviceaccount:personal-tasks:dev" cannot list resource "secrets" …` |
| 11 | `kubectl -n orion delete pod --dry-run=server -l app=orion` | 1 | `Error from server (Forbidden): pods "orion-84dcdd9d59-s9xf7" is forbidden: … cannot delete resource "pods" … in the namespace "orion"` |
| 12 | `kubectl -n orion exec deploy/orion -- true` | 1 | `error: unable to upgrade connection: Kubernetes HTTP upgrades are not supported` |

Command 5's 403 is the sidecar refusing a path outside the grant (the proxy
answers 403 before GitLab sees it); command 6 is the control that shows the
same proxy cloning the granted repository, so the refusal is policy, not a
broken tunnel.

Compile-time refusals, from throwaway Agent CRs applied beside the smoke
agent and deleted after reading the conditions:

- `git = { repo = "qa/*" }` → `Ready=False`, reason `GitGrantInvalid`, message
  `git grant "outside" repo "qa/*" is outside org git.allowedRepos`;
- two `kubernetes` grants in one revision → `Ready=False`, reason
  `KubernetesGrantInvalid`, message `a revision carries at most one
  kubernetes grant, found 2`.

## After the run

- GitLab user 3946 `daimyo_personal_grant-smoke`, `grant-smoke.personal@
  daimyo.invalid`, active, `is_admin=false`; its only membership is group
  `so` (id 74) as Developer (30). The group's member list shows no other
  entry for the agent.
- `GET /personal_access_tokens?user_id=3946`: one token,
  `daimyo:01M5RJDM5R3BJSR5DZ51M3DE3B`, scopes `[write_repository]`, last used
  2026-10-25T03:43:07, `revoked: true`, `expires_at` 2026-10-26 (the UTC day
  after the grant deadline, per the fix).
- MR !2 `smoke-final` is authored by `daimyo_personal_grant-smoke` and its
  head commit `0dcbc601` names that user; `main` stayed at its initial commit
  `1fa4d114`.
- `git_identities`: one row (personal, grant-smoke, 3946).
  `git_memberships`: one row (`group`, `so`, 74, 30).
- The task's pod and grants Secret are gone from `personal-tasks`.

## Cleanup

Deleted after the evidence above was read: the Agent CR `grant-smoke`; the
GitLab user 3946 (`hard_delete=true`; `GET /users` reports it gone); the
`git_identities`/`git_memberships` rows for `personal`/`grant-smoke` (one
transaction, one row each → zero). The scratch project 443 accepted the
delete (`202`) and GitLab renamed it
`so/daimyo-grant-smoke-deletion_scheduled-443` with
`marked_for_deletion_on: 2026-10-25`; the repository, its branches
(`smoke-branch`, `smoke-final`) and MRs !1/!2 go with it when GitLab's
adjourned-deletion worker runs. `personal-tasks` holds only the registry pull
secret; no task pods or grants Secrets remain. The broker admin token file
read from OpenBao (`/tmp/gl-admin`) was shredded.
