# Group git grants, per-agent GitLab identities, and a Kubernetes grant

Status: design, 2026-10-24, for review by Shedrach. Branch `grants-gitlab-kube`. Motivated by an Orion `dev` agent (Orion `docs/subagents-research.md`) that needs to push to every repository in `so` and `seven30` and to work in a few cluster namespaces.

Three changes, in build order:

1. **Group git grants.** `git.repo` accepts `<group>/*`.
2. **Per-agent GitLab identities.** The broker gives each agent its own GitLab user and mints a short-lived token per task, instead of handing every agent the org's shared bot token.
3. **Kubernetes grant.** The broker mints a ServiceAccount token bound to the task's grants Secret, and the sidecar proxies the API server, so kubectl works without any credential entering the agent container.

## 1. Group git grants

Today `repo` is an unchecked string matched in the sidecar as the exact prefix `/<repo>.git` (`bins/daimyo-sidecar/src/config.rs:169-185`); compile and API admission do not validate it (`crates/daimyo-config/src/compile.rs:570-575`, `crates/daimyo-api/src/routes/managed.rs:630`).

- **Syntax.** `repo` is `seg(/seg)*` or `seg(/seg)*/*`. A segment is GitLab's path charset (`[A-Za-z0-9_.-]`, not starting with `.` or `-`, not ending in `.git` or `.atom`). `*` is allowed only as the whole last segment and means every project under that namespace, subgroups included. Nothing else is a wildcard.
- **Validation.** `validate_git_grants` runs at revision compile and at API admission, with a new `ConditionReason::GitGrantInvalid`. Today a malformed repo fails silently at request time.
- **Match.** For `so/*`, the request path must be `/so/<sub/…/project>.git/<service>`. The repository part must parse under the syntax above. `<service>` stays exactly `info/refs`, `git-upload-pack` or `git-receive-pack`. Paths with percent-escapes, `..`, `//` or a trailing `.git` inside the repository part are refused. Matching is case-sensitive, as today. `access: read` still refuses `git-receive-pack` and `service=git-receive-pack`.
- **Org allowlist.** `Org.spec.git.allowedRepos` (patterns of the same syntax, default empty, meaning any) bounds what that org's agents may grant themselves. A grant whose pattern is not inside an allowed pattern fails compile. Without it, an org config could name another tenant's groups. `personal` gets `["so/*", "seven30/*"]`.

## 2. Per-agent GitLab identities

Today every git grant carries the org's single token from OpenBao `orgs/<org>/gitlab` (`crates/daimyo-broker/src/broker.rs:346-359`), and `personal`'s is empty. A GitLab group access token reaches only its own group, so `so/*` plus `seven30/*` would need a shared bot user's long-lived PAT that every agent then holds.

GitLab cannot verify an external OIDC token for git or API auth, but an instance administrator can mint a personal access token for any user (`POST /users/:user_id/personal_access_tokens`, admin only; [docs](https://docs.gitlab.com/api/user_tokens/)). Model grants already show the pattern: a per-task LiteLLM key, recorded in `grants_issued.external_ref`, revoked at task end, with a sweeper for leftovers (`broker.rs:338, 485-534`, `crates/daimyo-broker/src/cleanup.rs:159-198`).

- **Mode.** `Org.spec.git.identity: orgToken | perAgent`. The default `orgToken` keeps today's behaviour; `personal` switches to `perAgent`. The admin credential is server configuration (`git.adminTokenSecret`, an OpenBao reference). It never reaches a task, like the LiteLLM master key.
- **Identity.** Each agent gets a GitLab user `daimyo_<org>_<agent>` (bot-like: no password sign-in, `skip_confirmation`, email `<agent>.<org>@daimyo.invalid` unless configured). Org and agent names may contain `-`, so the underscore keeps `ab-cd`/`ef` distinct from `ab`/`cd-ef`. The broker creates the user on the first mint and records it in `git_identities` (org, agent, gitlab user id). An existing GitLab user of that username is adopted only when admin `GET /users/:id` reports the derived email; any other account fails the mint, naming the username.
- **Membership comes from grants.** On mint, the broker reconciles the user's GitLab memberships against the revision's git grants:
  - `<group>/*` gives membership in that group; a single repo gives membership in that project.
  - `write` maps to Developer and `read` to Reporter.
  - Memberships Daimyo added that the current revision no longer grants are removed. Memberships Daimyo did not add are left alone (tracked in `git_memberships`). A project or subgroup whose access is equal to or lower than an enclosing group's is not added: the group membership already covers it, and GitLab refuses a direct membership below the inherited level.
  - Protected branches stay GitLab's job: Developer cannot push to protected `main`, so an agent pushes branches and opens MRs (`git push -o merge_request.create`) but cannot merge.
- **Token per task.** The broker mints a PAT named `daimyo:<task>` with scope `write_repository` if any git grant writes, else `read_repository`. GitLab expires a token at 00:00 UTC on `expires_at`, so the date is the UTC day after the grant expiry (deadline + 5 min) and never earlier than tomorrow; revocation is the real bound. The token id goes into `external_ref`, and the token is revoked with the rest of the set (`revoke`, `revoke_set`, `revoke_superseded`). The sweeper revokes any `daimyo:` PAT whose task is terminal. Session pods renew through the existing superseding mint (`crates/daimyo-engine/src/supervisor.rs:1883`).
- **Attribution.** The launcher sets `GIT_AUTHOR_NAME`, `GIT_AUTHOR_EMAIL`, `GIT_COMMITTER_NAME` and `GIT_COMMITTER_EMAIL` to the agent's identity, so commits and pushes name the agent. GitLab's audit log names the token `daimyo:<task>`.
- **Defence in depth.** The sidecar still forwards only granted repository paths. GitLab membership is the second fence if a sidecar rule is ever wrong.

## 3. Kubernetes grant

Task pods are cut off from the API server on purpose. aether's `daimyo_tasks_egress` has `egressDeny: toEntities [kube-apiserver]`, added to close isolation finding D3 (`docs/e2e/2026-10-10-b-identity-authz-isolation.md:359`), and pods run with `automountServiceAccountToken: false`. This grant opens a scoped, audited path without undoing D3 for agents that lack it.

- **Shape.** `kubernetes = { serviceAccount = "dev" }`. The grant names a ServiceAccount in the org's task namespace `<org>-tasks`, alongside its binding Secret. Daimyo never writes RBAC: the operator binds that ServiceAccount. For Orion's `dev` agent that is read-only on the whole cluster (decided 2026-10-24): `view` cluster-wide, plus a `cluster-read` ClusterRole with get/list/watch on the cluster-scoped and custom resources `view` leaves out (nodes, persistentvolumes, storageclasses, customresourcedefinitions and the CRD groups `holmes-readonly` already lists, `aether/tofu/home/kubernetes/holmesgpt.tf:215`). Never Secrets, and no create/update/delete or subresource writes (`pods/exec`, `pods/portforward`). `Org.spec.kubernetes.serviceAccounts` explicitly allowlists the names an org's agents may use; absent or empty permits none. Names must be DNS subdomains. Daimyo's RBAC gains `create` on `serviceaccounts/token` in `<org>-tasks` namespaces only, never cluster-wide.
- **Mint and lifecycle.** Before minting, the launcher reserves an empty, task-labelled grants Secret in `<org>-tasks` and returns its name and UID. No Pod or ConfigMap is created at this stage. The broker issues a TokenRequest for `<org>-tasks/<serviceAccount>` with `boundObjectRef` identifying that Secret and `expirationSeconds` = deadline + 5 min (Kubernetes minimum 600). Only after minting succeeds does start populate the same Secret with the full grants file, create the ConfigMap, then create the Pod. There are no dummy credentials or unbound TokenRequests. Readiness retries preserve the reserved Secret UID; a durable relaunch that deletes the old Secret remints against the new reservation. Session renewals read the existing Secret binding without modifying its data, mint a superseding set, and write it only after mint succeeds. Deleting the Secret invalidates its bound tokens even if revocation is missed. `grants_issued` records kind `kubernetes` with the ServiceAccount as `external_ref`.
- **Proxy.** A new sidecar listener on `ports::KUBERNETES = 15009` forwards to server configuration `kubernetes.apiServer` (default `https://kubernetes.default.svc`) with `kubernetes.caFile` (default `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`) and injects `Authorization: Bearer <token>`. Port 15008 remains the existing tool-decision endpoint. It strips any client credential and streams responses, which is all `get`, `logs -f` and `--watch` need. Path filtering is RBAC's job; the sidecar adds none. HTTP upgrade passthrough (`exec`, `attach`, `port-forward`) is out of scope while every ServiceAccount is read-only; a request that asks to upgrade is refused with 501 rather than half-proxied.
- **Agent side.** The launcher writes `/run/daimyo/kubeconfig` (one cluster `server: http://127.0.0.1:15009`, no user credentials) and sets `KUBECONFIG`. The token never enters the agent container.
- **Network.** The launcher labels pods that hold a kubernetes grant `daimyo.shdr.ch/kubernetes: "true"`. aether keeps the kube-apiserver `egressDeny` for every other task pod: its `endpointSelector` excludes the label, because Cilium deny beats allow. A second policy allows kube-apiserver for labelled pods only. The agent container shares the pod network but holds no credential, so a direct call is anonymous.
- **Audit.** Kubernetes audit events identify the ServiceAccount and, on clusters that issue token IDs, `user.extra["authentication.kubernetes.io/credential-id"] = JTI=<uuid>`. They do not include the bound Secret's name or UID. Daimyo records the task-to-ServiceAccount grant mapping in `grants_issued` (`kind = kubernetes`, `external_ref = <org>-tasks/<sa>`), but does not record the token JTI or automatically correlate API calls to tasks. An operator can match an API call's credential-id to the `authentication.kubernetes.io/issued-credential-id` annotation on the TokenRequest `create` audit event made by Daimyo's server account. That event names the binding Secret (`task-<lowercased task id>-grants`, with its UID) in its request object only when the audit policy logs `serviceaccounts/token` at `Request` level or higher. Without that correlation, API calls from tasks sharing a ServiceAccount are indistinguishable.

## Errors

- **Bad repo pattern, or a pattern outside `allowedRepos`.** The revision fails compile with `GitGrantInvalid`.
- **ServiceAccount not on the org allowlist.** The revision fails compile with `KubernetesGrantInvalid`.
- **Admin token missing, GitLab unreachable, or user/membership/PAT creation failing.** The mint fails and the task fails as for any grant mint error, naming the GitLab call; no partial token is left behind.
- **PAT revocation failure.** Logged, and retried by the sweeper. The PAT expires at 00:00 UTC on the date after its grant expiry.
- **TokenRequest failure.** The mint fails. The ServiceAccount missing from `<org>-tasks` is reported as such.

## Tests

- **Group pattern** (types and compile): valid and invalid patterns, and allowlist containment.
- **Sidecar matching:** the `so/*` rule forwards `so/a.git` and `so/sub/b.git`, and refuses `so2/a.git`, `so/../x.git`, `so/%2e%2e/x.git`, `so/a.git/../b.git` and non-git services. `read` refuses receive-pack. Also exercised in the `git http-backend` integration test (`git_tests.rs`).
- **Identities** (broker, against a fake GitLab API):
  - the first mint creates the user and memberships;
  - a revision that drops a group removes only Daimyo-added memberships;
  - the PAT scope follows read or write;
  - revoke and sweeper delete the PAT;
  - `orgToken` mode is unchanged.
- **Kubernetes:**
  - the broker builds the TokenRequest against a fake API with the Secret binding and expiry;
  - the sidecar injects auth, strips client auth, streams a watch, and refuses an upgrade request with 501;
  - the launcher snapshot has the kubeconfig and label only when the grant is present.
  - launcher tests prove reservation creates only an empty Secret, start populates that same Secret before ConfigMap and Pod creation, and renewal binding reads do not mutate it.
- **E2E** on daimyo-dev: an agent with `so/*` write pushes a branch to a scratch project and opens an MR. The same agent cannot push to `main` or to a `seven30` repo without a grant. With a read-only `dev` ServiceAccount, `kubectl get pods -A`, `kubectl get nodes` and `kubectl logs -f` succeed; `kubectl get secrets -A`, `kubectl delete pod` and `kubectl exec` are refused.

## aether follow-up

1. **Org config.** `Org` `personal`: `git = { identity = "perAgent", allowedRepos = ["so/*", "seven30/*"] }` and `kubernetes = { serviceAccounts = ["dev"] }`.
2. **Server and GitLab.** Server `git.adminTokenSecret`, backed by an admin user token with `api` (plus `admin_mode` if admin mode is on), stored in OpenBao.
3. **Task namespace and RBAC.** Use the existing namespace `personal-tasks`, ServiceAccount `dev` bound to `view` (ClusterRoleBinding) and a new read-only `cluster-read` ClusterRole as above. Daimyo Role `serviceaccounts/token create` in `personal-tasks`.
4. **Network.** `daimyo_tasks_egress`: exclude the kubernetes label from the kube-apiserver deny, and add the allow policy for it.
