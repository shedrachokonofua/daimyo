# Group git grants, per-agent GitLab identities, Kubernetes grant: implementation plan

**Goal:** Ship the three features in `docs/specs/2026-10-24-gitlab-identities-and-kubernetes-grant-design.md` (read it first; it is the contract) and turn them on for org `personal`.

**Architecture:** All three extend the existing grant pipeline: `GrantSpec` in `crates/daimyo-types/src/crd.rs` → compile/admission validation (`crates/daimyo-config/src/compile.rs`, `crates/daimyo-api/src/routes/managed.rs`) → broker mint/record/revoke (`crates/daimyo-broker/src/broker.rs`, `cleanup.rs`, `sweep.rs`) → `IssuedGrant` (`crates/daimyo-types/src/grants.rs`) → sidecar routes (`bins/daimyo-sidecar/src/config.rs`, `proxy.rs`) and launcher pod contract (`crates/daimyo-launcher/src/pod.rs`, `crates/daimyo-types/src/contract.rs`). Model grants' per-task LiteLLM keys (`external_ref`, revoke, sweeper) are the pattern for per-task GitLab tokens.

**Tech stack:** Rust workspace (toolchain per `rust-toolchain.toml`), sqlx/Postgres, kube-rs, hyper; Cedar authz; CRDs generated from Rust types (`task crd`); OpenTofu in `~/projects/aether` for deployment.

## Global constraints

- Worktree `~/projects/daimyo-wt/grants-gitlab-kube`, branch `grants-gitlab-kube`. Never edit `~/projects/daimyo` (main checkout; other sessions work there) or other worktrees.
- Commands: `task fmt`, `task lint` (clippy `-D warnings`), `task test` or targeted `cargo test -p <crate> <filter>`, `task crd` after CRD type changes. Run only your task's crates mid-task.
- Conventional commits, scope = crate (`feat(sidecar): …`). Stage explicit paths only.
- Defaults keep today's behaviour: an org without the new fields behaves exactly as before (`identity` defaults to `orgToken`; empty `allowedRepos` allows any; no `kubernetes` field means no kube access).
- No secret value is ever logged, stored in `grants_issued`, or placed in the agent container; tokens live only in the broker and the sidecar.
- Pattern syntax, allowlist semantics, role mapping (write→Developer 30, read→Reporter 20), PAT naming `daimyo:<task>`, PAT expiry = the UTC date after the grant expiry (deadline + 5 min, never earlier than tomorrow), user naming `daimyo_<org>_<agent>`, Kubernetes port `15009` (tool decisions retain `15008`), kubeconfig path `/run/daimyo/kubeconfig`, label `daimyo.shdr.ch/kubernetes: "true"`, upgrade refusal = 501: exactly as the spec says.

---

### Task 1: Group git grants

**Files:** `crates/daimyo-types/src/crd.rs` (GitGrant docs; `OrgSpec.git.allowedRepos`), new `crates/daimyo-types/src/git_pattern.rs` (+ `lib.rs`), `crates/daimyo-config/src/compile.rs` (+ `ConditionReason::GitGrantInvalid`), `crates/daimyo-api/src/routes/managed.rs`, `bins/daimyo-sidecar/src/config.rs` (`PathRule::Git`), `bins/daimyo-sidecar/src/git_tests.rs`, regenerated CRDs, spec §9.1 row in `docs/specs/2026-10-06-daimyo-v1-design.md`.

**Interfaces produced:**

```rust
// daimyo_types::git_pattern
pub enum RepoPattern { Exact(String), Group(String) } // Group("so") for "so/*"
impl RepoPattern {
    pub fn parse(s: &str) -> Result<Self, String>;           // spec §1 syntax
    pub fn matches_repo(&self, repo: &str) -> bool;          // repo = "so/sub/x", already parsed
    pub fn within(&self, allowed: &RepoPattern) -> bool;     // allowlist containment
}
/// Parses "/<repo>.git/<rest>" strictly; None on %, "..", "//", ".git" inside repo.
pub fn split_git_path(path: &str) -> Option<(&str /*repo*/, &str /*rest*/)>;
// daimyo_config
pub fn validate_git_grants(grants: &[GrantSpec], allowed: &[String]) -> Result<(), String>;
```

**Tests (write first):** pattern parse table (valid: `so/x`, `so/sub/x`, `so/*`, `so/sub/*`; invalid: `*`, `so/*/x`, `so/x*`, `so/.x`, `so/x.git`, `../x`, `so//x`, empty); containment (`so/x` ⊂ `so/*`, `so/sub/*` ⊂ `so/*`, `so2/x` ⊄ `so/*`); compile refuses a bad pattern and an out-of-allowlist pattern with `GitGrantInvalid`, and an org with empty allowlist accepts any valid pattern; sidecar unit: the spec's forward/refuse list; `git_tests.rs` integration: clone + push through a `so/*` write grant into `so/sub/b`, push refused through `so/*` read, clone refused for `so2/a`.

Commit `feat: group git grants (so/*)`.

### Task 2: Per-agent GitLab identities

**Files:** `crates/daimyo-types/src/crd.rs` (`OrgSpec.git.identity: GitIdentityMode { OrgToken (default), PerAgent }`; server config `git.adminTokenSecret: Option<SecretRef>` and optional `git.identityEmailDomain`), new `crates/daimyo-broker/src/gitlab.rs` (admin API client), `crates/daimyo-broker/src/broker.rs` (git mint branch, revoke paths), `cleanup.rs`/`sweep.rs` (revoke leftover `daimyo:` PATs), new migration in `crates/daimyo-store/migrations/` + store module for `git_identities(org, agent, gitlab_user_id, created_at)` and `git_memberships(org, agent, kind: group|project, path, gitlab_id, access_level)`, `crates/daimyo-launcher/src/pod.rs` (GIT_AUTHOR_*/GIT_COMMITTER_* env when the org is `perAgent`), tests `crates/daimyo-broker/tests/gitlab_identity.rs` with a fake GitLab HTTP server.

**Interfaces produced:**

```rust
// daimyo_broker::gitlab — GitLab REST v4, admin token in PRIVATE-TOKEN
pub struct GitlabAdmin { /* base_url, client, token */ }
impl GitlabAdmin {
    pub async fn ensure_user(&self, username: &str, name: &str, email: &str) -> Result<u64>;      // GET /users?username= ; POST /users {skip_confirmation, force_random_password}
    pub async fn ensure_member(&self, kind: MemberOf, path: &str, user: u64, level: u8) -> Result<()>; // groups/:id/members | projects/:id/members, PUT to change level
    pub async fn remove_member(&self, kind: MemberOf, path: &str, user: u64) -> Result<()>;
    pub async fn create_pat(&self, user: u64, name: &str, scopes: &[&str], expires: NaiveDate) -> Result<(u64 /*id*/, String /*token*/)>; // POST /users/:id/personal_access_tokens
    pub async fn revoke_pat(&self, id: u64) -> Result<()>;  // DELETE /personal_access_tokens/:id ; 404 = already gone
    pub async fn list_pats(&self, user: u64) -> Result<Vec<Pat>>; // for the sweeper
}
```

Mint (perAgent): one identity reconcile + one PAT per mint set, shared by every git grant in the set; record each git grant row with `external_ref = "gitlab-pat:<id>"`; revoke deletes it once (dedupe by ref). Membership desired set = git grants of the revision (Group pattern → group membership; Exact → project membership; max level wins); remove only rows in `git_memberships` not desired. orgToken mode: code path unchanged.

**Tests (write first):** first mint creates user + memberships + PAT with `write_repository`; read-only grants → Reporter + `read_repository`; second mint reuses the user; revision dropping a group removes only Daimyo-added membership; revoke deletes the PAT, a 404 counts as success; sweeper revokes a `daimyo:` PAT of a terminal task; admin token missing → mint error naming the setting; orgToken org unchanged (existing tests stay green); launcher snapshot has GIT_* env only for perAgent orgs.

Commit `feat: per-agent GitLab identities with per-task tokens`.

### Task 3: Kubernetes grant

**Files:** `crates/daimyo-types/src/crd.rs` (`KubernetesGrant { service_account: String }` on `GrantSpec`; `OrgSpec.kubernetes.serviceAccounts`; server `kubernetes.apiServer`, CA source), `crates/daimyo-types/src/grants.rs` (`IssuedGrant::Kubernetes { name, upstream, ca_pem, token }`, shared `SecretBinding`), `crates/daimyo-types/src/contract.rs` (`ports::KUBERNETES = 15009`, env `KUBECONFIG`), compile/admission validation (`KubernetesGrantInvalid`, allowlist), broker mint via kube TokenRequest (`serviceaccounts/<sa>/token` in `<org>-tasks`, `boundObjectRef` = reserved grants Secret name+uid, `expirationSeconds = max(600, deadline+300s)`), engine supervisor/session reserve-before-mint lifecycle and read-only renewal binding, server shared Kubernetes client injection, `check_grants` ambiguity error lists `kubernetes`, sidecar listener on 15009 (inject Bearer, strip client auth, stream, 501 on `Connection: Upgrade`/`Upgrade` header), launcher writes the kubeconfig file and label, regenerated CRDs, spec §9.1 row + env table.

The launcher reserves an empty task-labelled grants Secret before minting: `Backend::prepare_grants(&TaskContext) -> SecretBinding { name, uid }`, shared in `daimyo_types::grants`. The broker's `mint_set_for_secret(..., &SecretBinding)` binds TokenRequests to that Secret in `<org>-tasks`; unbound Kubernetes minting is rejected. Start fills the same Secret, then creates the ConfigMap and Pod. Readiness retries retain its UID. Durable relaunches that delete the Secret remint Kubernetes credentials against a fresh reservation. Session renewal uses read-only `Backend::grant_binding(&Handle)` before minting and changes live Secret data only after mint succeeds. The server shares the launcher's Kubernetes client with the broker and supplies configured API URL and CA PEM. Record kind `kubernetes`, `external_ref = "<org>-tasks/<sa>"`; revoke is a no-op because expiry and Secret deletion bound validity. Audit correlation uses the task-bearing Secret name, not a pod-name authentication claim.

**Tests (write first):** compile refuses a SA not on the allowlist; broker sends the right TokenRequest to a fake API (path, audience default, binding, expiry floor 600); sidecar: injects `Authorization`, drops the client's, streams a chunked watch body incrementally, returns 501 for an upgrade request; launcher snapshot has `KUBECONFIG`, the kubeconfig volume and the label only with the grant.

Commit `feat: kubernetes grant`.

### Task 4: GitLab broker admin and aether config (parallel with Tasks 1–3; separate repo)

- Create GitLab user `daimyo-broker` (admin, no password sign-in) via the GitLab API as root (`var.secrets["gitlab.root_*"]` in aether SOPS; or an existing admin token if aether has one). Create its PAT with scopes `api` (+ `admin_mode` if instance admin mode is enabled — check `/application/settings`), expiry the GitLab max. Store at OpenBao `kv/daimyo/gitlab-admin` key `token` (server-level, outside any `orgs/<org>/` prefix so no task grant can name it). Never print the token.
- Prepare (do not apply until Task 5) an aether patch `~/projects/orion-wt/p11-projects/deploy/`-style is NOT used here; instead write `~/projects/daimyo-wt/grants-gitlab-kube/deploy/aether-gitlab-kube.patch` against aether HEAD: server config `git.adminTokenSecret`; Org `personal` `git.identity = perAgent`, `allowedRepos = ["so/*","seven30/*"]`, `kubernetes.serviceAccounts = ["dev"]`; existing namespace `personal-tasks`, SA `dev`, ClusterRoleBinding to `view`, ClusterRole `cluster-read` (nodes, persistentvolumes, storageclasses, customresourcedefinitions, ingressclasses, priorityclasses, plus the CRD groups in `holmesgpt.tf` `holmes_readonly`) + binding; Role/RoleBinding in `personal-tasks` giving `daimyo-server` SA `create` on `serviceaccounts/token`; Cilium: kube-apiserver `egressDeny` excludes pods labelled `daimyo.shdr.ch/kubernetes=true`, new allow policy for them.

### Task 5: Integrate, deploy, prove

- Rebase on `origin/main`, full `task fmt lint test`, `task crd`; review the branch (reviewer agent); merge to main; wait for Daimyo CI images; bump image digests in aether `daimyo.tf`; apply the Task 4 patch; targeted `tofu apply`.
- E2E in prod org `personal` with a throwaway agent `grant-smoke` (omp, `git = { repo = "so/*", access = "write" }`, `kubernetes = { serviceAccount = "dev" }`): push a branch to a scratch project under `so` and open an MR with push options; push to `main` refused by protected branch; push to a `seven30` repo refused; `kubectl get pods -A`, `get nodes`, `logs -f` work; `get secrets -A`, `delete pod`, `exec` refused. Check GitLab shows user `daimyo-personal-grant-smoke` and that the task's PAT is revoked after the task ends. Delete the agent, scratch project and branch afterwards. Record evidence in `docs/e2e/2026-10-24-gitlab-identities-kubernetes.md`.
