---
status: approved
created: 2026-12-19
updated: 2026-12-19
---

# Sandbox git through the server proxy

Extends SPEC-0001 §9.1 (git grants), §10 (sandboxes) and §7.2 (task
tokens). The v1 design's §10.3 points here.

## 1. Problem

A sandbox holds no credentials (§10), but a workload that runs `git` in one
needs to fetch and push the repositories its git grants cover. The sidecar's
loopback git port only serves the workload's own pod; a sandbox is a
separate Kata pod with no sidecar.

## 2. Shape

```
sandbox: git ──(Authorization: Bearer <exec token>)──▶ daimyo-server /v1/git/<repo>.git/…
                                                         │ verify token, resolve grants,
                                                         │ check route + refs + fence
                                                         ▼
                                                       forge (Basic oauth2:<grant token>)
```

### 2.1 Route

`/v1/git/<repo>.git/{info/refs, git-upload-pack, git-receive-pack}` on
`daimyo-server`, outside the API's bearer layer. `info/refs` is `GET`, the
two services `POST`; anything else is `404`. The path is matched raw: an
escaped or malformed repository path is refused exactly as the sidecar
refuses it (`daimyo_types::git_route::classify`). The repository path names
no host: the first git grant, in grants-file order, whose `repo` pattern
matches and whose access allows the request serves it, and its `upstream`
is the forge. That is the sidecar's "first matching route wins".

Both bodies stream. Upload-pack and its `Git-Protocol` header pass through
untouched, so protocol v2 works. Forwarded request headers are only
`Content-Type`, `Accept`, `Content-Encoding`, `User-Agent` and
`Git-Protocol`; the caller's `Authorization` is replaced by the grant's
`Basic oauth2:<token>`. Redirects are never followed or relayed, and a forge
`401` is answered `502` so git never prompts for a password. Upstream reads
may be silent for 15 minutes.

### 2.2 Exec-scoped token

When a `Task` or session principal (swarm members included) runs
`POST /v1/sandboxes/{id}/exec` (JSON or octet-stream) or the MCP
`sandbox_exec` tool, the sandbox service, after authorizing the exec and
clamping its timeout, mints one token for that exec and adds to the
command's environment only:

| Variable | Value |
|---|---|
| `GIT_CONFIG_KEY_<n>` | `http.<proxy base>.extraHeader` |
| `GIT_CONFIG_VALUE_<n>` | `Authorization: Bearer <token>` |
| `GIT_CONFIG_COUNT` | `n + 1` |
| `DAIMYO_GIT_URL` | the proxy base, e.g. `https://daimyo.home.shdr.ch/v1/git/` |

`n` follows any `GIT_CONFIG_COUNT` the caller set, so its entries are kept.
Nothing is written to the sandbox, and git sends the header only to URLs
under the proxy base. A user or service caller gets nothing (it has no
workload grants).

The token is a compact ES256 JWT signed by the org's task-token key under
its current `kid` (§7.2):

| Claim | Value |
|---|---|
| `iss` | org issuer |
| `sub`, `org`, `project`, `agent`, `run`, `revision`, `trust`, `act`, `swarm_id`, `swarm_alias` | the workload's, as in its task token |
| `aud` | `daimyo-git` |
| `purpose` | `git-proxy` |
| `jti`, `exec` | a fresh exec id |
| `sandbox` | the sandbox id |
| `fence` | optional `{resource, fencingToken}` (§2.4) |
| `iat`, `exp` | mint time; mint time + the exec's clamped timeout + 30 s |

The default exec timeout is 600 s, so a token lives at most about ten and a
half minutes past mint, and never past the sandbox's TTL plus 30 s. The
proxy verifies it against the org named by its own `org` claim: issuer,
signature with that org's keys only, `aud`, `purpose`, and `exp` in the
future with no clock-skew leeway, then that `sub` names a task or session
of the org. Its audience keeps it from being an API bearer, and its
`purpose` keeps the token endpoint (§7.6) from exchanging it.

Unlike a caller's own exec environment (§10.1), these variables never
travel in the exec's `sh -c` argument, which the Kubernetes API audit log
records with the `pods/exec` request and `/proc/<pid>/cmdline` shows every
process in the sandbox. The server writes one line per variable to the
exec's stdin ahead of the caller's own stdin, and the guest script runs
`IFS= read -r <NAME> && export <NAME>` for each before `exec`ing the command
(`daimyo_sandbox::exec_command`); `read` takes exactly one line of the pipe,
so the command still sees the caller's stdin intact. The token lives only in
the command's environment, names one exec and expires with it.

### 2.3 Principal → grants

The proxy reads the workload's grants file back from its own sidecar or
molecule runner through the launch backend (`Backend::read_grants`, the
same read a durable resume uses), so renewals and revocations reach the
proxy exactly as they reach the pod. A task uses `tasks.backend_handle`, a
session `sessions.pod_handle`; a workload whose grant state is revoked, or
whose file says `revoked`, has none. Fetches reuse a workload's grants for
15 s; pushes always read them fresh.

### 2.4 Push enforcement

A request is a push when it is `git-receive-pack` or a ref advertisement for
any service but `git-upload-pack` (decoded, every `service` parameter).
Pushes need a `write` grant covering the repository. For a scoped write
grant (decision 137, §8.6) the proxy buffers only the receive-pack command
block, at most 1 MiB, and applies the shared checks in
`daimyo_types::git_receive` and `daimyo_types::git_route::GitGrantRule`:
every ref inside `refs`, no deletions, exactly one update whose old SHA
equals `expectedOldSha` when set, and a refusal for `fastForwardOnly`, which
a proxy cannot prove. A compressed scoped push is refused. Then the block
is replayed ahead of the unbuffered pack.

### 2.5 Lease fence

An exec may bind a lease: `gitFence: {resource, fencingToken}` on the JSON
exec body. Before minting, the server checks that the lease on `resource`
is held with exactly that fencing token, unexpired, by a machine instance
the caller hosts: a `session` instance of its own session, or a `swarm`
instance of the swarm it is a signed member of. The fence goes into the
token, and every push made with it is checked again just before the first
byte goes upstream; a released, expired or superseded lease answers `409`
with `code: fenced`. Fetches are not fenced. A fence on a user or service
exec, or on the octet-stream and MCP exec paths (which carry no field for
it), is not available.

The check is a point-in-time one. The lease row is share-locked only for
the check's own transaction, not for the whole streamed push, and forges
take no fencing token. A lease lost while a pack is already streaming is
not caught; `expectedOldSha` is what makes the forge refuse a stale writer
at the ref.

Not yet bound: the lease's resource and the grant's ref scope are not tied
to each other. A caller can fence any lease it holds. Binding a ref (for
example `refs/heads/cicada/<assignment>`) to the lease of that assignment
needs a grant field naming the lease resource, set when the grant is
narrowed for the assignment.

## 3. Deployment

The proxy is off unless the server config enables it:

```toml
[sandbox.gitProxy]
enabled = true
# Where sandboxes reach the proxy; defaults to <publicBaseUrl>/v1/git/.
baseUrl = "https://daimyo.home.shdr.ch/v1/git/"
# Extra CA bundle for forge TLS, beside the system roots.
# caFile = "/etc/daimyo/forge-ca.pem"
```

Sandboxes need an egress rule allowing the proxy's host and port. Sandbox
pods (label `daimyo.shdr.ch/sandbox`) get their own network policy, separate
from task pods': in this repository's e2e policies
(`deploy/e2e/networkpolicies.yaml`, `daimyo-e2e-sandboxes`) they reach only
DNS and the test page, and on aether the `<org>-tasks` policies live in the
infrastructure repository. Allowing sandbox egress to `daimyo-server` (the
in-cluster Service, or the public ingress and its SNI allowlist) is that
infrastructure change, not something this repository can make. Choose
`baseUrl` to match what the rule allows. Until it lands, an enabled proxy
mints tokens that a sandbox cannot use.

## 4. Molecule

Molecule's wasm `git` remote (`GrantGit`) applies the same rules: a scoped
write grant is served with its rule, and the receive-pack command block is
held back and checked before anything reaches the forge. Admission and the
molecule launcher still refuse scoped write grants for molecule runtimes;
lifting that gate is a separate rollout decision.
