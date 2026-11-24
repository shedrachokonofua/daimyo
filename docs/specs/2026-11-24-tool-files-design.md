# Tool files and mounts

Status: implemented on branch `feat/tool-files`, 2026-11-24; not merged, not deployed, never run on a cluster. Requested by Shedrach. Motivation, from production: the assistant could not bring a 740 KB PDF from Nextcloud into its workspace, and uploaded files by base64-encoding them by hand.

Extends SPEC-0001 §9 (grants and sidecar) and §11c (files). The normative text is SPEC-0001 §9.6 (tool files) and §11c.4 (mounts), written in the same change, with §6.1, §8.3, §8.7, §9.1, §9.2, §9.4, §11c.2, §13.3 and §17 updated. This document records why it is shaped that way and what was left out.

## 1. Problem

An agent's tools are remote MCP servers behind the sidecar (`http://127.0.0.1:15006/<grant>/mcp`). MCP moves a file as base64 inside a JSON-RPC message, which fails three ways at once:

- **Size.** The sidecar reads an MCP request whole, capped at 4 MiB (`mcp.rs` `BODY_LIMIT`); the gateway caps a tool result near 1 MiB. Base64 adds a third.
- **Context.** The bytes pass through the model: once as the tool result it reads, once more as the argument it writes.
- **Fidelity.** A model asked to copy 100 KB of base64 does not reliably copy it.

The platform already moves files without any of this where it owns both ends: file inputs are fetched by an init container or the sidecar (§11c.2), and `http` and `s3` grants stream bodies. What was missing is a way for a *tool call* to name a file.

## 2. What is convention and what is standard

Nothing here is MCP. The specification has no file-by-reference for tool arguments or results; an experimental `io.modelcontextprotocol/files` extension exists and was still changing on 2026-11-24. Daimyo does not implement it, does not claim compatibility with it, and makes no promise that the convention below will resemble what MCP eventually standardizes.

What is standard is everything the convention is built from: the MCP server is untouched and sees only ordinary calls; the file moves over plain HTTP (`PUT`, `POST`, `GET`) to an endpoint the server's product already has; the `tools/list` advertisement is ordinary JSON Schema (`anyOf`, an extra optional property). A client that knows nothing of the convention keeps working: it passes text and gets text.

The convention itself is two reserved spellings, chosen so they cannot collide with a tool's own argument names:

- `{"$file": "<path>"}` as the value of the one argument a rule names: send this file.
- `"$out": "<path>"` among the arguments: save the result to this file.

If MCP standardizes file references, the rule on the grant is the place to switch a tool over, and the two spellings can stay as the agent-facing form or be retired; no agent-side state depends on them.

## 3. Decisions

- **The sidecar moves the bytes; the call is not forwarded.** The alternative was to forward the call with the file inlined by the sidecar, which keeps the size cap and only spares the model. Not forwarding means the MCP server's write tool and the HTTP endpoint must reach the same file, which the operator asserts by writing the rule. It also means the tool's own side effects (an activity entry, a tag) do not happen for a brokered write; the rule's author must know the tool is a thin wrapper over the endpoint.
- **Configured per tool on the grant, not discovered.** A rule names the tool, the argument, the `http` grant and the path template. Nothing is inferred from tool names or schemas: a wrong guess here writes a file to the wrong place with a real credential.
- **An `http` grant carries it.** It already has what a transfer needs — base URL, path-prefix allowlist, credential, the same percent-decoding normalization — and the broker already mints it. The transfer runs the templated path through the same `PathRule` check as a request to port 15004. `internal: true` exists because without it, granting the WebDAV credential for file rules would also hand the agent an unrestricted-by-policy WebDAV proxy on 15004.
- **After every existing gate.** The transfer runs after the replay guard, the allowlist, the policy decision, the approval and the audit, in that order, in the same function that forwards. A brokered call is therefore the same audit row and the same approval card as a forwarded one, and a denied call contacts nothing. Only the two shape checks (a malformed or misplaced file argument, a batch) run earlier, since they need no credential and would otherwise park a call that can never run.
- **Durability follows the forwarded-call rule.** Nothing new is journaled. The replay guard already answers an interrupted, not-known-safe call `tool_interrupted` before forwarding; it now does so before the transfer. An upload is not idempotent in general (`If-None-Match: *` would turn a silent repeat into a 412 at best), so this is also the conservative choice. A server that marks its read tool `readOnlyHint` gets its interrupted download repeated, which is safe: the destination is replaced whole.
- **Paths are opened relative to an open directory, without following links.** The sidecar container mounts the grants Secret. A path check followed by an ordinary `open` is a race the agent controls both sides of; resolving first (so links inside the workspace keep working) and then walking the resolved components with `openat(O_NOFOLLOW)` closes it. This added `rustix` (already in the lock file) as a direct dependency of the sidecar.
- **Mounts sit outside the workspace and are the operator's storage.** A claim under `/workspace` would be walked by the journal and packed into snapshots. Authorization is the namespace: the claim must exist in `<org>-tasks`, which only the operator writes. The sidecar mounts each claim too, with the agent's access, so `$file` and `$out` can name `/mnt/<name>/…`; a root is never crossed, by `..` or by symlink.
- **Failures the model can fix are tool results; misuse is a JSON-RPC error.** A missing file, a path outside its root, a 412 from the upstream come back as `isError: true` with a sentence; a `$file` where no rule allows one is `-32602`.

## 4. What was left out

- **One-shot, non-durable tasks cannot address workspace files.** Their sidecar mounts no workspace at all (`workspace_readonly_in_sidecar` is set for sessions and durable tasks only). Giving every task pod the alias changes what the sidecar can write in every pod and was not done here; such pods refuse a workspace path with an error that says so, and mount paths work. Sessions and durable tasks, which is where the assistant runs, are served.
- **No directory transfers, no listing, no multipart.** One call, one file, one request. `POST` sends the file as the raw body; an endpoint that wants `multipart/form-data` is not served.
- **No query in a path template, and no non-string arguments in one.**
- **No redirects followed** on a transfer, unlike the MCP proxy's same-origin rule; a 3xx is an error result.
- **`tools/list` advertisement only for tools the list contains.** A rule for a tool the server does not list is inert.
- **The Molecule runtime.** It has no sidecar and no `http` grant, so a rule cannot compile there; mounts are refused as memory mounts are.
- **The Python SDK and the claude-code harness image.** `DAIMYO_MOUNTS` is read by the TypeScript SDK (`mounts()`); the `tool` command ships in the omp images only.

## 5. Release

The grants file gains two optional fields that are omitted when unset, so the order of rollout matters only for agents that use the feature:

1. The Agent CRD (`deploy/helm/daimyo/crds/daimyo-agents.yaml`), before the server: Helm never upgrades `crds/` (`docs/ops/upgrades.md`, "CRDs"). Until it is applied the apiserver prunes `files`, `internal` and `mounts` from an `Agent`, or rejects it under strict field validation.
2. Server and sidecar images from the same commit. An older sidecar reading a newer grants file ignores `files` and — the one unsafe combination — serves an `internal` http grant on 15004, so pin the sidecar before any agent declares one. A pod that is already running keeps the sidecar it started with.
3. The omp harness images, for the `tool` command.
4. Per org: the PersistentVolumeClaims in `<org>-tasks` for any mounts, and the `http` grant's secret in OpenBao.

Not verified anywhere but in tests: a real WebDAV server, a real claim under Kata, NFS ownership under uid 65534.
