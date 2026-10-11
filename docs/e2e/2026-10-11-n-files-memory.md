# E2E campaign 2, area N: files, s3 grant, memory (spec §11c), 2026-10-11

Tester: TestN. Prod server at main `c3244e3` (images), org `qa`, project `qa`, tasks namespace `qa-tasks`. Shared identity `daimyo-smoke` (service account, org `qa`). Scratch scripts lived outside the repo (`/tmp/n2` on the Mac). Model use: three harness runs on `moira/flash`, sequential, budget $0.25 each: task r1, task r2, and session `01M4MR7BNEVVGHADR1RMKC1MWQ` (turns 1 and 2). Names: CR `n2-probe` (harness agent, claude-code, moira/flash, bash+files, maxTurns 6, `models` grant $0.25, `objects` s3 grant, four memory mounts, sessions enabled), CR `n2-iso-echo` plus project `n2-iso` (isolation probe, never ran a task), stores `n2-*`, objects under `users/<principal>/n2-*` and `projects/qa/r1|r2|n2-*`. No disposable install was created.

Headline: files upload, download, expiry sweep and delete work, and the s3 grant scopes prefixes correctly. Serious problems: any user can write into any org prefix (agent homes, other users' namespaces), file prefix inputs are unusable, per-user and first-use memory writes from tasks never sync, memory written in a live session is not synced until the session closes, and sessions on agents with an `<owner>` s3 prefix cannot start at all. Prod dreams cannot run. Cross-org isolation is BLOCKED.

## Summary

| Area | PASS | FAIL | BLOCKED |
|---|---|---|---|
| Files API (REST) | 14 | 2 | 0 |
| MCP files tools | 5 | 3 | 0 |
| File inputs (task) | 4 | 1 | 0 |
| s3 grant (sidecar) | 22 | 3 | 0 |
| Memory: versions, paths, stores | 14 | 2 | 0 |
| Memory: task mounts and sync | 6 | 2 | 0 |
| Memory: sessions | 2 | 1 | 0 |
| Memory: search | 4 | 0 | 0 |
| Dreams | 0 | 1 | 2 |
| Isolation | 1 | 1 | 1 |

Defects D1 to D18 below. Critical: D1. Major: D2, D3, D4, D5, D6, D7, D13, D11, D16, D17. Minor: D8, D9, D10, D12, D14, D15, D18.

---

## Files API (spec §11c.2), REST

Probes ran via `POST /v1/orgs/qa/files`, `PUT` to the presigned URL, `POST …/files/{key}:complete`, `GET …/files?prefix=`, `GET …/files/{key}`, `DELETE`. Raw outputs in `/tmp/n2/f1.out`.

- **F1.a–f upload round trip: PASS.** Presign 200, URL on `s3.seaweed.home.shdr.ch/daimyo-qa`, `X-Amz-SignedHeaders=host`. PUT 200. Complete 204. List shows size 26, owner `user:service-account-daimyo-smoke`. Presigned GET returns 26 bytes, SHA-256 equal.
- **F2 key validation: PASS** (422 each): leading `/`, `..` and empty segments, `%2e%2e`, `%2f`, `%252e%252e`, space, `?`, `#`, backslash, unknown prefix `foo/`, engine prefixes `tasks/` `memory/` `sessions/` `datasets/` ("written by the engine"), over 1024 bytes.
- **F2 ownership: FAIL, critical (D1).** `users/<other sub>/…`, `agents/echo/home/…` and `projects/nosuchproject/…` all get presigned URLs, and the PUTs succeed.
- **F3 expiry validation: PASS.** Past `expiresAt` and 31 days out → 422 "within the next 30 days". Malformed date → 422 (raw serde text, cosmetic).
- **F3 sweeper: PASS.** `users/…/n2-files-5dd52d4c/expires.txt` (size 12, `expiresAt` 05:39:59Z). At 05:45 it was gone from list, presign and the `files` table (0 rows).
- **F4 size range: PASS.** `sizeBytes: -1` and `2147483648` → 422 "outside 0..=1073741824". `POST …/files/{key}` without `:complete` → 404. Completing an unknown key → 404.
- **F4 declared size trusted: FAIL, major (D2).**
- **F5 delete: PASS.** DELETE 204, second DELETE 404, presigned GET after delete 404, list excludes the key.
- **Not tested:** the presigned PUT size bound (D15).

## MCP files tools (`/mcp?org=qa`)

- **M1 inline upload: PASS** (`stored: true`). **M2 list: PASS. M3 get, download equal: PASS. M4 no body → presigned PUT: PASS. M8 bad base64 → `isError` 422: PASS. M6 engine prefix refused: PASS.**
- **M5 inline body over 10 MiB: FAIL, edge (D14).** 1 MiB raw → 200. 2, 3 and 4 MiB raw → HTTP 413 "Failed to buffer the request body: length limit exceeded" (Envoy text, not problem+json). 7 MiB raw → 503 upstream reset.
- **M7 `files_upload` to `users/n2-other/x.txt` stored: FAIL, D1.**
- **M9 `files_list` with empty prefix → `isError` "key is empty": FAIL, minor (D12).**

## File inputs (spec §11c.2 "Inputs")

Admission used the `echo` agent (no model) except where a harness task was intended.

- **IN-a key input admitted and copied: PASS.** Task `r1` (`01M4MQP9VF3XBYJYZ231FNY4FB`): `/workspace/inputs/notes/input.txt` read back `n2 input marker r1`, and `/workspace/inputs/probe.sh` was present. Task `r2` (`01M4MQTDJJ34HFZHQ4YM9DS9TV`) ran from `/workspace/inputs/probe.sh`.
- **IN-b bad paths: PASS.** `../escape.txt` → 422 "escapes the inputs directory". Empty path → 422. Key and prefix both set → 422.
- **IN-c missing key → 403 `policy-denied`: PASS** (spec allows `policy-denied` or `not-found`; no pod started).
- **IN-d prefix entry → 403 `policy-denied`: FAIL, major (D3).** Every prefix tried (`projects/qa/r1/dir/`) was refused at admission.
- Not tested: the 32-entry limit and the 1 GiB total (needs large objects), and a cross-owner key read denial (needs a second identity).

## s3 grant (spec §11c.2, §9.1), sidecar at 127.0.0.1:15007

Tasks `r1` and `r2`; grant had `<self>` write, `<owner>` read, `projects/qa/` read. Results from the task's own output files in `/memory/n2-shared/results/`.

- **S1a/b own task prefix PUT and GET: PASS.** **S2 agent home (`<self>`) PUT: PASS.**
- **S3 other user's namespace PUT → 403 AccessDenied: PASS.**
- **S4 `datasets/` GET → 403; S4b `memory/.versions/` GET → 403: PASS.**
- **S5a–d `../` (client `--path-as-is`), `%2e%2e`, `%2f`, encoded slash in prefix → 403: PASS.**
- **S6 other bucket → 403: PASS.**
- **S7a list own prefix → 200; S7b list `users/` → 403; S7c list without prefix → 403: PASS.**
- **S8a write to read-only prefix → 403; S8b read → 200; S8c multipart → 403: PASS.**
- **S10 write under `<owner>` read-only prefix → 403: PASS.**
- **S13 multipart init, part, abort (200, 200, 204): PASS in r2.** r1's S13 failed because the probe wrote its body to `/tmp`, which is not writable in the pod; the UploadId was never parsed. Not a server defect.
- **S14 bucket root PUT → 403; S15 `Content-Length` over 1 GiB → 403 before the body: PASS.**
- **S9 `<owner>` read of the default-key object `users/user:service-account-daimyo-smoke/01M4MQMPSXAPZXHSRCYW0GPN28` → 403, expected 200: FAIL, major (D6).**
- **S11 `x-amz-copy-source` PUT → 200 and a 0-byte object: FAIL, major (D7).** Source `projects/qa/r1/input.txt` is 26 bytes; `tasks/<r1>/copy.txt` is 0 bytes.
- **S12 virtual-hosted PUT and GET → 403, expected 200: FAIL, minor (D8)** (r2, `S12`/`S12b`).

## Memory (spec §11c.3)

### Stores, versions, paths (REST, no model)

- **Store create: PASS.** Bad names (`Bad_Name`, `.versions`, 64 chars, `-lead`) → 422. Duplicate → 409. Missing store → 404.
- **Store with a nonexistent project accepted: FAIL, minor (D10).**
- **Writes and versions: PASS.** Three PUTs → versions 1, 2, 3 with sha256 and author. `GET ?version=1` returns the v1 body.
- **Restore: PASS.** Restore v1 → new version 4 with v1 content. Restore v99 → 404.
- **Tree: PASS.** `depth=1` folds `guides/` into a dir entry.
- **Paths: FAIL, minor (D9).** `a%2fb.md` is stored as `a/b.md`, and `a%2e%2e/x.md` as `a../x.md`: the wildcard is percent-decoded before `validate_path`. `../escape.md` and `a/./b.md` were normalized before the API saw them (`[INFERENCE]` edge behaviour, not counted). `x.md/` → 422: PASS.
- **perUser over REST: PASS.** `user=user:service-account-daimyo-smoke` addresses `users/user:service-account-daimyo-smoke/`. `user=<other sub>` → 403 for read and write.

### Mounts and sync across tasks

- **Read-only mount refuses writes: PASS.** `/memory/n2-ro/attempt.md` → "Read-only file system"; nothing stored (DB).
- **Read-only seed visible in the task: PASS.**
- **Shared mount write-back: PASS.** `notes/01M4MQP9…md` is version 1 with `task_id` and author `task:qa/qa/n2-probe/01M4MQP9…`.
- **Cross-task read: PASS.** Task r2 read r1's synced note.
- **perUser mount write-back: FAIL, major (D4).** r1 wrote `/memory/n2-user/profile.md` (exit 0), r2 wrote `r2-note.md` (exit 0). Neither is in `memory_versions` in any namespace.
- **First-use store: FAIL, major (D5).** Mount `n2-firstuse` never created the store; the write stayed local.
- The API logs show no sync error. The write-back runs in the sidecar; pod logs were gone after the task ended.

### Sessions (spec §11a with memory)

- Hot-session quota (5/org) was full of other testers' sessions for about 15 min. Session creation succeeded later.
- **Session turn with s3 `<owner>` grant: FAIL, major (D16).** Session `01M4MQZZ1XAQ137KR78KBRB9XF` (revision r-1, probe with `<owner>`): the turn task `01M4MQZZBMWB3CSPVVDH6KRV43` went `failed` with `failureReason: "start"` and no message. Server log: `minting the session's grants failed: … grant objects: prefix "<owner>" uses <owner> but the task has no user owner`, retried with backoff until the session was closed. No model spend.
- After removing the `<owner>` prefix (revision r-2), session `01M4MR7BNEVVGHADR1RMKC1MWQ`:
  - **Turn 1 succeeded**, output `session turn one marker S1-r3` (task `01M4MR7BXHWC94Q9P8DJSESD4P`).
  - **Turn 2 PASS:** task `01M4MRC7CX4J578Q1ZHD8Z2XWM` read `/memory/n2-shared/session-marker.md` from the same hot pod and printed it, `exit=0`.
  - **Hot sync FAIL, major (D17).** `session-marker.md` was not in `memory_versions` ~2.5 min after turn 1 ended (the 60 s hot sync is not happening). It appeared only when I closed the session (`POST …:close`).
  - **Attribution FAIL, minor (D18).** The version has `task_id` = the session id `01M4MR7BNEVV…` and `session_id` = NULL.
- **File input into a session turn:** not tested.

### Search (`search: true`, embedding `aether/qwen3-embedding:0.6b`)

- Prod configmap confirmed `[memory] embeddingModel = "aether/qwen3-embedding:0.6b"`.
- **Vector search: PASS.** "who watches the sea at night and tells boats where the rocks are" → `lighthouse.md` first, `vector`. "rising dough and yeast care" → `bakery.md` first. Only three documents, so this shows ordering, not discrimination.
- **Keyword + vector: PASS.** "tide" → `lighthouse.md`, `matched: both`.
- **No index → 422: PASS.**
- Not tested: the sidecar's built-in `memory_search` MCP tool from inside a task.

### Dreams

- **Prod `POST /v1/memory-stores/n2-shared:dream?org=qa` → 404 "agent dreamer not found in project dreamer": FAIL, major (D13).** `[memory] dreamerAgent` defaults to `dreamer/dreamer.dream` and no such agent exists in `qa`. The route takes no agent parameter, so a per-request `n2-dreamer` cannot be chosen without a server config change.
- **Candidate review, approve into a new version, deny: BLOCKED.** Needs a dreamer at the configured name. I did not change prod config and did not start a disposable install.

## Isolation

- **Per-user memory: PASS** (see perUser above).
- **Per-project store isolation: FAIL, major (D11).** Agent `n2-iso-echo` in project `n2-iso` mounts `n2-shared` (project `qa`) and compiled to `Ready=True/Valid`. Mounts are org-wide by name; store `project` is metadata only.
- **Per-org isolation: BLOCKED.** Needs a second org, hence a disposable install. Not run.

---

## Defects

**D1. critical. Any user can write into any org prefix, including agent homes and other users' namespaces.**
- Repro: `POST /v1/orgs/qa/files {"key":"agents/echo/home/n2-xw/x.txt"}` → 200 presigned PUT; PUT → 200; `POST …:complete {"sizeBytes":N}` → 204; download returns the bytes. Same for `users/n2-other-user/…` and `projects/n2-no-such-project/…`. Deleted with DELETE (204).
- Cause: `baseline-file-owner` permits `file::write` when `resource.owner == principal.sub`, and `owner` is set to the caller at presign, so the key prefix is never checked. The baseline comment says writes are limited to `users/<sub>/` and `projects/<project>/`, and anything else "needs an org Policy". Objects an agent wrote to its home (no row) can also be overwritten by presign, since the conflict check only sees rows `[INFERENCE]`.
- Component: `crates/daimyo-engine/src/files.rs` (`presign_upload` → `authorize`), `crates/daimyo-authz/baseline.cedar` (`baseline-file-owner`).

**D2. major. Declared size is trusted on completion.**
- Repro: presign `users/…/lie.txt`, never upload, `POST …:complete {"sizeBytes":999}` → 204. The list shows 999; download → 404 NoSuchKey. Quotas count declared sizes, so 0 can be declared for a real 1 GiB object, and ghost rows consume the 100,000-file quota.
- Component: `crates/daimyo-engine/src/files.rs` `complete_upload`.

**D3. major. File prefix inputs are always refused.**
- Repro: task create on `echo` with `files: [{"prefix":"projects/qa/r1/dir/","path":"dir"}]` → 403 `policy-denied`.
- Cause: `check_inputs` authorizes the prefix as `FileAttrs { owner: "", project: None }`, so neither baseline rule passes. Authorization should be per listed object.
- Component: `crates/daimyo-engine/src/files.rs` `check_inputs`, `(None, Some(prefix))` arm.

**D4. major. Per-user memory mounts do not sync back from tasks.**
- Repro: harness task with `memory: [{store: n2-user, scope: perUser, access: write}]` writes `/memory/n2-user/profile.md` (exit 0). No version appears (task `01M4MQP9…`). Same for `r2-note.md` (task `01M4MQTDJJ34…`). Shared mounts sync.
- Suspected: the perUser write-back path (namespace or `live_prefix`), or the sidecar skipping perUser mounts. Not confirmed.
- Component: `bins/daimyo-sidecar` memory sync; `crates/daimyo-types/src/memory.rs` `live_prefix` / `namespace_of`.

**D5. major. Memory stores are not created on first use by a mount.**
- Repro: CR mounts `n2-firstuse` (shared, write). Task writes `/memory/n2-firstuse/first.md` (exit 0). `GET /v1/memory-stores/n2-firstuse` → 404, no `memory_stores` row, nothing synced. Spec: "Stores are created on first use or with POST".
- Component: engine memory sync or admission (`crates/daimyo-engine/src/memory.rs`).

**D6. major. `<owner>` s3 grant does not match default-key uploads.**
- Repro: a file created without a key lives at `users/user:service-account-daimyo-smoke/01M4MQMPSXAPZXHSRCYW0GPN28`. `<owner>` expands to `users/service-account-daimyo-smoke/` (strips `user:`), so a task with `<owner>` read gets 403 on it (r1 S9).
- Component: `crates/daimyo-broker/src/broker.rs` `expand_prefix` versus `crates/daimyo-engine/src/files.rs` `presign_upload` (`users/{principal.sub()}`).

**D7. major. `x-amz-copy-source` is silently dropped.**
- Repro: task `PUT tasks/<id>/copy.txt` with `x-amz-copy-source: /daimyo-qa/projects/qa/r1/input.txt` → 200, object 0 bytes.
- Component: `bins/daimyo-sidecar/src/s3.rs` `signed_request` forwards only `content-type`. Implement copy with a source check, or refuse.

**D8. minor. Virtual-hosted S3 requests are refused.**
- Repro: `Host: daimyo-qa.s3.local`, `PUT /tasks/<id>/vh.txt` → 403. Spec says virtual-hosted is parsed. `bucket_and_key` always takes the first segment as the bucket, so the branch is unreachable. Path-style works.
- Component: `bins/daimyo-sidecar/src/s3.rs` `bucket_and_key`.

**D9. minor. Memory document paths are percent-decoded before validation.**
- Repro: `PUT …/memories/a%2fb.md` → stored as `a/b.md`; `a%2e%2e/x.md` → `a../x.md`.
- Component: `crates/daimyo-api/src/routes/memory.rs` (wildcard capture) before `daimyo_types::memory::validate_path`.

**D10. minor. Stores accept a nonexistent project.**
- Repro: `POST /v1/orgs/qa/memory-stores {"name":"n2-noproject","project":"nosuchproject"}` → 200.
- Component: `crates/daimyo-api/src/routes/memory.rs` `create_store`.

**D11. major. Memory stores are not isolated by project.**
- Repro: agent in project `n2-iso` with `memory: [{store: n2-shared, access: read}]` (store in project `qa`) → `Ready=True/Valid`. Whether org-wide mounts are intended is not stated in the spec; for Main to decide.
- Component: `crates/daimyo-config` mount validation; `crates/daimyo-types/src/crd.rs` `MemoryMount`.

**D12. minor. Listing files with an empty prefix errors.**
- Repro: `GET /v1/orgs/qa/files` and `?prefix=` → 422 "key is empty" (REST and MCP `files_list`). An org-wide listing is impossible, and the message is misleading.
- Component: `crates/daimyo-engine/src/files.rs` `list_files` (`files::normalize("")`).

**D13. major. Prod dreams cannot run.**
- Repro: `POST /v1/memory-stores/n2-shared:dream?org=qa` → 404 "agent dreamer not found in project dreamer".
- Component: `deploy/helm/daimyo/values.yaml` (`memory.dreamerAgent`); `crates/daimyo-api/src/routes/memory.rs` (dream route has no agent field).

**D14. minor. Edge body limit is about 2 MiB, not 10 MiB.**
- Repro: `files_upload` over MCP with a 2 MiB raw body → 413, Envoy plain text. 1 MiB works. The documented inline cap is unreachable on the public path.
- Component: edge (Envoy) buffer limit, not the daimyo API.

**D15. minor, not tested. Presigned PUT does not bound object size.**
- `X-Amz-SignedHeaders=host` only, so the URL does not constrain `Content-Length`. The 1 GiB cap relies on declared sizes (D2) and the sidecar's own check. `[INFERENCE]`.

**D16. major. Sessions on agents with an `<owner>` s3 prefix cannot start.**
- Repro: session on an agent whose `objects` grant includes `{prefix: "<owner>", access: read}`: `POST /v1/orgs/qa/projects/qa/agents/n2-probe/sessions` → 200 (hot), then the turn task `01M4MQZZBMWB3CSPVVDH6KRV43` fails `start` with no message. Server log: `minting the session's grants failed: … prefix "<owner>" uses <owner> but the task has no user owner`, retried with backoff.
- Task runs with the same grant work (r1, r2), so the owner lookup fails for session turns.
- Component: `crates/daimyo-broker/src/broker.rs` `task_owner` / `s3_grant` on session turns; `crates/daimyo-engine/src/session/supervise.rs` (retry loop, `start` reason without message).

**D17. major. Memory written during a live session is not synced until the session closes.**
- Repro: session turn 1 writes `/memory/n2-shared/session-marker.md`. Turn ended 05:52; at +2.5 min no version existed. The write appeared only after `POST /v1/sessions/<id>:close`. The spec says sync every 60 s while hot.
- Component: sidecar hot sync loop; `crates/daimyo-engine/src/session/` (sync on close only).

**D18. minor. Session memory versions have no session attribution.**
- Repro: the version written from session `01M4MR7BNEVV…` has `task_id` = the session id and `session_id` = NULL.
- Component: memory sync attribution, `crates/daimyo-store/src/memory.rs`.

## BLOCKED

- Dreams: candidate review, approve into a new version, deny. Needs a dreamer at the configured name. Options for Main: deploy `dreamer/dreamer.dream` in `qa`, or run a disposable install with `[memory] dreamerAgent` set to `<project>/n2-dreamer.dream`.
- Per-org isolation and cross-owner file-read denial: need a disposable install with a second org. Not created.
- Quota ceilings (100 GiB, 100,000 files, 32-entry inputs, 1 GiB totals): not flooded in prod.

## Cleanup

- Deleted: CR `n2-probe` (agent and its revisions), CR `n2-iso-echo` and project `n2-iso`.
- Deleted via `DELETE /v1/memory-stores/{store}?org=qa` (204): `n2-shared`, `n2-ro`, `n2-user`, `n2-search`, `n2-noproject`. `n2-firstuse` never existed. DB: 0 `n2-%` stores, 0 `n2-%` versions.
- Closed session: `01M4MQZZ1XAQ137KR78KBRB9XF` (failed, D16) and `01M4MR7BNEVVGHADR1RMKC1MWQ`.
- Deleted files: `projects/qa/r1/*` (4), `projects/qa/r2/probe.sh`, `projects/qa/n2-mcp-23c37026/*` (2), `users/user:service-account-daimyo-smoke/01M4MQMPSXAPZXHSRCYW0GPN28`. All returned 204; `files` table has no `n2` keys.
- Left in the org bucket (no API route removes them): task artifacts and objects under `tasks/01M4MQP9…/`, `tasks/01M4MQTDJJ34…/`, `tasks/01M4MR7BXHWC…/` and `tasks/01M4MRC7CX4J…/`, the probe's `agents/n2-probe/home/n2-01M4MQP9….txt` and `agents/n2-probe/home/n2-01M4MQTD….txt`, the r1/r2 result files in `memory/n2-shared/results/`, and the `tasks/<r1>/copy.txt` (0 bytes). Main should remove these with the bucket tooling. These are under `tasks/`, `agents/n2-probe/home/`, and the `memory/n2-shared` tree.
- Echo admission tasks (`01M4MQNSJ2E55G6D9B46PGEEAX`, `01M4MQNYZVN01JJKBQCK6J5RH6`, `01M4MQNZA8ETNE3Y3QD9ERMEC4`, others) completed or were admitted without model use.

## Not confirmed

- D4 and D5 root causes are suspicions from the code and symptoms; task pod logs were not captured.
- D17 timing: the 60 s hot-sync interval was observed only as absence over ~2.5 min.
- Search margins come from three documents.
