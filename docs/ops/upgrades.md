# Upgrades

How a Daimyo release moves forward on a cluster. The chart is
`deploy/helm/daimyo`; migrations live in `crates/daimyo-store/migrations` and
are applied by `daimyo-server serve --migrate`. Commands below are for Helm 4
(`helm` 4.x); Helm 3 spells `--rollback-on-failure` as `--atomic`.

## Audit export recovery (additive migration 0170)

The server exports the previous UTC day of each org's audit chain at 00:15 UTC.
It creates the archive only when none exists. It compares an existing archive
with the database and records the day only when they match.

**Recovery is off by default.** Set `config.auditExport.reconcileFrom` to a
day (`"2026-01-01"`) to turn it on. The server then also runs a pass at start.
Each pass covers that day through yesterday, and never less than the last seven
days. A release with unchanged values only exports the previous day. The server
logs `audit export schedule` with `mode=on` or `mode=off` at start. To turn
recovery off, set the value back to `""` and upgrade.

Recovery writes archives, so it requires the storage check below. The chart does
not render with `reconcileFrom` set when `migrate.storageCheck.bucket` is empty
or `migrate.enabled` is `false`.

Migration 0170 adds the nullable column `audit_exports.verified_at`. The
previous server runs on this schema.

**Storage check.** Set `migrate.storageCheck.bucket` to one audit bucket to run
a create-only check before each database migration. The check writes
`preflight/create-only/<UUID>`, requires the store to refuse a second write, and
reads the first bytes back. On upgrade it runs in the migrate Job. A fresh
install has no such hook, so the server pod runs it before the server starts. A
storage outage then blocks the upgrade or the install. To turn the check off,
turn recovery off, set the value back to `""` and upgrade.

## A server that stops in time (no migrations)

On SIGTERM, SIGINT or a failed role, `daimyo-server` now exits within 10 s.
It did not close its database connections, and an open event stream could
keep it running until Kubernetes killed it after 30 s.

- The listeners stop accepting connections.
- Every response of unknown length fails at once: event streams, MCP streams,
  git transfers and file downloads. A client sees a lost connection, not the
  end of the stream. It reconnects, with `Last-Event-ID` where the stream has
  event ids. A download or a git command has to run again.
- Other requests get 5 s. A request still running then answers `503`.
- The server closes the database pools. PostgreSQL drops a statement that
  still waits about 1 s after its server is gone
  (`client_connection_check_interval`, set on the pooled connections).
- A cut deadline logs a warning that says `shutdown deadline passed`. A signal
  still exits with code 0, and a failed role with a non-zero code.
  `shutdown complete` logs `elapsed_ms`.

Nothing to configure. Pool sizes and the grace period are unchanged. During
the rollout that installs this release, the old pods still stop the old way.

## Compiled generation on Agent status (no migrations)

The `Compiled` condition of an `Agent` carries `observedGeneration`, the
`metadata.generation` it was computed from. Check one live Agent that is not
being deleted. Require exactly one `Compiled` condition with `status: "True"`
and a positive `observedGeneration` equal to `metadata.generation` on that
object. `Ready` is independent.

1. **All CRDs first.** Every file in `deploy/helm/daimyo/crds/` gains the
   field in its condition schema. Apply them as "CRDs" below says (on aether
   through its own CRD resources). The API server drops a field it does not
   know, so under an old CRD no Agent ever reads as compiled at its generation.
2. Roll out the server. It adds the field to each Agent as it reconciles it.

A fresh install needs no extra step: apply the CRDs of the release, then
install as "Fresh install" says. Check an Agent with:

```sh
kubectl -n org-<org> get agent <name> -o jsonpath='{.metadata.generation} {.status.conditions[?(@.type=="Compiled")]}'
```

An older server leaves the field out or behind, so after a rollback a newer
generation does not read as compiled. The CRDs can stay.

## Emptied sandbox slots (migration 0168)

The migration adds one column, one table and one trigger on
`swarm_sandbox_slots`. Older servers run beside it. The trigger clears the new
column when such a server restarts or ends a binding. Slots prepared before the
rollout have no marker and behave as before. A pod that started with an older
`daimyo-exec` also gets no marker.

## Lease groups (migration 0151)

Checklist: `docs/ops/lease-groups-rollout.md`; design:
`docs/specs/2026-12-23-lease-groups-design.md`. An Org may size named
groups in `spec.leaseGroups`. An Org without any behaves as before.

1. Apply `deploy/helm/daimyo/crds/daimyo-orgs.yaml` first: Helm does not
   upgrade CRDs, and the API server drops a field it does not know.
2. Roll out. Migration 0151 removes no data. It adds nullable columns, one
   table, one view and triggers on `tasks`, `swarms` and `workflow_runs`;
   redefines the generated column `leases.holder_machine_id`, which rewrites
   that small table; and builds a partial index on `workflow_steps`, which
   blocks writes there while it runs. It first takes all its table locks in
   tries of at most 0.6 s, for up to 2 minutes; if a table stays in use, the
   migrate Job fails with a lock timeout, nothing of 0151 stays, and the same
   upgrade can be started again. The server restarts as in any release; turns
   are adopted.
3. Add `leaseGroups` to the Org, before or after the app that uses them is
   out. The app registers what already runs.

`capacity: 0` pauses a group: nothing new starts, and what runs ends by
itself. On the group of agent turns it is a full stop: the next turn of
running work waits as well.

To undo it, remove `leaseGroups`: waiting turns go on at once and nothing
running is touched.

Migration 0151 changes constraints on `leases`, so it is not named "additive"
and the migrate Job of an image from before it refuses the database. The way
back to such an image:

1. Remove `leaseGroups` from every Org and wait until
   `GET /v1/orgs/{org}/lease-groups` shows no turn in line. An app that asks for
   places must be back on a release that does without them.
2. Deploy the older image with `migrate.enabled=false`. It runs on the newer
   schema; its servers also run beside the new ones during the rollout.
3. Leave the migration and `_sqlx_migrations` as they are. The next image with
   0151 goes out with `migrate.enabled=true` again.

Watch `daimyo_lease_group_wait_seconds` and `daimyo_lease_group_places` by org
and group, and `GET /v1/orgs/{org}/lease-groups` for who waits and why.

## MCP discovery and unattended agents

Apply the Agent and Workflow CRDs in `deploy/helm/daimyo/crds/` first.
Helm does not upgrade existing CRDs. Upgrade the server, broker, sidecar
and runner images before applying agent charts with the new fields.
Reconcile agents to compile new revisions. Previously compiled revisions
without server requirements retain best-effort discovery. No database
migration is needed.

Molecule, Claude Code, omp and Strands require each granted MCP server to
initialize and list tools by default. Set `optional: true` inside a grant's
`mcp` block if the agent can proceed without that server. Runners can reuse
cached catalogs or connections. Discovery does not guarantee later calls
will succeed or require the agent to invoke any particular tool.

Independently, set `harness.tools.askUser: false` to remove the built-in
question tool from discovery and reject direct calls on every operation
of an unattended agent. Existing agents keep their usual question behavior.

## Outbox rows deleted on publish; compressed archives (no migrations)

Branch `feat/outbox-delete-zstd-archives`, 2026-12-01. SPEC-0001 §6.5,
§12.2, §15.1, §15.2. The outbox publisher now deletes each row JetStream
acknowledged instead of setting `published_at`, so the table holds only
events still to publish. On aether it had kept every event since 2026-10-09
(about 10M rows, 11 GB, half the database) and filled the volume on
2026-11-28. Task `events.jsonl`, session `transcript.jsonl` and the daily
audit export are written zstd-compressed as `*.jsonl.zst`, about a tenth of
the plain size; the dream reads either name, so older archives stay readable.

After the server rolls, delete the rows published before it, walking the
primary key in ranges so each transaction is small and nothing rescans rows
already deleted, as the database owner on the primary:

```sh
kubectl -n daimyo-system exec <primary> -c postgres -- psql -U postgres -d daimyo -c "
DO \$\$ DECLARE lo bigint; hi bigint; BEGIN
  SELECT min(id), max(id) INTO lo, hi FROM outbox;
  WHILE lo <= hi LOOP
    DELETE FROM outbox WHERE id >= lo AND id < lo + 20000 AND published_at IS NOT NULL;
    COMMIT;
    lo := lo + 20000;
  END LOOP;
END \$\$;"
kubectl -n daimyo-system exec <primary> -c postgres -- psql -U postgres -d daimyo -c "VACUUM (ANALYZE) outbox;"
```

Dead-lettered rows (`dead_at` set) are never published and stay. `VACUUM`
returns the space to Postgres for reuse; the volume itself does not shrink.

## Memory stores owned by a person or shared

Released on aether 2026-11-30 at 00:40 UTC (aether `c0ef8364`, `d82f9084`,
`6909b5e6`): server and sidecar `603e7ade714ceb458ed2253e0a60f1a56d61ebf9`
(server
`sha256:f4d329933b3ed6c0a43e3e3c7b427617ff54898abbceab08683f33cb9df2faf7`,
sidecar
`sha256:5c02824fd89e6cd3b8880e0c19a9f348770ca740c875d9605a4eab360613366f`;
main pipeline 19513, every job green), with launch-stage labels in the same
image. SPEC-0004: a store is one person's or the org's, a caller attaches it
to a task or session, and a spec has no `perUser` mount. Migrations 0070
(`memory_stores.owner`, `memory_attachments`) and 0071 (`schedules.memory`).

In order, as it was done:

1. **CRDs.** Agent, Schedule and Workflow gain `instructions` on a mount and
   `memory` on schedules, triggers and `agent` steps. aether now applies the
   Workflow CRD through its own resource too.
2. **The server.** An ordinary rolling upgrade. During the roll the new pods
   briefly ran out of Postgres connection slots (old and new replicas and the
   migrate Job together); it cleared when the old pods left. From then until
   step 3, every Agent with a `perUser` mount compiled to `Ready=False`
   `MemoryMountInvalid` (its last revision kept serving).
3. **The agents.** The personal agents besides Orion mount `personal-shdrch`
   read-only; the memory-eval agent mounts nothing and the eval attaches each
   person's store.
4. **The split.** `daimyoctl memory split-users --org <org> --apply`.
   `personal`: 12 documents, 322 objects and 481 past workloads into
   `personal-shdrch`. `qa`: 402 namespaces of `memory-eval`, 23 documents,
   6132 workloads, no errors. `seven30` had none. A dry run reports 0
   workloads: it counts them only when it applies.
5. **Orion** `8d4bc276`: makes `personal-<person>` and attaches it to every
   session. Its chart drops the `perUser` mounts of `orion` and
   `coordinator`, which were not Ready from step 2 until then.

**Rollback.** Not tried. The split left the old namespaces' objects in the
bucket.

## Agent git author

Branch `feat/agent-git-author`, 2026-11-28. SPEC-0001 §6.1, §9.1: the new
optional `Agent.spec.git.author` (`{name, email}`) sets the commit author and
committer of that agent's task and session pods, over the org's `git.author`
and the per-agent GitLab user. Push authentication does not change. The org's
`git.author` now also applies in a `perAgent` org (it applied only under
`orgToken`), so a `perAgent` org that already sets one starts committing as it
instead of as the agent's user. No migration, no new configuration value, no
chart change besides the Agent and Org CRDs (the Org CRD only changes a field
description). In order:

1. **The Agent CRD first.** `deploy/helm/daimyo/crds/daimyo-agents.yaml` gains
   `spec.git`. Apply it as "CRDs" below says. Without it the apiserver prunes
   the field from an `Agent` that sets it, and the Agent API refuses it as an
   unknown field.
2. **The server.** An ordinary rolling upgrade. An older replica ignores the
   field and attributes commits as before, so set it on an `Agent` after the
   roll completes: an older replica's controller would compile the Agent
   into a revision without the author. The author is part of the revision, so
   changing it creates a new revision; a running pod keeps the author it
   launched with.

## GitLab API grants

Branch `gitlab-api-grant`, 2026-11-26. SPEC-0001 §9.1: `auth: {gitlab: {}}`
on an `http` or `mcp` grant sends the task's per-agent GitLab PAT, with
`read_api` added to its scopes, so an agent reads the GitLab REST API as its
own user instead of a static token in OpenBao. No migration, no new
configuration value, no chart change besides the Agent CRD. The server alone
changes; the sidecar and the harness images do not. In order:

1. **The Agent CRD first.** `deploy/helm/daimyo/crds/daimyo-agents.yaml`
   gains `gitlab` beside `secret` and `taskToken` under `http.auth` and
   `mcp.auth`. Apply it as "CRDs" below says (on aether through its own CRD
   resource, before the release). Without it the apiserver prunes `gitlab`
   and refuses the Agent: the remaining `auth: {}` matches neither old
   variant.
2. **The server.** An ordinary rolling upgrade. During the roll an older
   replica does not know the variant and fails the revision that uses it, so
   apply an Agent that uses it after the roll completes.
3. **Per agent.** Its org must be `git.identity: perAgent`, with
   `git.adminTokenSecret` set on the server, and the grant's `baseUrl` must
   have the origin of `git.defaultBaseUrl`; otherwise the mint fails before
   any GitLab call.

## Org LiteLLM team

Branch `feat/org-litellm-team`, 2026-11-28. SPEC-0001 §9.1: the new optional
`Org.spec.litellm.team` makes every model key minted for the org's workloads
join that LiteLLM team (`team_id` on `POST /key/generate`), so the gateway
enforces the team's model list. No migration, no new configuration value, no
chart change besides the Org CRD. The server alone changes. In order:

1. **The Org CRD first.** `deploy/helm/daimyo/crds/daimyo-orgs.yaml` gains
   `spec.litellm`. Apply it as "CRDs" below says. Without it the apiserver
   prunes the field from an `Org` that sets it.
2. **The server.** An ordinary rolling upgrade. An older replica ignores the
   field and mints keys without a team, so set it on an `Org` after the roll
   completes. The team must already exist in LiteLLM: a key minted for an
   unknown team is refused by the gateway and the mint fails. Keys already
   issued keep the team they were minted with.

## Token exchange

Not released when this was written (branch `feat/token-exchange`,
2026-11-25). SPEC-0001 §7.6: `POST /orgs/<org>/token` exchanges a workload
token for one of the same workload addressed to another audience, under the
new optional `Org.spec.tokenExchange`. No migration, no new configuration
value, no chart change besides the Org CRD. The server alone changes; the
sidecar and the harness images do not. What a release of it needs, in order:

1. **The Org CRD first.** `deploy/helm/daimyo/crds/daimyo-orgs.yaml` gains
   `spec.tokenExchange`. Apply it as "CRDs" below says (on aether through its
   own CRD resource, before the release). Without it the apiserver prunes the
   field from an `Org` that sets it, or refuses the `Org` under strict
   validation.
2. **The server.** An ordinary rolling upgrade. Existing `Org` objects need
   no edit: one without the field deserializes as before and exchanges
   nothing. During the roll a replica of the old version answers
   `POST /orgs/<org>/token` with `404`, and its discovery document has no
   `token_endpoint`, so a caller of the endpoint should be released after the
   roll completes.
3. **Per org, by the operator, after the roll.** An older replica's
   controller mirrors an `Org` into the store without the field it does not
   know. The rules, on the `Org`:

   ```yaml
   spec:
     tokenExchange:
       - from: meridian
         to: [deskplane, pop]
   ```

   Check `kubectl get dorg <org>` afterwards: a rule with an empty side or
   with `daimyo` in `to` leaves the org `Ready=False` with reason
   `TokenExchangeInvalid` and is not honoured.

The endpoint takes no bearer token (the subject token in the body is the
credential), so whatever reaches the org's discovery and JWKS routes reaches
it too; nothing is added to an ingress or a NetworkPolicy by the chart.

**Smoke check** after the upgrade: `GET
/orgs/<org>/.well-known/openid-configuration` names
`token_endpoint`; an exchange for an audience no rule lists answers `400`
`invalid_target`; `daimyo_token_exchanges_total` is exposed on the metrics
port.

**Rollback.** An older server ignores `spec.tokenExchange` in the stored
spec and serves no token endpoint. The CRD can stay.

**Not exercised.** The endpoint against OpenBao Transit signing (the tests
sign with local keys) and a real caller; an `Org` carrying the field through
a live apiserver.

## One search of documents and of what was said

Released on aether 2026-11-24 at 16:03 UTC, Helm revision 151 (aether
`e46dadf`): server and sidecar `a4ecc328ac840b0269b83f047c10e89668c59649`
(server
`sha256:f3cfbaf0c46986746394014549d75672a1aa3d4257ce2811ee81219c93ff9391`,
sidecar
`sha256:ee274213a6ef95c25eb509f55a774a13329ed25ecd28d8cfb2cccafd8154fa28`;
main pipeline 17600, every check and both builds green). No migration. The
plan changed the two image pins alone.

**What changes.** The sidecar's `memory_search` asks the recall route with
the same query and answers its four best passages as `conversations`
beside the store's `items` (§11c.3, Search). The tool descriptions and the
note in a harness agent's system prompt say which search is which, so every
agent that mounts a store compiles to a new revision. The sidecar's part
reaches pods started after the release.

**Why**, measured on one person's history with local models (a
`qwen3.8-27b` wrote the questions and judged, the server searched):

- 500 turns were read for lasting facts the person had stated; 129 came
  back and a second pass kept the 89 that were specific. Each was looked
  for where an agent looks. In the index every agent starts with: 17. In
  the index or the two best documents of a `memory_search`: 40. In the
  eight best passages of a `recall_search`: 77. In either: 83. Anywhere in
  the full text of the store's 13 documents: 54, so a consolidation had
  kept six in ten of what the person had said of lasting things and four
  in ten were only in the conversations.
- A first form of this test had a model answer from each context and a
  second grade the answer. It is void: the answering model said it did not
  know for 97 of 129 questions whose answer stood in its context for 60.

**Seen after the upgrade**, each on the live cluster:

- All 70 agents `Ready`; `orion`, `researcher` and `dev` got a revision at
  16:04 whose compiled prompt carries the new note.
- A `researcher` task as the operator called `memory_search` once and
  reported the answer's keys as `items` and `conversations`, nine documents
  and four passages, a passage's keys `at`, `agent`, `kind`,
  `conversation`, `task`, `score`, `text`.

## Tool files and mounts

Not released when this was written (branch `feat/tool-files`, 2026-11-24).
SPEC-0001 §9.6 and §11c.4: an `mcp` grant's `files` rules, `http.internal`,
and `Agent.spec.mounts`. No migration. What a release of it needs, in order:

1. **The Agent CRD first.** `deploy/helm/daimyo/crds/daimyo-agents.yaml`
   gains `spec.mounts`, `grants[].http.internal` and `grants[].mcp.files`.
   Apply it as "CRDs" below says (on aether through its own
   `kubectl_manifest`, before the release). Without it the apiserver prunes
   the three fields, or refuses the Agent under strict validation.
2. **Server and sidecar from the same commit.** The server compiles and
   mints the new fields; the sidecar enforces them. Both fields are left out
   of a grants file that does not use them, so agents without them are not
   affected by either order. The one combination to avoid: an agent with an
   `internal` http grant on a sidecar older than this serves that grant on
   port 15004 like any other, and ignores the file rules, so pin the sidecar
   before the first agent declares one. A running pod keeps its sidecar.
3. **The omp harness images** (`daimyo-harness-omp`, `-omp-dev`) for the
   `tool` command on `PATH`, and their pins in `config.harness.images`.
   Agents on an older harness image lose nothing but the command: the
   sidecar's convention works from any MCP client.
4. **Per org, by the operator.** For each mount, a PersistentVolumeClaim in
   `<org>-tasks` with an access mode that fits how many pods mount it at
   once (`ReadOnlyMany` or `ReadWriteMany` for a shared library). For each
   `via` grant with `auth.secret`, the secret under the org's OpenBao path.
   The `via` upstream must be reachable from the task namespace, as for
   any `http` grant.

**Rollback.** Agents that use the fields stop compiling on an older server
only if the CRD is also rolled back; with the CRD left in place an older
server ignores `files`, `internal` and `mounts` and compiles the agent
without them, which serves the `internal` grant on 15004. Remove the fields
from the agents before rolling the server back.

**Not exercised.** A real claim under Kata (the shared filesystem into the
guest, and NFS ownership for uid 65534, which `fsGroup` does not change) and
a real WebDAV server. The sidecar's behaviour is covered against fake
upstreams, the manifests by the launcher's tests.

## A search that stays fast, and a start that was dropped

Released on aether 2026-11-24 at 13:11 UTC, Helm revision 147 (aether
`79ce229`): server `59074db60ca28cc0b229f2a6f2818b572a88bc10`
(`sha256:82111accd316509c7ffa52fe3340cb5a28d0541e06fe972862df37a3306931e5`,
main pipeline 17549 green). No migration. The plan changed the server pin
alone, once two changes of another session's that the target pulled in had
been applied by their owner.

**What changes.**

- **The text pass keeps one plan.** The IDF text pass of recall and of
  memory search is a chain of CTEs. The planner folded the ones read once
  into their readers, and the plan PostgreSQL keeps for a prepared
  statement after five uses on a connection counted the whole scope once
  for every matched chunk: 8.7 seconds for a question the first five uses
  answered in 0.12, on each connection of the pool in turn. Every step is
  now `MATERIALIZED`. Reproduced on aether as the engine's role with
  `PREPARE` and seven `EXECUTE`s; with the fix, 0.08 to 0.13 seconds under
  `force_custom_plan` and `force_generic_plan`, the same rows.
- **A dropped start is failed.** A dream or observation still `pending`
  after 15 minutes is recorded `failed` by the indexer's round (§11c.3,
  Upkeep).

**Seen after the upgrade**, each on the live cluster:

- 120 recall searches in a row through the API: 2.2 seconds at the median
  and 3.2 at the 95th percentile, the last forty (1.9 at the median) no
  slower than the first twenty. 60 `memory_search` calls: 1.9 and 2.4. On
  146 a replay of 213 questions had taken 4.6 seconds at the median and
  16.1 at the 95th percentile.
- The two dreams of org `qa` left `pending` at 07:42 were `failed` at
  13:11:58 with `the start was interrupted before its task was admitted`.

What recall is worth, measured on 146 with 213 questions a local model
wrote from 213 of the operator's turns, each result judged by a local model
for whether it holds the answer: a passage with the answer was first for
80%, in the first three for 93% and in the first eight for 95%; the turn
the question was written from, 66%, 82% and 88%. Of the 26 questions whose
turn was not in the first eight, 20 had not reached the reranker. Two
changes were tried against the same questions and not made: the reranker
handed forty of the two passes' hundred best fused (answer in the first
eight 95.3% against 94.8%, for half as much reranking again), and
`qwen3-embedding-4b` in place of the 0.6B model with it (95.8%).

## Embeddings as pgvector (0067)

Migration 0067 turns `memory_chunks.embedding` and
`transcript_chunks.embedding` from `real[]` into pgvector's `vector`, adds
`embedding_dims` beside each, and creates the extension when it may. A
search stays exact: it measures every chunk the caller may read, by the
extension's distance and no longer by a cosine written in SQL.

**The database needs pgvector 0.5 or later, and the extension has to exist
before the migration runs unless the migrating role is a superuser.**
`CREATE EXTENSION vector` is not open to a database's owner.

- **CloudNativePG** (`cnpg.enabled`). The operand image ships pgvector. The
  chart renders a `Database` object (`cnpg.extensions`, default
  `[vector]`; operator 1.26 or later) that has the operator create the
  extension in the bootstrap database, which it adopts and never drops
  (`databaseReclaimPolicy: retain`). On an upgrade the migration runs in
  the pre-upgrade hook, before the release's objects are applied, so the
  object must be there from an earlier release: **upgrade the chart once
  with the previous server image, see `kubectl get database` report
  `APPLIED true`, then upgrade the server image.** Done the other way
  round the hook fails with `permission denied to create extension
  "vector"` and the release rolls back with nothing changed.
- **The chart's dev PostgreSQL, `deploy/dev` and CI** run
  `pgvector/pgvector:pg17-trixie`, PostgreSQL 17 on the base the
  `postgres:17` image has, and migrate as its superuser. A dev database
  already running `postgres:17` keeps its data when its image is changed.
- **Any other PostgreSQL**: install pgvector and run `CREATE EXTENSION
  vector` in the database as a superuser first.

**During the upgrade.** 0067 rewrites both tables under a lock (6 seconds
on a dev database with a few thousand chunks). Between the hook and the
end of the rollout a server of the release before still runs: its vector
pass is written for `real[]` and fails on the new column, so a
`memory_search` or `recall_search` it serves is an error until its pod is
replaced, and a chunk it indexes without an embedding is refused and
indexed again by its successor.

**Rollback** is not a matter of the image: a server before 0067 cannot
search the new columns. Restore the database, or turn the columns back by
hand (`ALTER COLUMN embedding TYPE real[] USING embedding::real[]`, the
`'{}'` default and `NOT NULL` after filling the missing ones, and drop
`embedding_dims`).

**On aether, 2026-11-24**, in the two steps above.

- Helm revision 145, 10:25 UTC: the chart at `92677e7` with the server of
  144. The plan changed the chart hash alone. Twenty seconds later
  `database.postgresql.cnpg.io/daimyo-pg-daimyo` was `APPLIED true` with
  `extensions: [{name: vector, applied: true}]`, `pg_extension` held
  `vector` 0.8.6 in `public`, the cluster was healthy and the database's
  owner unchanged. The server pods were not restarted.
- Helm revision 146, 11:22 UTC (aether `cb8a6b8`): server
  `a3355c60df0367a73a2f3b4ec8738d12bb1bb7b5`
  (`sha256:f445d74db04a4de3471b8efbb92595a530f6ab297dbb2621ad38ff43a6973a95`,
  main pipelines 17498 and 17499 green, the first on the pgvector image in
  CI). The plan changed the server pin alone. `_sqlx_migrations` holds 67;
  all 20,866 recall chunks and 108 memory chunks have a vector of 1,024
  dimensions; `transcript_chunks` went from 189 MB to 157 MB.
- The vector pass over the operator's 4,800 recall chunks, measured alone
  on the live database: 604 to 612 ms before, 20 to 31 ms after. Twelve
  searches through the API, the same twelve before and after: recall 2.86
  seconds at the median before and 1.63 after, with 96 items both times;
  `memory_search` 1.95 and 1.55, with 88 items before and 89 after (the
  store's documents were not held still between the two). What is left is
  the reranker.
- Ten minutes on, neither server pod had logged an error.

## Search that finds it, and an indexer that does not stop (0065, 0066)

Three releases on aether on 2026-11-24, each of the server image alone.

Helm revision 142, 03:30 UTC (aether `db062f0`): server
`7cbc5268de4ddd03de28f69b88aee58d0e6f08d6`
(`sha256:08a098322961e5121f707545f9b3bc1db51274fbed99b7149f2db150cf616874`,
main pipeline 17317 green). Values: `[memory] rerankModel =
"aether/qwen3-reranker-4b"` and `embeddingQueryPrefix`, the instruction
Qwen3-Embedding expects before a question. The plan changed the chart hash,
the server pin and those two values.

**What changes in 142.**

- **Ranking.** Recall and `memory_search` score the text pass by how rare
  the matched words are, embed the question behind the prefix, and have the
  reranker order what both passes found; `memory_search` places a document
  by its best chunk (§11c.3, Ranking and Search). With no `rerankModel` the
  passes are fused as before.
- **Indexer.** A deleted document leaves the memory indexer's queue once
  its chunks are removed. Before, it stayed owed for good; the consolidation
  of 2026-11-23 deleted 32 documents, one batch's worth, and from 23:35 UTC
  no document of any store was indexed. The fix needs no repair step.

**Seen after 142**, each on the live cluster:

- The config map carries both values. Two minutes after the rollout no
  document was owed: the 32 tombstones had left the queue and
  `journal/2026-11-23.md`, written at 00:17 and never indexed, was.
- 85 questions written from 85 turns of the operator's own history, asked
  of `POST /v1/recall:search`: the turn was first for 72%, in the first
  three for 87% and in the first eight for 93%. The same questions against
  Helm 141 an hour earlier: 39%, 55%, 68%.
- 168 questions written from the chunks of the operator's 11 documents,
  asked of `POST /v1/memory-stores/personal:search` with `user`: the right
  document was first for 84%, in the first two for 99%.
- A search took 6.2 seconds at the median (recall) and 4.9 (memory), 19.7
  and 9.1 at the 95th percentile, against 0.6 before: the reranker read
  some forty passages a search on a GPU that was also serving chat (4.6
  seconds a call at the median, as llama-swap logged them). 143 halves
  what it reads.

Helm revision 143, 05:00 UTC (aether `6f3a05d`): server
`e86e3c3f0681c3e5c8e6a5076e5daf56c5530e73`
(`sha256:4129b6cf5c7993b9db76a6dd0d7e790e2c4715d1ebf9d19c3dd1b1111df18d01`,
main pipeline 17364 green). The plan changed the server pin alone.

**What changes in 143.**

- **An agent's `memory_search`.** A search by a task that names no `user`
  reads the namespace the task's own mount maps to. Before, it read the
  shared namespace: an agent that mounts a store per user, which on aether
  is every agent of store `personal`, got `{"items": []}` for every search
  since per-user mounts exist.
- **Recall's queue** (0065). A task enters `transcript_queue` when it
  succeeds, by a trigger on `tasks`, and the indexer reads the queue. The
  indexer of 141 and 142 asked each round which finished tasks the ledger
  lacked: 4.7 seconds every 30 on aether with nothing owed. 0065 creates
  the table, the function and two triggers and drops `tasks_ended_idx`; it
  queues nothing itself, and each server queues the backlog once when its
  indexer first holds the lock. A server of 142 on this schema still works:
  it indexes by its own query and the queue's rows wait for a newer one.
- **Observer's entries.** The observer writes its entries to a file and
  names it, as the dreamer names its documents.
- **Reranker.** Fifteen passages from each pass, waited for 8 seconds.

**Seen after 143**, each on the live cluster:

- `_sqlx_migrations` holds 65 and `tasks` has `tasks_recall_insert` and
  `tasks_recall_update`. A `researcher` task that ended at 05:03:19 was in
  the queue and in the index at 05:03:32, and the queue was empty again.
- That task (`01M85YYNGRHNJR0JAJHRQ6A8SN`, as the operator) called
  `memory_search` with a question one of the operator's documents answers
  and got six documents, that one first with the passage that answers it,
  and the day's journal among them. The same call on 141 returned no item.
- The questions of 142 again: recall had the turn first for 75%, in the
  first three for 86% and in the first eight for 92%, at 2.4 seconds a
  search at the median and 8.4 at the 95th percentile; `memory_search` had
  the right document first for 84%, in the first two for 97% and in the
  first three for 99%, at 1.9 and 2.6 seconds.
- Of a recall search's time, 0.6 seconds is the vector pass reading all
  4,800 of the operator's chunks (measured alone, on an idle database). It
  has no index and grows with a person's history.

Helm revision 144, 09:53 UTC (aether `41bda2f`): server
`687283e612c6330b9c4a2e9ca4716cb55664b4f0`
(`sha256:532c595f7b9ab7ce545330421d2c8b776b839ef1933cac24db93084834e1d0e0`,
main pipeline 17483 green). The plan changed the server pin alone. It
answers the first nightly eval on the corrected image (07:10 UTC, on 143:
memory 57/58, observed 58/58, canary clean), in which four cases never
reached a question.

**What changes in 144.**

- **A dream's turns** (0066). Starting a dream or an observation listed
  the bucket under the prefix of every agent that mounts the store and read
  the task row of each object. In org `qa`, whose test agent had 25,000
  tasks, every start took 35 to 45 seconds for a person with five turns,
  and two timed out at the harness's 120 seconds when the object store
  also stalled. The turns are now read from `tasks`, a person's through
  `sessions_owner_idx` and `tasks_starter_idx`, and each archive by its
  key.
- **No `ask_user` for a memory agent.** The dreamer, the checker and the
  observer are not given the built-in MCP server. Two observers of that
  run ended by asking a question, which fails the observation.

**Seen after 144**, each on the live cluster:

- `_sqlx_migrations` holds 66 and both indexes exist.
- Two canary cases through both memory arms from a workstation (run
  `v144-0455`): 4/4 and 4/4, none errored, no leak. The six
  `POST …:dream` requests of the run took 0.4 to 1.8 seconds.
- The pod of a `memory-observer` task had no `DAIMYO_MCP_SERVERS`; the
  pod of a `memory-keeper` task beside it named the `daimyo` server.

Before 144, and on 143: the first dream the engine started by itself for
the operator's namespace, at 09:00:54 UTC. The dreamer answered in 10 min
51 s for $2.56 with twelve candidates (`MEMORY.md`, new; nine documents;
the journal of the day before, deleted once filed; `kept.md`), the checker
in 3 min for $0.85, and the set was applied at 09:14:52. The indexer then
owed nothing: the deleted journal left its queue.

Rollback of none was tried. 142 needs only the earlier server pin and the
two values removed. 143's schema is read by a 142 server as said above,
and 144's indexes by any.

## Memory that notes, indexes and recalls (0062, 0063, 0064)

Released on aether 2026-11-24 at 00:15 UTC, Helm revision 141 (aether
`bf54f0f`). Server and sidecar `f655f23aefdc2e8dbb38ae20e0fb38c0782d4089`,
harnesses `68db0d230e9277b6790e2a02bcf4a0ae30963ff6`; the two commits have the
same Rust tree, which main pipeline 17263 tested (fmt, clippy, rust-test,
rust-test-engine, ts-test, python-test, scripts-test green). Digests: server
`sha256:a64a078172a2b2b34caa6b710a9d89a1a1fb4980f228828353ddfb8147a145b9`,
sidecar
`sha256:4fb7793139f7bd32c779d999efcf49d63ab7029d9a9e578d415a798a9ddd0146`,
claude-code harness
`sha256:4ca95c735bdd4a888fa8dbcdbd5c7863989b6ab3437746048884e3fa26b51686`,
omp harness
`sha256:94b7d417395d917668721eba039cf99fbb70a57ab6d8e9328788336c682fa84a`.
Values: `[memory] observerModel = "moira/balanced"`, `observerBudgetUsd = 2`;
`dreamerImage` removed, since the claude-code pin is now the build the memory
agents need. The plan changed the chart hash, the four image pins and those
three values.

**What changes.**

- **Observer** (0062, `memory_dreams.kind`). A namespace whose conversations
  have been quiet for 10 minutes is observed by the platform agent
  `memory-observer`, which appends what they added to `journal/<day>.md`. An
  observation is a dream row of kind `observation`: applied, listed and
  reverted as one. With no `observerModel` nothing is observed.
- **Index.** The dreamer keeps `MEMORY.md`; a harness agent is given it in
  full when it is new to the conversation, and the three newest journal
  files, after the list of files. Needs the harness images above.
- **Checker's ledger.** The checker answers with a ledger of the old lines it
  vouches for; every other line of a rewritten or deleted document is kept in
  `kept.md`. A check that returns no ledger fails the dream.
- **Memory agents' tasks.** A task of `dreamer`, `memory-checker` or
  `memory-observer` is read only by whoever it runs as
  (`baseline-memory-agent-task`). Before it any user of an org could read
  another person's dreamer task, and with it the documents in its result.
- **Recall** (0063, 0064). Finished turns of agents that mount a store are
  indexed and searched with `POST /v1/recall:search`, as the sidecar's
  `recall_search` tool (new sidecar: pods started after the release);
  `POST /v1/recall:forget` takes passages out. The system prompt note of an
  agent that mounts a store names the tool, so those agents compile to a new
  revision at the upgrade.
- **Launch.** A start the API server's connection failed under is retried
  three times (§8.3).
- **Structured answers on Claude Code.** An answer the CLI's schema check
  sends back may be corrected twice (§6.3).

**Seen after the upgrade**, each on the live cluster:

- `_sqlx_migrations` holds 62, 63 and 64. All 30 agents of orgs `personal`,
  `qa` and `seven30` are `Ready`; `orion`, `researcher` and `dev` got a new
  revision at 00:16 whose compiled prompt names `recall_search`.
- The upkeep loop started an observation of `users/shdrch` 32 seconds after
  the upgrade began (`01M85EGY1ZRF3VBM0CAP78KCY1`) and its journal was
  written 83 seconds later: `journal/2026-11-23.md`, eight lines from two
  sessions of the day, each with its date, kind, subjects and session, four
  of them marked `unverified`.
- A `researcher` task (claude-code) as the operator
  (`01M85F0A4DH9D5A99MG1N4ZWAT`) said its prompt began with the memory block,
  listed `ask_user`, `memory_search` and `recall_search` on the `daimyo`
  server, and called `recall_search`, which answered through the sidecar.
- In org `qa` the owner of a dreamer task reads it (200), another eval
  person is refused (403, `policies: ["baseline-memory-agent-task"]`) and
  lists no dreamer task.
- The recall index read the history oldest first at about 830 turns a
  minute with every chunk embedded (`aether/qwen3-embedding:0.6b`): 9,440
  turns in the first 11 minutes. A search as the operator returns passages
  of `orion` sessions with their times.

Rollback to 140 was not tried. It needs server, sidecar and harnesses
together and the `dreamerImage` value back. Migrations 0062 to 0064 add a
column with a default and two tables; a 140 server has no query that names
`kind`, so it would list an observation left behind as a dream.

## Memory that keeps itself (0059, 0060)

Released on aether 2026-11-23 in two steps.

Helm revision 136: server `ad11b9184c7e8f44ff7f52e1256e783366e3bce9`
(`sha256:2f2f07cf89cbf43dd6b11bb51a0646cece3f8e28dfeac77756fded449a95cc8c`,
main pipeline 16798). Migration 0059 (`memory_dreams.versions`). A dream's
input is files (SPEC-0001 §11c.3), `sessions:import` and dream revert are in.
`[memory] dreamerModel` went to `moira/frontier` and `dreamerBudgetUsd` to 50.

Helm revision 137: server and sidecar
`68f05076b3d6251a07a39894ff605708e0203143` (main pipeline 16838: fmt, clippy,
rust-test, rust-test-engine and both builds green). Digests: server
`sha256:0ad9259eb911e78859a808aefe9ca12b8d83883b14a6283a4ad0c2ddefea78dd`,
sidecar
`sha256:20dc4f8a5aaccb4f96e63027768efb453807b3f45914b4ecc8e588ed38c40dc6`.
Migration 0060 (`memory_stores.upkeep`). The chart renders `[memory.upkeep]`
and `upkeepIntervalSecs`; aether sets `dreamAt = "04:00"`,
`timezone = "America/Toronto"`.

What was seen on the way, each on the live cluster:

- The 09:02 UTC dream of 2026-11-23 (server `ff23dc1`) was given 635 KB in one
  prompt. The claude-code harness summarized its context, the documents were
  lost, and the dreamer answered `{"candidates": []}`, recorded as `applied`
  with 0 changes. That dream was reverted afterwards so that it is not taken
  for the namespace's last applied dream.
- The first dream on revision 136 had about 320 input files. Its pod went
  `Failed` within seconds of starting with nothing in its log; the task failed
  `start`. The fetch list was one argument of the `fetch-inputs` init
  container and longer than the 128 KiB Linux allows (inferred from the list's
  size; the container left no log). Revision 137 mounts a list over 96 KiB
  from the grants Secret and writes a conversation's tool calls as one file.
  The same limit applied to `fetch-memory`: a namespace of about 250 documents
  would not have started a pod.
- On revision 137 the dreamer's pod, which asked for its whole limit (1 CPU,
  2Gi), stayed `Pending` on a full cluster (`Insufficient cpu`, `Insufficient
  memory` on the three kata-reclaim nodes) and was relaunched every few
  minutes. `f08e576` has it ask for 100m and 512Mi.
- The upkeep loop was checked with a conversation filed for a throwaway person
  of org `qa`: 15 seconds after the import the server logged `memory upkeep
  started a dream` for `users/eval-upkeepcheck`, started with `autoApply`.
- An org issuer whose prefix is `user:eval-` yields a service principal, not
  a user: only the exact prefix `user:` does. Such a principal's memory
  namespace is `users/user:eval-…`, so its calls on `users/eval-…` were
  `policy-denied` by `baseline-memory-namespace-service`. Org `qa` now maps the
  eval issuer with `user:` and `requiredClaims: {sub: "eval-*"}`.

Helm revision 138: server `f08e57644dec0e298d2c1a13b6d2da305dca270b`
(`sha256:db8b0f8df78755cdcc4d6ec46a44ba68054558cb9fbc5faa0a509f402ba65960`,
main pipeline 16882): the dreamer asks for 100m CPU and 512Mi. On it the first
dream of a real namespace ran to the end: 42 documents and 29 conversations
(330 turns, 1.2 MB) read from files in 18 minutes on `moira/frontier`, with a
candidate set of 10 rewritten documents and 32 deleted. It carried the
person's corrections and a month of lab results into the documents. Read
against the old documents by a model (`moira/balanced`, one call per old
document), the set no longer held over 100 facts of the 32 files it deleted,
so it was denied. A second dream, told to lose nothing, wrote ten documents
in its workspace and could submit five of them: a rewrite of that size does
not fit the one answer a model gives. It was denied too.

Helm revision 139: server `a8e6cb4209846bf1dbf836099f81ffc07a02030e`
(`sha256:453f4179e5e28040e341ed21b2e59f59578b679253728dde16c4041c5c203e2e`,
main pipeline 17027). Migration 0061 (`memory_dreams.check_task_id`). A
candidate set is checked by `memory-checker` before it can be applied and the
lines it names are kept in `kept.md` (SPEC-0001 §11c.3); the dreamer's prompt
says to lose nothing; a service is never given a person's `sub` (`4abb690`).
On it a dream of the same namespace went `running` (37 min), `checking`
(3.5 min), `candidate`: the checker named 89 lines and the set gained a
`kept.md` of 17 KB. The dreamer's answer again held one of the documents it
had written, with all 32 deletes, so the set was denied.

Helm revision 140: server `be1a00cea33dccde149e7be79113fcba5ad3f5aa`
(`sha256:c9a116d22db1325e57ba714779928b3bbd5596e6ef2a21d34e74188037335bd3`,
main pipeline 17045) and `[memory] dreamerImage` set to the claude-code
harness of the same commit
(`sha256:5d2c8c6273b2cb412b713ca61f9ef24409663dff916126ff76ed79c195707fe3`).
The dreamer names the file of each document it writes (`{"$file": path}`,
SPEC-0001 §6.3) and the harness reads it in. The other claude-code agents
stay on the harness `[harness.images]` pins. A dreamer on a harness older
than `be1a00c` returns the file value unread, which `candidates_of` refuses
(`candidate <path> has no content`) and the dream fails, so `dreamerImage`
and the server move together.
On it the same namespace's dream ran 22 minutes and its check 3: ten
documents written through file values (92 KB, the largest 23.7 KB), 32
deleted, six lines kept in `kept.md`. Read against the 42 old documents by a
model (`moira/balanced`, one call per old document), 36 of them had one
clause the new set no longer held and six calls returned no answer. For
those six, each of their 352 tokens that carry a number was looked for in
the new set: 340 stand there word for word, five reworded (`#104` as
`Suite 104`), and seven are gone with the line otherwise kept: four times of
day on dated quotes, the hours of a past event, an approximate date beside
the reminder date that was kept, and the heading of a shortlist a later
conversation replaced. The set was applied at 17:37 UTC on 2026-11-23: 42
documents and 81 KB became 11 and 92 KB.

Rollback of 137 to 136 needs the sidecar and server together: server 137
passes `--list-file` to the sidecar for a long list, which sidecar `0143d79`
does not read. A short list is still an argument, so a pod relaunched on an
older sidecar image starts. Migrations 0059 and 0060 add one column each with
a default and need no down step for an older server.

## Memory that keeps time (no migrations)

Released on aether 2026-11-22, Helm revision 133: server, sidecar and omp
harness `0143d798f401f5027edec4ab933475222869f997` (merge request !28
pipeline 16385 and main pipeline 16400 green). Digests: server
`sha256:360343afb5a763e682e8bb6c727b3523ce2ff6a3ef8adc8089c30508de4a87c2`,
sidecar
`sha256:733c8441d6210fe3d3233e1ec81154b6b192333909479e459887bc0a6eb91f64`,
omp harness
`daimyo-harness-omp@sha256:dc33e1f498e317a04d5557628ea9f858c25120ed3e99eaedd941b912de5c9a75`.
Aether pin commit: `372358a`. The claude-code harness, the workflow runner
and `omp-dev` are not moved, so claude-code agents do not get the per-turn
list yet.

**What changes.** Applies to pods started after the release.

- A session's sync never replaces a version it has not seen. The sidecar
  reports the version each change started from; when the store moved on, the
  engine merges the two by line, and keeps both sides of a line both changed.
  The pod also pulls what others wrote, every 60 s.
- Every turn of an SDK harness agent starts with the list of its memory
  files and when each was last written (UTC). File times in the mount are
  the version times.
- The dreamer is given `updatedAt` per document and `now`, and its prompt
  tells it the newer of a document line and a transcript wins.
- `GET /v1/memory-stores/{store}/dreams?user=&limit=` lists a namespace's
  dreams; MCP `memory_dream_get` reads one.
- A turn whose session spend cannot be read is retried for 5 minutes and
  then fails saying the spend could not be read. Before, it failed at once
  as "the session background budget is spent".

**Verification on aether.** In one `orion` session of org `personal`
(`01M82HP4C3MDEK4C4WXV1M8433`, pod on the new sidecar):

- The turn's reply quoted the list it was given: two files, each with its
  written time.
- A document written through the API appeared in the pod's mount within
  75 s with the write's time as its file time.
- The pod then appended a line to its copy while the API changed another
  line of the same document. The next sync recorded version 3, authored by
  the session, holding both changes.
- Deleting the document through the API removed it from the mount within
  75 s.
- The dreams listing returned the namespace's one dream.

**Not verified on aether.** The spend retry (tests only). The dreamer's use
of dates: no dream had run on the new server when this was written.

**Follow-up, Helm revision 134 (2026-11-23).** A session calling
`memory_dream_get` was refused (`memory::dream on memory store personal is
not permitted`): a task had no `memory::dream` permit. Server
`313e4cd184a037e4bc5707ae9ba61d99c076ac5d` (merge request !29 pipeline
16667; digest
`sha256:749124b8d3be91a6108dc11677e16e2c43ebdd165ca8023dd88784ca70fba76e`,
Aether pin `e36d6e5`) permits a task to list, read, approve and deny the
dreams of a store it mounts write, in the namespace that mount resolves for
its caller, and refuses a task that starts one. After it, an `orion`
session's `memory_dream_get` answered with the dream's state and its 8
changes (session `01M83KVYQADTR4X24TAY3C76HS`). Approving or denying from a
session is covered by the test, not exercised on aether.

**Follow-up, Helm revision 135 (2026-11-23).** Server
`ff23dc142875f1148acde9d367b909c4db9453fa` (pushed to main; pipeline 16725:
clippy, rust-test-engine and the server build green, fmt red on line
wrapping fixed in `abbfd9f`; digest
`sha256:3ad7f9b9d9631c42386af2a004de1b08c5f74568e5abeeb53b5d40c3334ec703`,
Aether pin `3cfbe9f`). The dreamer was reading the raw event log of each
task and session. That log holds the agent's tool calls, their results and
its text, and not the turn's input, so the dreamer never saw what the person
said. A closed session's turns also reached it twice, once in the session's
transcript and once per turn task. It now reads conversations: each archived
turn as what was asked, the tools called and what was answered, a session's
turns as one entry (SPEC-0001 §11c.3).

Checked on aether: a dream of one person's namespace of `personal` with
`since: 24h` was started on the new server and its task input read from the
database: 42 documents (81 KB) and 19 conversations (539 KB) holding 218
turns, every turn with its `user:` line. The dream was canceled before it
proposed anything. Not checked: what a dream proposes from this input.
Orion prefixes each turn's prompt with its skill list, which the dreamer now
reads once per turn.

## Per-user memory dreams (no migrations)

Released on aether 2026-11-22, Helm revision 131: server
`0304c772ca9061ac9a964038d8ecacdacfd09319` (merge request !26 pipeline 15956
and main pipeline 15970: fmt, clippy, rust-test, rust-test-engine and the
server build green), image digest
`sha256:12476d30144409d0c12225e1300510fd2d95bb7ff54489fbaad3dbecef33428f`.
Aether pin commit: `4c0c208`. Sidecar and harnesses are unchanged.

**What changes.** `POST /v1/memory-stores/{store}:dream`, MCP `memory_dream`
and `daimyoctl memory dream --user <person>` take a person. The dream then
consolidates `users/<person>` and nothing else: the dreamer is given that
namespace's documents, and of the archived transcripts only that person's
sessions and the tasks that person started. Approval writes that namespace
only. A dream without `user` behaves as before. Until this release no dream
could reach a `perUser` store's documents, and `memory_dreams` was empty in
production.

**Verification on aether.** A dream for one person of the `personal` store
(37 documents, 52 KB, `since: 14d`, built-in dreamer on `moira/balanced`) ran
for about 17 minutes and recorded a candidate set of 8 writes and no deletes
in `users/<person>`; the dream view reports that namespace. The candidate set
was read by hand before any approval. It was not approved as produced: it
merged the documents correctly where checked, but carried into a health file
values from a document the person had called an example in the conversation
where it came up, and it left the files it was asked to fold in undeleted
while omitting part of their content. Approval and denial of a per-user dream
are covered by the test, not yet exercised on aether.

**Not covered by a test.** The transcript filter (owner of a session,
`trigger.by` of a task) is exercised only by the run above; the test fixture
has no archived transcripts.

## omp image eviction in chunks (no migrations)

Released on aether 2026-11-21, Helm revision 130: omp harness
`419777cc7c0a1d5a85a350c061696a3c47ee1bc7` (main pipeline 15504, whose
`build:harness-omp` ran the image's verify stage on omp/18.22.2: 106 tests
plus the job, origin and image-eviction smokes), image
`daimyo-harness-omp@sha256:eafdd702d3d6c0f6108a95dc022af5fc4a2198b0576b96a8f817e0453bac086a`.
Aether pin commit: `3295821`. Server, sidecar and the other harnesses are
unchanged; `omp-dev` is not moved.

**Symptom.** A session that took screenshots lost the gateway's prompt cache
on every screenshot. omp has no catalog rule for the `daimyo` provider, so it
kept 5 images per request and dropped the oldest when a sixth arrived. That
removed a message about 20 messages back, and both Claude and GPT then
cached only the system prompt and tools. In Orion thread
`01M7XZSMSN88A9BTP6Q6FZ1DYD` (2026-11-21, `chatgpt/gpt-6.1-terra`), 68 of 203
model calls reported exactly 37,888 cached tokens and re-sent up to 86,416.

**What changes for omp agents.** Applies to pods started after the release.

- Generated models declare `imageCountBudget: 10`.
- The patch evicts images in chunks of half the budget. Once a request would
  carry an eleventh image, the five oldest go at once, so the images a
  request carries change once per five screenshots and six to ten stay in
  view.

**Verification on aether.** The first task pod started after the release
(`cicada-tasks/task-01m7z9k6nj9sfvc3g7xpr6zqe6`, 14:54:02Z) ran the new
image. A throwaway omp agent in org `qa` (`moira/flash`, `bash` and `files`)
read twelve PNG files one per step (task `01M7ZDXBWNG7ZCMVRQ6N1ZTQT5`). The
gateway's logged requests carried 1, 2, … 10 images, then 6 when the
eleventh arrived, then 7; the agent's last message counted 7. The old
harness would have stopped at 5. The agent was deleted afterwards. The
requests were under 9,000 tokens and reported no cached tokens either way,
so this shows which images are sent, not the cache hit rate: the counters
of a long screenshot session on the new image have not been read yet.

**Bumping omp again.** The patch gained one hunk, in
`src/session/provider-image-budget.ts` (10 lines added, 2 removed). The
ordered MCP tools, the unknown-argument passthrough and this hunk are not
Daimyo-specific and could go upstream.

## Audit last-hash lookup (no migrations)

Released on aether 2026-11-18, Helm revision 125: server
`ae99644d61d0934dbff7bc67935d54924de8b101` (main pipeline 14343: fmt, clippy,
rust-test, rust-test-engine and the server build green), image digest
`sha256:6be01defbf42c5647a522bdb98a2698f6da9e6343b8c388fa5e032bcdd953cd3`.
Aether pin commit: `b12c6e9`. Sidecar and harnesses are unchanged; the
sidecar's build in that pipeline failed on a full runner disk and is not part
of this release.

**Failure mode.** Every audited request reads the org's newest audit hash
while holding the org's advisory lock. `SELECT hash FROM audit WHERE org_id =
$1 ORDER BY id DESC LIMIT 1`, as a cached prepared statement, gets a generic
plan that walks `audit_pkey` backwards and filters by org instead of using
`audit_org_id_idx`. For an org whose newest audit row is far behind the table
head the lookup reads every row in between: qa, about one million rows behind
after four idle days, took about a minute, and every other request for qa
waited on the lock and answered 503 `lock timeout`. Orgs that write
constantly never show it. One request left to finish appends a fresh row and
the org answers at once again, until it next goes quiet.

**Fix.** The lookup reads `(org_id, id) <= ($1, max) ORDER BY org_id DESC, id
DESC LIMIT 1` and checks the org outside the limit, a form only
`audit_org_id_idx` fits whatever plan is cached. The time-bounded anchor of
the daily export and the re-hash anchor use the same form.

**Verification on aether.** Before the release the statement ran under a
forced generic plan on the live database (4.66 million audit rows): an index
scan on `audit_org_id_idx`, 3 ms for seven30 and for qa. After it, `agents
ls` answered in under a second for qa, personal and cicada, and no session
waited on a lock. An audited request for seven30, 4.6 million rows behind
the head, was not made: the login at hand is not trusted for that org.

## omp 18.22.2 and `eval` (no migrations)

Released on aether 2026-11-18, Helm revision 123: omp harness
`28499690a7565d1a5e574c282ec9607d57b7d307` (main pipeline 14169, whose
`build:harness-omp` ran the image's verify stage on omp/18.22.2: 106 tests
plus the job and origin smokes), image
`daimyo-harness-omp@sha256:efdd2cb5b092d4ac3b389d8e6be462caa99ab14ca1e9ef1663c2d47f3708caff`.
Aether pin commit: `ba5c3be`. Server, sidecar and the other harnesses are
unchanged. `omp-dev` moved the same day in Helm revision 124 (Aether pin
commit `c13eb93`), image
`daimyo-harness-omp-dev@sha256:5a92e1e757ea45c0b3ab506e10c357f14788b8e4815b0955b100f040e8ca317b`,
after the [conformance kit](conformance-kit.md) attested it for org personal
from a laptop (7 checks passed, `events` and `cancel` skipped). A turn on
`dev` then listed `eval` and ran `rustc` and `node` in a `kata` pod.

**What changes for omp agents.** Applies to pods started after the release.

- An agent with the `bash` group gets `eval`: JavaScript cells that can call
  the agent's enabled tools as `tool.<name>(args)`. A cell is decided by the
  permission hook as a `bash` call, and each tool a cell calls is decided
  again on its own group. A cell's own `fetch`, `sh()` and Bun APIs are not
  tool calls: the `files` and `web` groups do not bound a cell, as they do
  not bound `bash`.
- A subagent without an output schema has no `yield` tool; its final
  message is its result.
- Bundle agent definitions are written to `$PI_CODING_AGENT_DIR/agents`,
  where omp reads user agents since 18.18.8.
- Generated models declare `reasoning: false`. Without it omp 18.22 probes
  each model with real chat requests before a session's first prompt.
- `task.workerThreads: 0` keeps subagents on the main thread.

**Bumping omp again.**

1. Apply the previous patch to the new source, port the hunks that fail, and
   keep the added and removed line counts equal to the previous patch.
   Regenerate `patch.sha256`, `upstream-source.sha256` and `bun.lock` with
   the image's Bun.
2. Build the image's `verify` stage with only the bump first. A red real-CLI
   test is the compatibility signal: this bump surfaced the thinking probe,
   the moved user-agent directory and the `yield` change that way.
3. Run `bun harness/omp/smoke-background.ts omp` and again with `persist`;
   it is not part of the image gate.
4. Resume a transcript written by the old image with the new one.

**Smoke run on aether, org qa.**

- `qa/e2e-omp.ask` before the release listed `task`, `wait`, `bash` and
  `mcp__daimyo_ask_user`; after it, the same turn also listed `eval`.
- An `eval` cell that called `tool.bash` printed `EVAL_PRODUCT=391
  BRIDGE_OK`.
- A `task` subagent returned `CHILD_BASH_OK` as its final message. The task
  pod ran the image above under `kata` as uid 65534.
- Background jobs: a throwaway omp session agent with
  `sessions.backgroundJobs: true` started an async `bash` job and ended
  turn 1; turn 2 was the job-origin turn and answered with the job's output.
  The session was closed and the agent deleted.

The first audited request in org qa answered 503 `lock timeout` before this
smoke could start; see **Audit last-hash lookup** above.

## Live session grant delivery (no migrations)

Released on aether 2026-11-13, Helm revision 119: server and sidecar
`82ef13c6433fe41d7a95ec1e9b732e853dc9d70e` (MR !24; pipelines 13658 and
13659 green). Aether pin commit: `0d27000`. Seven idle old Orion pods were
recycled; the session that reported the 401 was warmed on the new sidecar.

Live QA proof, session `01M7BJEDX9DK0XCR3HAK8AH905`: baseline model turn
succeeded; only that session's renewal deadline was brought forward. The
running sidecar acquired the replacement key over exec. The original model
key was revoked at 23:09:54Z; the next turn at 23:10:07Z logged a live-file
reload and model HTTP 200, returning `GRANTS_RENEWAL_OK`. The disposable
session was closed afterward. No production session deadline was changed.

Deploy the server and sidecar together. New Kata pods mount a sidecar-only
`medium: Memory` volume at `/grants-live`; recycle pre-upgrade session pods
after their active turns finish so they acquire both the mount and new sidecar.
A server rollout alone does not upgrade running session pods.

Renewal reads the effective grants through `read-grants`, then sends compact
JSON over exec stdin to `install-grants --expected-sha256 <digest>`. The
installer holds a persistent file lock while comparing the current bytes and
atomically replacing them. A delayed older installer cannot overwrite a later
accepted renewal. The Secret is patched only after acknowledged installation;
it is not the source of truth for a running pod.

An uncertain delivery leaves the candidate keys valid and tracked until a
successful renewal reconciles them or workload/expiry cleanup removes them.
Revoking a candidate immediately after a lost exec connection is unsafe:
the sidecar may already be using it. Exec argv and logs must never contain
grant credentials.

Verify renewal on a fresh pod: the sidecar logs `reloaded grants` with
`source: live`, the old model key is revoked after the handoff, and a subsequent
model request succeeds. Readiness alone does not exercise this path.

## Relaunch waits for the old pod; per-agent pre-pull (no migrations)

Released on aether 2026-10-31 (helm revision 100): server 19ae53c, sidecar unchanged.

- **Kata `finish` now returns only once the pod has left the apiserver.** It force-deletes the pod by UID once the grace period plus 15 s has passed. Before this, an upgrade cycle could relaunch while the old sidecar's SIGTERM journal sync was still rewriting `manifest.json`. The relaunch's `create` then answered with the terminating pod, and the retry presigned an older chain, so `restore-journal` failed with `no --object URL names …/inc-N-M`. Teardown, cold, upgrade and lost-pod paths now take as long as the pod's actual termination (seconds for a harness that honours SIGTERM).
- **`prepull.images`** pulls per-agent `harness.image` overrides. aether lists `omp-dev`, which removes the ~66–74 s first-pod pull of the 1 GB image on each amd64 node.

## Provider waits and the engine pool

**Failure mode.** Broker minting used to retain one engine-pool connection
for the whole mint while it waited on external providers. If OpenBao hung,
enough concurrent mints could therefore occupy every engine connection even
though the mints themselves were making no database progress. Other engine
work then stalled or timed out.

This was masked by readiness: `/readyz` checks database reachability through
its separate reserved health pool, not through the engine pool. Pods could
therefore remain Ready while the engine pool was exhausted. Green readiness
did not prove that mints, admission or other engine work could proceed; it
only proved that the database answered the readiness probe.

**Mitigation and recovery order.** During this failure, in this order:

1. Stop feeding or retrying the affected mint path; do not drain queued mints
   into a provider wait that is still unbounded.
2. Restore or restart the hung provider path, or deploy the server fix that
   bounds it, before resuming mint retries.
3. Verify that the engine pool itself has recovered: engine connections are
   released and unrelated engine work completes. Do not use a green `/readyz`
   alone as the recovery signal, because readiness can remain green
   throughout the divergence.
4. Resume or retry mints only after the provider bound or fix is in place.
5. Let the broker sweep clean up recorded orphaned credentials, and treat
   rollback warnings as items to follow up rather than as proof that cleanup
   completed.

**Post-fix invariants.**

- Every public OpenBao operation has a ten-second end-to-end deadline,
  including credential reads, authentication/session waits, the request and
  the response body. A timed-out operation surfaces an error instead of
  waiting indefinitely; OpenBao maintenance retries on a later pass.
- Minting borrows an engine connection only for short database work and
  releases it before awaiting an external provider. It borrows another
  connection afterwards when it needs to record or read state. A provider
  wait therefore holds no engine-pool connection.
- The per-agent GitLab membership reconcile keeps its cross-replica
  transaction lock for that org/agent on a dedicated lazy four-connection
  pool, separate from engine work and Deskplane cleanup. Acquiring a
  reconciliation connection takes at most five seconds; GitLab HTTP requests
  have a ten-second deadline including response bodies. Short identity reads
  and sweep bookkeeping use engine connections only between provider calls.
- Rollback accounting is preserved. A failed mint attempts to delete an
  external credential before marking its grant row revoked. If the external
  delete fails, the row remains discoverable for the sweep rather than being
  marked revoked. Marking or persisting that bookkeeping is best-effort and
  failures are logged explicitly; if the database itself is unavailable, there
  is no durable guarantee that an undeleted credential was recorded, so
  rollback warnings require follow-up.

## Session background jobs and background agent calls (0051–0057)

Released on aether 2026-10-31 (helm revisions 95 and 96):
- server and sidecar c151904;
- claude-code harness 1c24a22, whose SDK carries the job-origin input fix;
- the Agent CRD with `sessions.backgroundJobs` and `budgetUsd`, applied server-side before Helm.

**Migrations.**
- 0051–0055 and 0057 are additive.
- 0056 rewrites `session_jobs.kind` `agent` to `subagent`. That table was empty before this release.

Take a CNPG `Backup` before the upgrade; the pre-upgrade hook migrates. Rolling back the server after an agent enabled background jobs is not supported: an old server ignores `session_jobs`, so live jobs and completions would be stranded. Roll forward instead.

**What changes for existing agents.** Everything is opt-in per agent: `sessions.backgroundJobs: true` with a positive `budgetUsd`. Without it, sessions keep their existing semantics. A sidecar offers `background: true` on agent tools only when the session's revision enables background jobs and has `calls`.

**Harness pins.**
- A runtime advertises background jobs only when its pinned harness carries the job module: claude-code from 1c24a22, omp from c2fb823 (main's omp harness, omp 18.14.1 with the job patch; aether since helm revision 101).
- A stock omp side build (no job patch, e.g. harness-1031-ask) does not. An omp agent that enables background jobs on one fails the runtime handshake and its turns are refused. Pin omp from main before enabling background jobs on an omp agent.

**Smoke.**
1. Create a throwaway session agent in org `qa` (harness claude-code, `sessions.backgroundJobs: true`, `calls: [e2e-omp.ask]`, `idleTtl: 2m`).
2. Ask it to call `e2e_omp_ask` with `background: true` and a prompt that sleeps longer than the idle window.
3. Expect:
   - the call returns at once;
   - the parent goes `cold`;
   - the child's completion warms it;
   - one job-origin turn receives the wrapped result.
4. Close the sessions and delete the agent.

## Standalone schedules (0049)

Migration `0049_standalone_schedules.sql` is additive: it preserves nested CEL
input and adds source, static JSON input, resource UID and target readiness to
the existing schedule table. Existing rows remain `source=spec`. Keep these
columns on recovery; do not reverse the migration or drop JSON/source data.

Before release, migrate org Cedar policies that explicitly apply `schedule::*`
to Agent/Workflow entity IDs to named Schedule entities. All seven actions
(`schedule::create`, `schedule::update`, `schedule::delete`, `schedule::read`,
`schedule::pause`, `schedule::resume`, `schedule::run`) use Schedule identity
`{org, project, kind, owner, name}` with a Project parent. Project/org ancestry
continues to apply. API creation and retargeting (including endpoint changes)
also require `agent::invoke` on the target Operation with caller context, not
a guessed `task::create` permission. GitOps definition authors need Kubernetes
RBAC; scheduled execution still uses ordinary task admission.

All seven are admin-only in the baseline. Non-admin users and services must
receive explicit Schedule policies; old broad Agent/Workflow-parent grants
do not carry forward as implicit schedule grants. Project-group policies can
still use Project ancestry to scope their explicit Schedule permissions.

Review Schedule RBAC with least privilege: cluster-wide CR access remains
read/watch, with Schedule definition/status writes only in the existing
per-org config Role. An earlier Task 3 implementation accidentally widened
write verbs for all CR kinds globally; the integrated release restores that
boundary rather than carrying the broad grant into deployment.

Release order:

1. Land the reviewed Daimyo release and pass the required CI image pipeline;
   resolve the immutable server digest for the actual merged SHA. Bring the
   ordinary chart checkout to that release without overwriting other work.
2. Take an approved completed PostgreSQL backup before migration. Apply the new
   Schedule CRD and wait for `Established` before starting the new server.
   Helm upgrades do not install or update CRDs from `crds/`.
3. Run the isolated released-image gate, preserving pre-existing shared CRDs.
   Then inspect and apply the saved IaC plan for the intended server digest,
   Schedule RBAC and CRD dependency only. Keep sidecar/harness pins unchanged
   unless independently required. The pre-upgrade hook applies migration 0049.
4. Wait for rollout completion and verify every serving replica uses the
   released digest. Do not create standalone Schedule CRs (API or GitOps)
   while any old server remains: its owner replacement/deletion is not
   source-aware and can remove resource rows.
5. Smoke against a verified harmless existing operation: create, list
   convergence, manual and automatic fire with static input and signed trigger,
   pause/resume, delete, and list removal. Remove the throwaway Schedule. Do not
   create or edit a production Agent just for the smoke.

Once standalone resources exist, an older server is not a valid blind Helm
rollback, even though it can read the additive schema. Prefer roll-forward
recovery. Only consider downgrade after an approved recovery procedure has
disabled/deleted standalone CRs and confirmed their resource rows cannot fire
or be lost; pausing alone does not protect definitions from old reconciliation.
Do not mix old and new servers with enabled standalone resources.

### Pending Task 9 IaC delivery

The following is the intended Task 9 resource/dependency from
`docs/plans/2026-10-25-standalone-schedules.md`, not a claim of a deployed or
implemented aether change. Task 9 release, IaC, production reads and smoke
remain pending; this documentation change does not inspect or modify aether.

The intended resource address is
`module.home.module.kubernetes.kubectl_manifest.daimyo_schedule_crd`:

```hcl
resource "kubectl_manifest" "daimyo_schedule_crd" {
  depends_on = [terraform_data.daimyo_chart_present]
  yaml_body = file("${local.daimyo_chart_path}/crds/daimyo-schedules.yaml")
  server_side_apply = true
}
```

Add `kubectl_manifest.daimyo_schedule_crd` to `helm_release.daimyo.depends_on`
and pin `local.daimyo_server_tag` to the CI-published digest, recording the
release SHA and migration 0049 in the release comment. Keep the separately
managed Agent CRD resource. Deployment must go through
`module.home.module.kubernetes.helm_release.daimyo`, not a direct Helm upgrade
or imperative production CRD apply. Target-plan/apply the CRD first, then the
release, and stop for unrelated or destructive changes. Production mutations,
including the one-off backup, require the approved release procedure. The
plan's intended Task 9 work is not satisfied by documenting this block.


## Workload identity (0045)

Migration `0045_workload_identity.sql` is a contract migration: it renames
columns and changes workload identity semantics, rather than using an
expand/contract rollout. Ship this release as a downtime upgrade: scale the
server to zero before the migration hook runs, then start only the new server
version. Do not run old and new servers concurrently against the migrated schema.
Cycle pre-upgrade session pods during the downtime window so they restart with
newly minted `session:` credentials before admitting work; their old `task:`
credentials do not identify sessions after cutover.

The migration classifies existing workload rows, rewrites authorization-bearing
session principals, and preserves legacy Deskplane cleanup claims as task
identities so releases use the original minted subject. Audit and memory author
history are not rewritten.

## Images

CI pushes every deployable image tagged with the full commit SHA
(`<registry>/<name>:<sha>`), and tags images a pipeline did not rebuild with
that same SHA (`tag-unchanged` in `.gitlab/ci/images.yml`), so one SHA names a
consistent set. Deploy by digest, not by tag. Resolve each digest from the
GitLab registry API, the way `scripts/e2e-aether.sh` does:

```sh
repo_id=$(GITLAB_HOST=gitlab.home.shdr.ch glab api \
  "projects/so%2Fdaimyo/registry/repositories?per_page=100" \
  | python3 -c 'import json,sys; print(next(r["id"] for r in json.load(sys.stdin) if r["name"] == "daimyo-server"))')
GITLAB_HOST=gitlab.home.shdr.ch glab api \
  "projects/so%2Fdaimyo/registry/repositories/${repo_id}/tags/<sha>" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["digest"])'
```

`skopeo inspect --format '{{.Digest}}' docker://<registry>/<name>:<sha>` gives the
same answer where skopeo is installed. Set the chart values to
`repository@sha256:…` (`image.tag`, `sidecarImage.tag`, and
`config.harness.images.*`, which the chart already renders as digests). A tag
can move; a digest cannot. Not every SHA has every image tagged: deploy a SHA
that CI tagged for all the images you need.

### Opt-in branch images for the isolated gate

A normal feature-branch push does not start an image pipeline. For pre-merge
validation, manually start a web/API pipeline with `DAIMYO_BRANCH_IMAGES=1`.
This generic opt-in publishes only the server and CLI images under immutable
full-commit-SHA tags; it does not publish `main`/`latest` tags or deploy anything.
For the standalone-schedules branch, use a normal push (never force-push):

```sh
git push origin HEAD:standalone-schedules
GITLAB_HOST=gitlab.home.shdr.ch glab ci run --repo https://gitlab.home.shdr.ch/so/daimyo -b standalone-schedules --variables DAIMYO_BRANCH_IMAGES:1
GITLAB_HOST=gitlab.home.shdr.ch glab ci status --repo https://gitlab.home.shdr.ch/so/daimyo --branch standalone-schedules
GATE_SHA=$(git rev-parse HEAD)
```

Specify the full HTTPS repository explicitly: this checkout's SSH remote may
use `ssh.gitlab.home.shdr.ch`, which does not match the API host selected by
`GITLAB_HOST`. The equivalent API invocation avoids remote-host inference:

```sh
printf '%s\n' '{"ref":"standalone-schedules","variables":[{"key":"DAIMYO_BRANCH_IMAGES","value":"1"}]}' |
  GITLAB_HOST=gitlab.home.shdr.ch glab api --method POST projects/so%2Fdaimyo/pipeline \
    --header 'Content-Type: application/json' --input -
```

Use either creation command, not both; replace the branch/ref together for
other feature branches. Keep the returned pipeline ID/URL to track that exact
run rather than whichever pipeline happens to be newest on the branch.

Before running the gate, wait for `build:daimyo-server` to publish both the
server and CLI images and verify the pipeline SHA equals `GATE_SHA`. Resolve both
`daimyo-server` and `daimyoctl` registry tags for that exact full SHA using the
registry API pattern above. Do not substitute a prior successful pipeline,
short SHA, mutable branch tag, or fallback server/CLI image.

From the matching checkout, with the isolated gate's normal cluster/tooling
prerequisites satisfied, run:

```sh
scripts/e2e-aether.sh --tag "$GATE_SHA" --m3 --m8
```

The gate's image-specific fallback to older sidecar/echo images is acceptable
when those components are unchanged: branch-image pipelines intentionally do
not rebuild them. Record the resolved digests alongside the exact server/CLI
SHA and gate output. This disposable-install validation does not authorize a
production deployment or satisfy the pending Task 9 release procedure.

### Standalone pre-release validation record (2026-10-25)

The isolated M1 + nested/standalone M8 lifecycle passed against server and CLI
images published for `906867854d3f259e6e1a8d4154cd6d27ef46ed53` by branch
pipeline `8233`. This is pre-release evidence, not a production release:
the server digest was
`sha256:8d71b8af175972bd69aee1b67eeedf54a4551df7332876960f78d0cae7e64b51`.
The subsequent SDK-fixture and gate-only corrections do not change server or
CLI sources. Full remote Rust workspace tests passed (1,730 tests, no failures
or ignored tests), as did workspace build, Clippy with warnings denied, and
format checking. Remote TypeScript SDK verification passed all 204 tests and
`tsc --noEmit` after matching the already-fixed upstream sandbox fixture.

Recorded deviations and reasons:

- The operator approved omitting unrelated M3 sandbox regression coverage:
  `sandbox-shell` had neither the requested SHA nor a `main` image. No sandbox
  image publication or broader CI opt-in was introduced for unchanged code.
- A private flattened kubeconfig snapshot isolated the gate from a transient
  missing-context error in shared credentials; no cluster context was changed.
- The gate omits an absent first-page cursor rather than sending an invalid
  empty opaque cursor. Four cluster-free pagination regression cases cover it.
- Manual-run cadence is compared immediately around admission, away from a
  minute boundary. Paused clocks intentionally consume slots, so comparing
  against the pre-75-second pause baseline incorrectly attributed that normal
  clock advance to manual admission.
- The generic opt-in branch-image pipeline allows immutable pre-merge server
  and CLI validation without publishing mutable release tags or doing Task 9.

The successful disposable install was `6bfae776` / Org `e2e6bfae`. All four
standalone tasks completed with unique nominal/manual keys and verified ES256
signed schedule triggers; collision, authoring denial, target recovery,
GitOps read-only ownership, deletion and missed-delete relist checks passed.
Its namespaces, Org, cluster role/binding and deploy token `133` were removed;
pre-existing shared CRDs were retained. Task 9 remains explicitly pending.


### Deskplane terminal cleanup

Deploy a Deskplane API version supporting authenticated `POST /api/sessions/release`
and restricting `purpose: deskplane-release` JWTs to that endpoint before enabling
task cleanup. Set Helm `config.deskplaneReleaseUrl` (top-level
TOML `deskplaneReleaseUrl`) to the canonical API endpoint; the MCP service does
not serve this endpoint. On aether derive it from the configured Deskplane host,
currently `https://desktop.home.shdr.ch/api/sessions/release`, rather than the
MCP grant URL. HTTP/MCP task-token grants with audience `deskplane` require this
setting. Static shared-secret grants do not opt into task-owner cleanup.

Apply migration `0043_deskplane_cleanup.sql` through the normal migration job.
It stores identity claims and the target only, not bearer credentials, with
engine-only permissions and org RLS. Existing running tasks minted before the
migration have no cleanup identity row: Deskplane idle leases cover those tasks;
newly minted grants use a dedicated 30-second cleanup worker that releases only
after backend teardown and the cleared backend handle; terminal completion itself
never claims cleanup or calls the release endpoint.
Neither release errors nor provisional model-spend settlement block grant
revocation or pod deletion. Terminal tasks retain identity rows until their
backend handle is cleared; closed sessions require both pod handles cleared.
Renewals upsert one identity per task/endpoint. Durable next-attempt claims
avoid overlapping workers; 16 workers, 12-second task limits and a 20-second tick
budget bound outage impact. The due scan, claim, completion and defer statements use a separate lazy
four-connection engine-role cleanup pool, so release work never consumes
lease/engine-pool capacity; disabled cleanup opens no connection. The release
token has a two-minute expiry and a release-only purpose. HTTPS is required
except for loopback test endpoints. With healthy bounded database latency, one
healthy worker and a backlog served in the next eligible pass, the first success
completes within 62 seconds after backend handles clear (one in-progress tick
budget, one interval and one attempt); one recoverable failure plus its retry
completes within 114 seconds. The guarantee is at most 120 seconds after backend
handles clear (teardown is done), not an unconditional terminal-to-release bound.
Hung teardown falls back to Deskplane idle leases, bounded at 15 minutes.
Outages or oversized backlogs also fall back to idle leases.

Closed-session pod release now retains a durable retiring handle during workspace
save and backend finish, including failures; existing retiring-pod recovery retries
it after a crash. Cleanup becomes eligible only after the finished handle clears.
Generation-checked deletes cannot erase an identity from a newer concurrent mint.
Retiring-pod recovery excludes recently updated closed sessions for the configured
snapshot timeout plus the existing 60-second orphan-reaper margin. This protects
API-close snapshots even after a hot supervisor's lease expires; successful close
still clears its handle immediately, without waiting for this crash-only grace.

Failed releases back off from 30 seconds to five minutes. Non-retryable 4xx
responses (except 408/429) park after three attempts; transient failures park
after 24. Parked rows remain durable, with `next_attempt_at = 'infinity'`, and
an error is logged; Deskplane idle leases remain the safety backstop. After
repairing endpoint/auth configuration, an operator may re-arm affected rows with
`UPDATE deskplane_cleanup SET attempts = 0, next_attempt_at = now() WHERE workload_kind = '<task-or-session>' AND workload_id = '<workload-id>'`.
Use the row's workload kind, not the kind in its saved claims: migrated session
rows deliberately retain task claims for the original Deskplane subject.
Retries use the currently configured validated release URL, so correcting the
canonical endpoint also fixes previously minted retry identities.

Run the normal GitLab pipeline (`build:daimyo-server` plus the chart build),
then update the deployed server image digest and chart revision together with
the release URL. This change needs no sidecar or harness rebuild. Pin the
Deskplane API build carrying the endpoint too. The broker regression suite
requires the migrated dev PostgreSQL stack (`DAIMYO_TEST_DATABASE_URL`); run
`cargo test -p daimyo-broker`, `cargo test -p daimyo-identity`,
`cargo test -p daimyo-engine`, and the server configuration/chart tests before
rollout. Cleanup aims for less than two minutes under healthy dependencies;
retry rows survive process/pod failure, while Deskplane idle expiry handles
prolonged dependency outages.

## Agent pod priority

Task, session and script-runner pods take `priorityClassName` from
`config.launcher.priorityClass` (empty by default, which omits the field).
Without it they get the cluster default and higher-priority batch work can
preempt them. On aether set `config.launcher.priorityClass` to `aether-app`.
The class must already exist; creating a pod with the name needs no extra
RBAC.

## Work discovery and polling

The server announces latency-sensitive work with transactional wake hints.
Table triggers mark `w:tasks`, `w:sessions`, `w:workflows`, `w:timers`,
`w:outbox`, `w:schedules` and `w:triggers`, and log appends mark `s:<session>`
and `t:<task>`, on the writing connection (`daimyo_mark_wake`, migration
0058). A rollback drops the mark with the work. When the connection returns
to its pool the server takes the committed marks and publishes them in one
core NATS message on `daimyo.wake.<hash of host, port and database>` (default
account). One process-wide subscription per logical database fans them out;
the production single-database deployment shares one subscription per
replica, while concurrent test databases remain isolated. Loops do not open
their own subscriptions. A wake is a hint to re-read authoritative rows, not a
claim or a delivery guarantee. Claims, lease ownership, advisory locks and
transactional idempotency remain unchanged.

Wakes no longer use PostgreSQL `NOTIFY`: a transaction that queued one took a
database-wide lock at commit and held it through its WAL flush, so notifying
commits queued behind each other's fsync (2026-11-01, multi-second COMMITs and
engine pool timeouts on Ceph RBD). During the rollout from a `NOTIFY` release,
replicas still on the old image stop receiving wakes once migration 0058 runs
and fall back to the backstop until they are replaced.

Set Helm `config.polling.backstopMs` to a positive integer number of milliseconds
(default `5000`). The chart renders:

```toml
[polling]
backstopMs = 5000
```

The server deserializes this as a nonzero unsigned 64-bit value; zero is invalid.
The shared duration bounds fallback discovery when a wake is lost (the NATS
subscription reconnecting, or a connection closed instead of returned to its
pool). It is not an intentional delay after every wake: ready work wakes its
loop immediately, and batches with more work continue without sleeping. These
are idle-wait bounds, not completion-time promises under load or during
database or NATS outages. Raising the backstop reduces idle scans but
increases missed-wake recovery latency.

| Loop | Wake source and timing |
|---|---|
| Task admission/claim | `w:tasks`; fallback at the backstop (5 s by default). |
| Task adoption | `w:tasks` plus a lease-expiry scan; wait is the minimum of backstop, adoption interval (default 1 s), and half the lease TTL. |
| Session hot/retiring claims | `w:sessions`, local supervisor completion, or the minimum of backstop and half the lease TTL; default 5 s. Claim exclusion remains in force until the old supervisor joins. |
| Board maintenance and swarm expiry | Run at startup, then wait the shorter of the backstop and half the lease TTL between sweeps (5 s by default). Session notifications can start work during a sweep. |
| Idle session supervision | `w:sessions` for turns, close and eviction requests; fallback bounded by backstop, session lifetime and idle-TTL deadlines. Active lease and backend-health supervision remain independent. |
| Workflow advance | `w:workflows`; fallback at backstop or the next advance-lease expiry, whichever is earlier. |
| Workflow timers | `w:timers`; earliest due timer or backstop, whichever is earlier. |
| Schedule firing | `w:schedules`; earliest `next_fire_at` or backstop, whichever is earlier. |
| Outbox publish | `w:outbox`; earliest retry/due row or backstop, whichever is earlier. Publish failures retain their existing per-row retry policy. |
| Trigger consumers | NATS rounds retain their 500 ms cadence. Cached `orgs::list` inventory refreshes on `w:triggers` from org INSERT/UPDATE/DELETE or the shared backstop (default 5 s), rather than querying the database every round. |
| Durable SSE replay | Log wakes on the same subscription; separate 30 s fallback re-read, not `polling.backstopMs`. |
| Attestation gate | `g:<org>/<agent>` from the attestation route's recheck; the controller refreshes that agent at once, else at its 300 s recheck interval. |

The engine defaults are a 30 s lease TTL and renewal every 10 s
(`crates/daimyo-engine/src/config.rs`). Time passing emits no notification: a
crashed owner's lease can expire without a database write. Lease-sensitive scans
therefore never wait longer than half the TTL, even if the configured backstop
is much larger. Task adoption also retains its shorter 1 s default interval;
session claim discovery defaults to 5 s. Expiry must occur before another owner
may adopt; the scan bound is additional discovery latency after expiry, not a
replacement for the TTL. Workflow advance leases are also 30 s; their earliest
expiry is included in the next wake deadline.

With default settings, dead-replica task takeover is discovered within 1 s
after lease expiry, and session takeover within 5 s: at most 31 s and 35 s
respectively after the last successful renewal of a 30 s lease. These bounds
exclude database outages and the time spent processing a scan.

### Idle transaction measurement

A 60 s comparison against the dev cluster PostgreSQL database used one server
with API, engine and outbox roles, a fake launcher, no workload, and the
controller disabled. Both versions used the same isolated database and
configuration. After a 5 s settling period, `pg_stat_database.xact_commit`
was sampled from the separate `postgres` database so probe transactions were
not counted:

| Version | Start | End | Commits / 60 s | Transactions / s |
|---|---:|---:|---:|---:|
| Baseline `1fd79374` | 836 | 2953 | 2117 | 35.28 |
| Push-wake loops | 13032 | 13287 | 255 | 4.25 |

This is an 88.0% reduction (8.30 times fewer transactions) for one idle replica.
The probe query was `SELECT xact_commit FROM pg_stat_database WHERE datname =
'wakeloops_measure'`. These are local dev-cluster observations, not a production
load benchmark.

### Maintenance remains periodic

These slower recovery and housekeeping passes are intentionally unchanged by
the push-wake path. They handle elapsed time, missed hooks and external state
(pods, grants and object storage), not only transactions that could emit a work
notification. Making them notification-only would lose cleanup after a crash or
an external change.

| Maintenance loop | Existing cadence |
|---|---|
| Workflow terminal-step reconciliation | 10 s; repairs terminal hooks missed during failure. Normal terminal hooks wake workflow advance immediately without a global scan per task transition. |
| Tool-approval expiry/cancellation sweep | 30 s under `LockKey::ToolApprovals`. |
| Sandbox expiry, stale-create, orphan and lost-pod reaping | 15 s under `LockKey::SandboxReaper`. |
| Memory search indexing | 30 s by default (`config.memory.indexIntervalSecs`); bounded batches of documents whose index lags. |
| Broker grants/terminal-resource sweep and expired files | 5 minutes under `LockKey::Sweeps`. |
| Provisional ledger reconciliation and orphan task-object reaping | 5 minutes; provisional rows must be older than 5 minutes. |
| Audit export | Daily at 00:15 UTC for the previous UTC day. `config.auditExport.reconcileFrom` also turns on recovery of earlier days. |

Active task/session heartbeats, pod readiness and health checks, and memory-mount
syncs likewise retain their own lifecycle clocks. `polling.backstopMs` is not a
global replacement for supervision, maintenance, or SSE timing.

## Per-agent coding toolchains

`build:harness-omp-dev` publishes `so/daimyo/daimyo-harness-omp-dev` in the
project registry with the same commit SHA, `main`, and release tags as the
other harnesses. It layers on the omp image built by that same pipeline and
adds Node 24 with npm/npx, Python 3, build-essential, pkg-config, OpenSSL
headers, and minimal Rust stable plus 1.97 (both with rustfmt and clippy).
The omp command, workspace, and uid/gid 65534 are unchanged. Rust toolchains
are readable under `/opt/rustup`; writable Cargo caches live at
`/workspace/.cargo`, so read-only task root filesystems remain supported.
The image build smoke-checks tool versions as the harness user.

Use the existing Agent CR `spec.harness.image` override, not a new harness
kind or a replacement of the server's default omp image. In aether the dev
Agent's manifest must set:

```hcl
harness = {
  kind  = "omp"
  image = local.daimyo_harness_omp_dev_image
  # Keep the dev model, prompt, tools, and maxTurns here too.
}
```

Set `local.daimyo_harness_omp_dev_image` to the published
`<registry>/so/daimyo/daimyo-harness-omp-dev@sha256:<digest>` reference. Keep
`config.harness.images.omp = local.daimyo_harness_omp_image` unchanged so
other omp agents retain the smaller image. Only digest-pinned references
are accepted; tags fail compilation with `ImageNotDigest`.

A custom `harness.image` requires a passing, unrevoked attestation for its
digest and contract (`v1`) in the target org (`personal` for dev). Until
that exists the revision is `Ready=False` with `AttestationMissing`; the
built-in server-image exemption does not apply. Run the
[conformance kit](conformance-kit.md) for this digest with the dev Agent
manifest and `--attest --org personal` before expecting tasks to run.
No new server image allowlist is required: the existing custom-image
attestation gate applies. The pre-pull DaemonSet below pulls server defaults
only; list the override in `prepull.images` (for example
`prepull.images = { "omp-dev" = local.daimyo_harness_omp_dev_image }`), or
dev's first pod on each node pulls the ~1 GB image during its cold start.

## Image pre-pull

The first agent pod on a node otherwise pays the whole image pull during a
user-facing cold start (the 444 MB omp harness took 29.6 s). With
`prepull.enabled` (the default) the chart runs a DaemonSet,
`<release>-daimyo-prepull`, that pulls the sidecar image, every image in
`config.harness.images` and every image in `prepull.images` onto each node,
then idles. One initContainer per
image runs a static `sleep` copied out of `prepull.pause` (`busybox:1.37-musl`)
into an emptyDir, because the sidecar image is distroless — no shell, and its
entrypoint serves the proxy — and a harness image has no binary the chart can
rely on. The binary must be static: the glibc `busybox:1.37` is dynamically
linked and fails in the sidecar (`GLIBC_2.38 not found`); a `-musl` or
`-uclibc` tag is. A pause container holds the pod so the layers stay cached.

It pulls exactly the references the task pods use: `config.launcher.sidecarImage`
when set, otherwise `sidecarImage.*`, plus each `config.harness.images` entry
and each `prepull.images` entry (named `image-<name>`; use it for per-agent
`harness.image` overrides, which the server's harness map does not list).
Pull credentials come from `config.launcher.imagePullSecrets` (the task pods'
secrets, a list of Secret names), not from the server's `imagePullSecrets`.
Those Secrets must exist in the release namespace and be readable by the
kubelet on the nodes the DaemonSet lands on; the chart does not create them.
Task pods set no node selector and no tolerations, so the DaemonSet does
neither unless `prepull.nodeSelector` / `prepull.tolerations` narrow it to the
nodes agents actually run on.

A deploy that pins a new digest changes the pod template, and the DaemonSet
rolls and pulls the new images. `prepull.enabled: false` renders nothing.

## CRDs

The CRDs in `deploy/helm/daimyo/crds/` are installed by Helm on the first
`helm install` unless that is run with `--skip-crds`. Clusters that manage the
daimyo CRDs separately (aether, prod) must pass `--skip-crds`: otherwise the
install fails with a field-ownership conflict against the existing CRDs
(`conflict with "kubectl-client-side-apply"`).

Helm never upgrades `crds/`. When a release changes a CRD, apply it before the
upgrade, server-side, so field ownership stays with the apiserver:

```sh
kubectl apply --server-side --force-conflicts=false \
  -f deploy/helm/daimyo/crds/
```

CRDs only grow in `v1alpha1` (spec §18.4); a release never renames or removes a
field the previous version still serves.

## Fresh install

```sh
helm install daimyo deploy/helm/daimyo -n daimyo-system -f <env values> \
  --skip-crds --timeout 15m
```

Before it, the Secrets the chart reads must exist (see `values.yaml`,
`secrets.*` and `secretFiles.*`): the owner password (`secrets.postgres`
without CNPG), the S3 credentials (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`), the LiteLLM admin key, and the OpenBao token when
`openbao.auth` is `token`.

With `cnpg.enabled`, the chart creates the `daimyo_api` and `daimyo_engine`
role Secrets (`secrets.postgresApi` / `postgresEngine`, basic-auth, generated
password). It does not create the superuser Secret (`secrets.postgres`), and a
fresh cluster came up healthy without it. A cluster that enforces a storage
class (aether's Kyverno policy does) must set `cnpg.storageClass`; the default
`null` is rejected there.

On install there is no pre-upgrade hook, because there is no database for it
to run against yet. The **server Deployment** migrates instead: with
`migrate.enabled` its pods run `serve --migrate` after an init container that
waits up to 5 minutes for the database to accept connections. On a fresh CNPG
install the `<cluster>-rw` Service exists only once the Cluster has bootstrapped
(a minute or two), so the wait covers that gap. sqlx takes a Postgres advisory
lock for the migration run, so replicas that start together apply the
migrations one at a time. A failed migration crash-loops the server pods;
`kubectl logs deploy/<release>-daimyo-server` shows the error.

Migration 0067 needs the `vector` extension (see "Embeddings as pgvector"
above). With `cnpg.enabled` the chart's `Database` object has the operator
create it; a server pod that reaches 0067 before the operator has done so
fails there and restarts until it exists.

## The upgrade

```sh
helm upgrade daimyo deploy/helm/daimyo -n daimyo-system -f <env values> \
  --rollback-on-failure --timeout 10m
```

`--rollback-on-failure` rolls the release back if anything in it fails. On
upgrades the chart's migrate hook runs first:

- it is a `pre-upgrade` Job (`<fullname>-migrate`; `daimyo-migrate` in prod)
  using the new server image, the rendered `daimyo.toml` and the database
  Secrets, invoked as `serve --roles none --migrate`;
- with every role off the process applies pending migrations and exits, so the
  Job mounts no NATS credentials, no OpenBao token and no ServiceAccount
  token;
- `wait-for-db` probes the database for up to 5 minutes first;
- it makes one attempt (`backoffLimit: 0`): a failed migration is not retried
  blindly, because a retry repeats the same failure and hides the first error;
- on success it is deleted (`hook-succeeded`). On failure the upgrade fails
  before any server pod is touched, and `--rollback-on-failure` restores the
  previous release onto the old pods.

When the hook fails, read its log. Helm's message ends with
`Job Failed` and does not carry the SQL error:

```sh
kubectl -n daimyo-system logs job/daimyo-migrate --all-containers
```

The failed Job and its pod stay until `migrate.ttlSecondsAfterFinished` (one
day by default) or the next upgrade, so there is time to read them. Fix the
cause and upgrade again; the hook applies only the migrations not yet recorded.

Once the hook succeeds the server pods roll. Then smoke-check the release:

1. **Ready.** `kubectl rollout status deploy/<release>-daimyo-server` and
   `GET /readyz` on the API Service return success (`/readyz` checks only
   Postgres).
2. **JWKS per org.** `GET /orgs/<org>/jwks.json` returns a key set for every
   org the release serves.
3. **An echo task.** `POST /v1/orgs/<org>/projects/<project>/agents/echo/operations/say/tasks`
   with a small input completes and its result comes back.
4. **MCP.** `POST /mcp` with `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{…}}`
   answers the initialize handshake.

## NATS changes that cannot roll

Account configuration and JetStream settings must be identical on every node
of the cluster at once. The 2026-10-10 rollout showed why: switching the nodes
one at a time put old and new config in the same cluster, the cluster split,
and the streams created under the old `$G` account could not be loaded once
accounts existed. The recovery was to restart all three nodes together after
wiping the old JetStream state.

For such a change the StatefulSet must be parked **before** the pod template
changes, or the new config rolls pod by pod. In this order:

```sh
# 1. Park: OnDelete, so the upgrade does not roll the pods.
kubectl --context <context> -n daimyo-system patch statefulset daimyo-nats \
  --type merge \
  -p '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}'

# 2. Upgrade without --wait. Observed (campaign 2 S3-05): with the StatefulSet
#    parked, `helm upgrade --wait` returned `deployed` about 7 s after it started,
#    and no NATS pod was replaced. Helm's wait does not hold the parked rollout.
#    Check `helm status daimyo -n daimyo-system` reports `deployed` before step 3.
helm upgrade daimyo deploy/helm/daimyo -n daimyo-system -f <env values>

# 3. Restart as a unit. --wait-helm blocks until helm reports the release
#    deployed, then deletes every NATS pod at once.
scripts/nats-coordinated-restart.sh --wait-helm <context> daimyo-system daimyo
```

Step 3 deletes every NATS pod together, waits until each pod has been replaced by
a Ready pod and its monitoring `/healthz` reports ok, and restores `RollingUpdate`
(partition 0). The script
also sets OnDelete itself, so running it without step 1 still parks the
StatefulSet, but only after an unparked rollout may already have replaced some
pods.

Helm's `deployed` after step 2 means the chart is applied, not that NATS runs the
new config: the pods keep the old config until step 3 deletes them. The script's
gate checks each replacement pod (new UID, Ready, then `/healthz`), so a successful
step 3 is the signal to look for.

When the new account model cannot load the JetStream state written by the old
one — the `$G` case — wipe that state as part of the restart:

```sh
scripts/nats-coordinated-restart.sh --wipe-jetstream <context> daimyo-system daimyo
```

This deletes `/data/jetstream` on every pod before the restart, which destroys
every stream and consumer. The server recreates its streams on startup; events
that were still in the streams are gone. The script asks for the release name
as confirmation unless `--yes` is passed. Do not use it for an ordinary
upgrade: JetStream state survives a plain coordinated restart.

## Rollback

Migrations are forward-only (`sqlx migrate` has no down migrations), and an old
server cannot serve a schema it does not know. `0013_idempotency_scope` is the
example: it adds `principal` and `request_hash` to `idempotency_keys` and
rebuilds the primary key, so a server from before 0013 fails as soon as it
reads that table. Rolling the deployment back to an older image after a
migration has run is therefore not a rollback — the pods crash.

What does work:

- **before the migrate hook succeeds**, `--rollback-on-failure` restores the
  previous release and the old pods were never stopped;
- **after it succeeds**, roll forward. Fix the new version and upgrade again;
  the hook only applies migrations that are not yet recorded, so re-running it
  is safe.

Keep the previous version's schema tolerance in mind when writing migrations
(spec §18.4: expand, then contract in a later release), so a release can run
briefly with both versions up during the rolling restart.
