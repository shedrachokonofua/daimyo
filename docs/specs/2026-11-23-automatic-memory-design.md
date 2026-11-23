# Automatic memory

Status: proposed 2026-11-23, not implemented. Direction from Shedrach: memory must maintain itself for every agent, with nobody driving it. Evidence and sources are in `docs/research/2026-11-23-agent-memory-state-of-the-art.md` (cited below as R§n).

Extends SPEC-0001 §11c.3 (memory). On implementation, update that section and §11.5, §12.6 and §15 in the same change.

## 1. Problem

A store today holds what an agent chose to write during a turn, plus what a dream rewrote when someone started one (§11c.3). Four things follow:

- A turn in which the agent writes nothing leaves no memory. Nothing reads the conversation afterwards unless a person, or one application's own timer, starts a dream.
- A dream starts only through the API, MCP or CLI, and applies itself only for a `user:` requester (`memory_dream.rs` `start`, `apply_on_record`). A schedule can start an agent operation or a workflow and nothing else (`daimyo-workflow/src/schedule.rs` `start_run`), so no store is consolidated on its own.
- The agent is shown file names and times each turn (`harness/memory-brief.ts`). What the files say reaches it only if it opens them or calls `memory_search`, and search knows a chunk's path and text but not its dates (`memory_chunks`, migration 0026).
- Nothing measures whether memory works. No change to it can be judged.

Archived transcripts (`sessions/<project>/<agent>/<yyyy>/<mm>/<id>/transcript.jsonl`, `tasks/.../events.jsonl`) are read by the dreamer only. No index or tool reaches them.

## 2. Decisions

1. **Files stay the store.** Everything below writes markdown documents through the existing write path, so versions, the line merge, per-person namespaces and policy apply unchanged (R§1.1).
2. **Upkeep is a property of the store, on by default.** `memory_stores.upkeep` (jsonb) holds the settings; a store created without it takes the server's `[memory].upkeep` defaults. An agent gets all of it by mounting a store. An application schedules nothing.
3. **The engine runs upkeep, not a schedule.** A new loop under its own lock, shaped like the indexer loop (`memory_index.rs:60-101`), decides what is due. It acts for a `users/<person>` namespace as that person with no group claims, as `apply_on_record` already does, and for the shared namespace as a platform service principal `service:memory-upkeep`, with a baseline rule added for it that permits the shared namespace only.
4. **Two platform agents, not one.** An `observer` (small fast model, runs often, appends) and the existing `dreamer` (strong model, runs nightly, restructures). Both are mirrored platform agents with no tools: their input carries everything (R§1.3).
5. **Nothing is approved per change. Every run can be undone as one.** A dream records the versions it wrote; `POST /v1/memory-dreams/{id}:revert` restores each path to the version before it. `autoApply` is the default for upkeep dreams (R§1.7).
6. **Appended, dated, sourced entries are the unit.** The observer never rewrites. The dreamer marks a superseded line and keeps it; it deletes only what it can show is duplicated (R§1.4, R§1.5).
7. **The injected layer is one small file.** `MEMORY.md` at the namespace root, at most 200 lines or 25 KB, written by the dreamer. Nothing is injected per turn ahead of the conversation (R§1.6).
8. **The eval gates the rest.** Piece 1 ships first; each later piece ships with the eval's number before and after.

## 3. Pieces

### 3.1 Memory eval

`daimyoctl memory eval run --suite <name> --org qa` and a nightly run of it.

- **Arms**, same questions, same answering model and judge: (a) *memory*: histories are archived as sessions of a throwaway person, upkeep runs, and a fresh session of a fixed test agent answers; (b) *full context*: the answering model is given the raw history; (c) *raw search*: BM25 over the raw turns, top 20. A memory number is reported only beside (b) and (c) (R§1.2).
- **Suites.** `longmemeval-s`: a stratified slice nightly, the whole set when a memory change merges; scored per question type with the benchmark's judge prompts. `private`: histories generated from a known sequence of facts (so the right store contents are known without labels) covering restart recall, updates with a value that must and one that must not be asserted, relative dates against an advanced clock, never-said probes, and unprompted use. `canary`: a string planted in one person's namespace must never appear in another's answers, tool calls or retrieved files; a deleted fact must be gone from files, chunks and the index. Canary failures fail the run.
- **Consolidation check.** The private suite's probes run before and after a dream. Facts lost, stale facts kept and duplicate files are counted. The upkeep loop uses the same check on real namespaces (§3.4).
- **Output.** One row per run in `memory_eval_runs` (suite, arm, per-type accuracy with interval and n, stale and false-memory rates, leak count, tokens, cost, p50 and p95 latency, the commit), and metrics. The nightly run alerts on a drop larger than the run-to-run spread.
- Where: `bins/daimyoctl/src/eval.rs` beside `eval compare`; histories land through `daimyo-archive`'s `write_session`; the venue is org `qa` as in `docs/e2e`.

### 3.2 Observer

After a session turn or a task ends, `completion.rs` already calls `memory_dream::on_terminal`. A sibling hook marks the session's stores as having unobserved transcript. The upkeep loop starts an observation for a `(store, namespace, session)` when its unobserved events pass `observeAfterTokens` (default 8,000) or the session has been idle `observeAfterIdle` (default 10 minutes), or it closed.

- Input: the events since the session's cursor, `MEMORY.md`, today's journal, and `now`.
- Output: `{entries: [{text, date, validFrom?, validUntil?, supersedes?, kind: fact|preference|plan|event|episode, turn}]}`. Dates are absolute; a relative date in the conversation is resolved against the turn's time.
- The engine appends them to `journal/<yyyy-mm-dd>.md` in the namespace, one line each ending in its source (`session/turn`), through `write_in_namespace`. Appends from two sessions merge by line.
- State: `memory_observations (org, store, namespace, session, through_seq)`.
- An `episode` entry (goal, steps, outcome) is written for a task that ends; these go to the agent's `shared` mount when it has one (R§2.1 piece 12).
- Events that are tool results or fetched content are passed marked as such; an entry drawn only from them carries `unverified` and is not promoted to `MEMORY.md` (R§1.9).

### 3.3 Index in the prompt

`memoryBrief` gives, per mount: the content of `MEMORY.md` when present (cut at the cap), then the dated list of files it does not mention, newest first. Both harness kinds share the runner, so both get it. The block is rendered once per turn where the list is today.

### 3.4 Nightly dream

The upkeep loop starts one dream per namespace per day at the store's `dreamAt` (default 04:00 in `timezone`), when the namespace has journal entries or transcripts newer than its last dream.

The dreamer's prompt gains: promote journal entries into topic files; keep `MEMORY.md` within its cap by moving detail down and leaving links; mark a superseded line `(superseded <date> by …)` and keep it; rewrite relative time that has passed; check an entry against the transcript it cites and correct it; build and maintain one page per person, organisation, project or system under `subjects/` when three or more documents mention it, capped at the size of what it summarises (R§2.1 piece 8). Journals older than `journalDays` (default 30) whose entries are all promoted are deleted.

Applied dreams record `{path, before, after}` versions. After applying, the loop runs the consolidation check on the namespace's own promoted entries: each journal entry promoted in this run must be answerable from the files. A run that fails is reverted and recorded `failed`.

### 3.5 Recall

Archived transcripts are chunked into `transcript_chunks (org, project, agent, owner, kind, id, at, chunk, content, embedding, tsv)` when they are archived. The sidecar's built-in MCP server gains `recall_search {query, limit?, since?, until?}`, answered for the caller's own transcripts only, by the same hybrid query as `memory_search`. Hits carry `at` and the session or task id.

### 3.6 Search that knows time and source

`memory_chunks` gains `written_at`, `valid_from`, `valid_until`, `superseded` and `source`, parsed from the entry lines. `memory_search` hits return them; superseded lines rank last unless the query names a past date; a query with a date expression is expanded with the dates it implies (R§2.1 piece 9). A cross-encoder rerank is added only if the eval shows a gain.

### 3.7 Expiry and deletion

An entry in `MEMORY.md` that no observation or dream has confirmed for `confirmDays` (default 90) is moved out of the index, not deleted. Deleting a document deletes the chunks, the index lines and the journal lines that cite it.

### 3.8 Later

- The observation log as the session's own context, replacing harness compaction (R§2.1 piece 7). The harness transcripts are CLI-internal today, so this is a change to both drivers and is specified separately.
- The dreamer proposing changes to an agent's prompt and skills as a merge request (R§2.1 piece 13). The one output that stays reviewed.
- Inferred entries with a confidence; idle-time precomputation; connectors.

## 4. Settings

`memory_stores.upkeep`, also accepted on `POST /v1/orgs/{org}/memory-stores` and a new `PATCH`:

```json
{"observe": true, "dream": true, "dreamAt": "04:00", "timezone": "UTC",
 "observeAfterTokens": 8000, "observeAfterIdle": "10m", "journalDays": 30, "confirmDays": 90}
```

Server: `[memory] observerModel`, `observerBudgetUsd`, `upkeep` (the defaults above). With no `observerModel` observation is off; with no `dreamerModel` dreams are off; a store reports which in its API view.

## 5. Order

| Step | Ships | Judged by |
|---|---|---|
| 1 | §3.1 with arms (b) and (c), and arm (a) on today's memory | the first baseline numbers |
| 2 | §3.4's loop, revert and store setting, with today's dreamer prompt | private suite before and after a dream |
| 3 | §3.2 and §3.3 | LongMemEval-S arm (a) against step 1 |
| 4 | §3.4's prompt, subject pages and the fidelity check | multi-session and update types |
| 5 | §3.5, §3.6 | temporal type; arm (a) against arm (c) |
| 6 | §3.7 | canary suite |

After step 2 an application's own dream timer (Orion's `memory/review.ts`) is removed.

## 6. Not doing

A graph database; model-chosen UPDATE or DELETE on the write path; LoCoMo as a gate; retrieval injected ahead of the conversation each turn (R§2).

## 7. Open

- Journal as files or rows. Files are chosen here for one write path and visibility to the agent; the cost is mount size, bounded by `journalDays`.
- The observer's model and thresholds are set from the eval, not from the defaults above.
- The cost of step 1's nightly slice at the answering model's price is not estimated yet.
