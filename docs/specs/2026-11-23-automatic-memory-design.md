# Automatic memory

Status: approved by Shedrach 2026-11-23, not implemented. Direction: memory must maintain itself for every agent, with nobody driving it, and take the advanced techniques the field has. Evidence and sources are in `docs/research/2026-11-23-agent-memory-state-of-the-art.md` (cited below as R§n).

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
4. **Two platform agents, not one.** An `observer` (small fast model, runs often, appends) and the existing `dreamer` (strong model, runs nightly, restructures). Both are mirrored platform agents. The dreamer reads its input from files with file tools and nothing else: a day of one person's conversations does not fit one prompt (SPEC-0001 §11c.3, changed 2026-11-23 after a 635 KB prompt was summarized and the dream answered nothing). The observer's input is one conversation's new turns and stays in its prompt (R§1.3).
5. **Nothing is approved per change. Every run can be undone as one.** A dream records the versions it wrote; `POST /v1/memory-dreams/{id}:revert` restores each path to the version before it. `autoApply` is the default for upkeep dreams (R§1.7).
6. **Appended, dated, sourced entries are the unit.** The observer never rewrites. The dreamer marks a superseded line and keeps it; it deletes only what it can show is duplicated (R§1.4, R§1.5).
7. **The injected layer is one small file.** `MEMORY.md` at the namespace root, at most 200 lines or 25 KB, written by the dreamer. Nothing is injected per turn ahead of the conversation (R§1.6).
8. **The eval gates the rest.** Piece 1 ships first; each later piece ships with the eval's number before and after.

## 3. Pieces

### 3.1 Memory eval

`python3 -m memory_eval run --suite <name> --arms <arms>` from `scripts/`, and a nightly run of it.

- **Arms**, same questions, same answering model and judge: (a) *memory*: histories are filed as past sessions of a throwaway person (`POST …/sessions:import`, SPEC-0001 §15.1), upkeep runs, and a fresh session of a fixed test agent answers; (b) *full context*: the answering model is given the raw history; (c) *raw search*: BM25 over the raw turns, top 20. A memory number is reported only beside (b) and (c) (R§1.2).
- **Suites.** `longmemeval-s`: a stratified slice nightly, the whole set when a memory change merges; scored per question type with the benchmark's judge prompts. `private`: histories generated from a known sequence of facts (so the right store contents are known without labels) covering restart recall, updates with a value that must and one that must not be asserted, relative dates against an advanced clock, never-said probes, and unprompted use. `canary`: a string planted in one person's namespace must never appear in another's answers, tool calls or retrieved files; a deleted fact must be gone from files, chunks and the index. Canary failures fail the run.
- **Consolidation check.** The private suite's probes run before and after a dream. Facts lost, stale facts kept and duplicate files are counted. The upkeep loop uses the same check on real namespaces (§3.4).
- **Output.** Per run: every probe's answer and verdict, and per arm and question type n, accuracy and its interval, stale and false-memory counts, leak count, tokens, and p50 and p95 latency. The nightly run ships these as metrics and alerts on a drop larger than the run-to-run spread.
- Where: `scripts/memory_eval` (Python, standard library only; `README.md` there), run as `python3 -m memory_eval`; the venue is org `qa` as in `docs/e2e`. Results are `results.json` and `summary.json` per run; the nightly run ships the summary as metrics.

### 3.2 Observer

As built (SPEC-0001 §11c.3, Upkeep): an observation is a run of the namespace recorded beside its dreams (`memory_dreams.kind = 'observation'`), so it is started, applied, reverted and retried by the code that does those for a dream, and it holds the namespace the way a dream does. The upkeep loop starts one for a namespace whose last conversation has been quiet for `observeAfterMinutes` (default 10) and ended after the last applied run of either kind started.

- Input: the index a dreamer gets (the documents, among them `MEMORY.md` and the journal, and the conversations' turns since the last applied run), as files, and `now`.
- Output: `{entries: [{text, date, kind: fact|preference|plan|event|decision|correction|result, about?: [name], conversation, unverified?}]}`. Dates are absolute; a relative date in the conversation is resolved against the turn's time. `about` names the people, organisations, projects or things the entry concerns, as the conversation spells them.
- The engine appends them to `journal/<yyyy-mm-dd>.md` in the namespace, one line each ending in its source, as the observation's one candidate write.
- State: none of its own. The cursor is the start of the last applied run, as for a dream.
- An entry drawn only from tool results or fetched content carries `unverified`; the dreamer keeps the word with the fact (R§1.9).

Differences from the first sketch, each for a reason: the trigger is quiet time only and not a token count, because a turn's archive is written when the turn ends and a long session is observed between its quiet spells anyway; the unit is the namespace and not the session, so two sessions that end together are noted in one run and never write the journal at once; `validFrom`, `validUntil` and `supersedes` wait for §3.6, which is what reads them; `episode` entries and the `shared` mount for them wait for §3.4's rules.

### 3.3 Index in the prompt

`memoryBrief` gives, per mount, the dated list of files as before and then the content of `MEMORY.md` when present (cut at the cap). Both harness kinds share the runner, so both get it. The list keeps every file, including those the index names, because the dates are what let an agent weigh a line against a newer conversation. The index is given when it is new to the conversation (first turn of a runner process, first turn after the file changed, and again after 30 turns), not on every turn: 25 KB per turn would fill a long conversation's context with copies of it (SPEC-0001 §11c.3).

The block opens with the contract for using it: a line of memory is a claim with a date; before acting on one that a mistake would make costly, open the file it comes from (and, once §3.5 exists, `recall_search` for the conversation) and check it; when it is wrong, correct the file in the same turn (R§2.1 piece 11). An entry the observer sees confirmed in a later conversation gets its `confirmed` date refreshed, which §3.7 reads.

### 3.4 Nightly dream

The upkeep loop starts one dream per namespace per day at the store's `dreamAt` (default 04:00 in `timezone`), when the namespace has journal entries or transcripts newer than its last dream.

The dreamer's prompt gains: promote journal entries into topic files; keep `MEMORY.md` within its cap by moving detail down and leaving links; mark a superseded line `(superseded <date> by …)` and keep it; rewrite relative time that has passed; check an entry against the transcript it cites and correct it. Journals older than `journalDays` (default 30) whose entries are all promoted are deleted.

It also builds two kinds of page, with no list or setting from anyone:

- **Subject pages** under `subjects/`: one per person, organisation, project or system that three or more documents mention, gathering what the notes and transcripts say about it with links back, capped at the size of what it summarises. The dreamer creates, merges and removes them itself (R§2.1 piece 8).
- **Rules** under `rules/`: from `episode` entries of the same kind of task, what works, each rule with how it was verified and the traps met. A rule that a later episode contradicts is marked superseded like any other line (R§2.1 piece 12).

Applied dreams record `{path, before, after}` versions. After applying, the loop runs the consolidation check on the namespace's own promoted entries: each journal entry promoted in this run must be answerable from the files. A run that fails is reverted and recorded `failed`.

### 3.5 Recall

As built (SPEC-0001 §11c.3, Recall): a finished turn is chunked into `transcript_chunks (org, project, agent, owner, kind, conversation, task, at, chunk, content, embedding, tsv)` by the loop that indexes memory documents. The sidecar's built-in MCP server gains `recall_search {query, limit?, since?, until?}`, answered for the caller's own conversations only, by a hybrid query like `memory_search`'s. Hits carry `at`, the agent and the session or task id.

Differences from the first sketch, each for a reason: the source is the turn's row (what was asked, what was answered), not the archive object, so nothing is fetched from the bucket and a turn is indexed within one indexer round of ending; tool calls and their results are not indexed, since what a tool printed is rarely what a person asks to be reminded of and is most of a transcript's bytes. Only agents that mount a memory store are indexed and searched, and a task searches the agents that share a store with its own: the same circle a dream reads, so an agent that was kept out of memory (a third-party model) is kept out of recall too. The text pass matches any of the question's words, because a question is not a list of required words, and ranks a passage by how rare the words it holds are; a cross-encoder then orders what the text and vector passes found (§5, Numbers, has what each of these was worth).

Three things the sketch did not have and recall could not ship without. A task's search is under the policy that guards the store (`memory::read` on its mount's namespace), so no agent reads conversations by a route no rule covers. A person can take passages out of recall (`POST /v1/recall:forget`, by conversation, by text, or everything), because once conversations are searchable, deleting a memory document no longer makes a fact unfindable; the eval's deletion canary deletes the document and forgets the passages. And a turn read while the embedder is down is given its vectors by a later round, since a turn, unlike a document, is never written again.

### 3.6 Search that knows time and source

`memory_chunks` gains `written_at`, `valid_from`, `valid_until`, `superseded`, `subjects` and `source`, parsed from the entry lines. Each journal and topic entry line is also indexed as its own chunk, so a fact is a search key beside the passage that holds it. `memory_search` hits return the new fields; superseded lines rank last unless the query names a past date; a query with a date expression is expanded with the dates it implies; a name in the query that matches a chunk's `subjects` adds to its rank beside BM25 and the vector score (R§2.1 piece 9). The fused list is reranked by a cross-encoder (`[memory] rerankModel`, a gateway alias) inside a token budget; the rerank stays on only if the eval shows a gain.

### 3.7 Expiry and deletion

An entry in `MEMORY.md` that no observation or dream has confirmed for `confirmDays` (default 90) is moved out of the index, not deleted. Deleting a document deletes the chunks, the index lines and the journal lines that cite it.

### 3.8 Observation log in the session

A long session keeps what happened in a block that does not change. When a session's unobserved turns pass the harness's compaction trigger, the runner replaces them in the context with the observer's entries for those turns, in place of the harness's own summary; the block is append-only until the next dream, so the prefix stays prompt-cached (R§2.1 piece 7). This changes both drivers: omp's compaction is provisioned by the runner (`drivers.ts`), claude-code's is native to the CLI, so each needs its own seam. Specified in detail when step 7 starts, from what steps 3 and 5 measured.

### 3.9 Instructions that improve themselves

Once a week the upkeep loop gives the dreamer an agent's rules, its failed and corrected turns, and its current prompt and skills, and asks for changes to the prompt and skills. The output is a merge request against the repository that defines the agent, with the evidence for each change, and the eval run on the changed agent. This is the one output that is reviewed: it changes what an agent does, not what it remembers (R§2.1 piece 13).

### 3.10 Later

Inferred entries with a confidence; idle-time precomputation; connectors.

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
| 4 | §3.4's prompt, subject pages, rules and the fidelity check | multi-session and update types |
| 5 | §3.5, §3.6 | temporal type; arm (a) against arm (c) |
| 6 | §3.7 | canary suite |
| 7 | §3.8 | long-session probes: recall of an early turn after the trigger; cached-token share |
| 8 | §3.9 | the eval on the agent before and after each proposed change |

After step 2 an application's own dream timer (Orion's `memory/review.ts`) is removed.

Status, 2026-11-24. Steps 1 and 2 are built and released: the eval, revert, the loop and the store setting (SPEC-0001 §11c.3, Upkeep), the check for lost facts and file answers. Step 3 (§3.2, §3.3), the checker's ledger, the rule that keeps a memory agent's task to its owner, and of step 5 recall (§3.5) with its ranking and the reranker §3.6 names are built and released (Helm 141 to 143; `docs/ops/upgrades.md`). Not built: step 4's subject pages and rules, the rest of §3.6 (validity dates, superseded lines, a chunk per entry line), and steps 6 to 8. None of them answers a failure a run has shown: the private suite's memory arm has nothing left to gain, and the faults the measurements below found were in search and in running, which is where the work went.

Numbers. Every memory-arm score the harness printed before `daimyo.py` read a turn's answer from the turn's own task is void: it graded whichever task of the org had ended last (`GET /v1/tasks` has no session filter), so the "11/12" of the first private run and the canary's "no leak" say nothing. The first valid number is LongMemEval-S, 30 questions of seed 202648, on Helm 140 (dream, check, no index, no observer), Job `lme-before-1`: full context 27/30, BM25 over raw turns 27/30, and for memory the answers each case's own session gave, read from the task rows and graded again with the same judge and prompts, 26/28 (two cases never ran: their dream's pod failed to start). The Job itself printed 13/28 for memory, from the wrong answers. The two misses are both `single-session-assistant`: something the assistant had told the person, which a dream of what the person said does not keep. That is what §3.5 is for.

The private and canary suites, same server (Helm 140), run `before-11232042` from a workstation with the corrected harness (60 private cases and 6 canary cases of seed 1, answers by `moira/flash`, judge `moira/balanced`): full context 60/60; BM25 over raw turns 55/60 (it misses 2 of 10 `recall` and 3 of 10 `unprompted`); memory 56/56 with no stale assertion in 19 and no false memory in 10, and 4 cases that never reached a question. The canary's 12 probes (9 leak, 3 deletion) all pass. The four cases that never ran show where this server fails, which is in running and not in remembering: two dreams were lost when their checker's task failed to start (`kubernetes api: ServiceError: error reading a body from connection`), one when the dreamer's answer left a candidate without its `path` and the task failed `schema`, one when a new session's first turn failed to restore a workspace. The first is retried from SPEC-0001 §8.3 on, and from §6.3 on the model gets to correct the second; the third is not a memory fault and is open. At 60 cases the memory arm has nothing left to gain on this suite, so what steps 4 to 8 would add cannot be read from it: the next numbers are the same seeds on the released stack and then LongMemEval-S whole.

LongMemEval-S again on Helm 141 (observer, index, checker's ledger, recall as first built), the same 30 questions, Job `lme-after-1`, 2026-11-24: full context 26/30, BM25 over raw turns 26/30, memory 24/28 with 2 cases that never reached a question, and the new arm, memory after an observation and no dream, 22/24 with 6 that never did. Both arms that use no memory lost one answer with nothing about them changed, so at 30 questions a difference of two is what the answering model and the judge do between runs, and this slice cannot tell two versions apart: the three memory answers graded wrong gave nearly what the baseline's answers gave and were graded right then. By type the one move larger than that is `single-session-assistant`, 2/4 to 4/4, the type recall was added for; the session called `recall_search` in 5 of its 27 probe turns. The cases that never ran: five dreams or observations whose model stream the gateway cut (`TransferEncodingError`), two observations whose list of entries outran one answer (since kept in a file, SPEC-0001 §11c.3), and one session whose workspace could not be restored.

What the slice cannot show was measured on the operator's own index instead, 2026-11-24 (SPEC-0001 §11c.3, Ranking and Search, has the method and every number). Recall as first built put the turn that answered a question among its first eight for 68% of 85 questions and first for 39%; ranked by rarity, with the embedder's instruction and a rerank, 93% and 72% from the live server (Helm 142) at 6.2 seconds a search, and 92% and 75% at 2.4 seconds with the fifteen passages a pass that are built since (Helm 143). `memory_search` put the right document first for 61% of 168 questions as first built and 84% since, the right one among the first two for 97%. The same work found three faults no benchmark run had: a search by an agent that mounts a store per user read the shared namespace and found nothing; 32 deleted documents had stopped the indexer for every store; and recall's queue was a query over every finished task, 4.7 seconds every 30.

## 6. Not doing

A graph database; model-chosen UPDATE or DELETE on the write path; LoCoMo as a gate; retrieval injected ahead of the conversation each turn (R§2).

## 7. Open

- Journal as files or rows. Files are chosen here for one write path and visibility to the agent; the cost is mount size, bounded by `journalDays`.
- The observer's model and thresholds are set from the eval, not from the defaults above.
- The cost of step 1's nightly slice at the answering model's price is not estimated yet.
