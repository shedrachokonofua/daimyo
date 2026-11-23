# Agent memory: state of the art, and what Daimyo should build

Research note, 2026-11-23. Question: what would it take for every agent Daimyo runs to have best-in-class long-term memory that maintains itself, with nobody driving it?

Sources are papers, official docs, source repositories and first-party engineering posts; the URLs are listed at the end by number. **[V]** marks a number reported by the vendor of the system it describes and not independently reproduced. **[INFERENCE]** marks our reading. Three surveys fed this note (systems, benchmarks, shipped products); four load-bearing sources were re-read directly while writing it ([12], [22], [30], [31]). Everything else is as the surveys reported it.

Daimyo today (§11c.3 of the v1 spec): a store is a set of markdown files, mounted into the pod at `/memory/<store>/`, synced back as immutable versions with a 3-way merge, kept per person under `users/<person>`, searched with hybrid BM25 + vector (`memory_search`), listed with dates on every turn, and consolidated by a dreamer that reads the files and recent transcripts.

## 1. Findings

### 1.1 Daimyo's shape is the one the strongest file-based systems converged on

Files the agent edits with ordinary tools, a small always-loaded top layer, detail read on demand, and an offline consolidation pass:

| System | Files | Always-loaded layer | Offline pass |
|---|---|---|---|
| Claude Managed Agents | path-addressed text documents mounted at `/mnt/memory/<slug>/`, immutable versions [32] | mount note in the system prompt | Dreams: store + 1–100 transcripts → a new store [33] |
| Claude Code auto memory | `MEMORY.md` index + topic files [34] | first 200 lines or 25 KB of `MEMORY.md` | none documented |
| Letta MemFS | git repository of markdown with frontmatter [18][19] | files at the root; the tree is always visible | "dreaming" and defragmentation subagents in git worktrees, merged back |
| OpenAI Codex | generated files under `memories_v2/` [35] | injected into later sessions | per-thread extraction, then global consolidation |

No independent, controlled study shows a graph or record database beating files. The evidence for files is first-party: Letta reports 74.0% on LoCoMo for an agent with `grep` and semantic search over a file of the conversation, above the 68.5% Mem0 published for its graph variant **[V]** [10]; Anthropic reports that on CL-Bench a persisted memory folder raised Opus 5.5 from 0.655 to 0.838 and Sonnet 4.6 only from 0.330 to 0.364, so the gain comes from the model's skill with the folder [30]. Mem0 itself dropped its external graph store for built-in entity linking [12]. [INFERENCE] Files are sufficient for agents with tools; the gaps are in what is written, when, and how it is checked, not in the storage engine.

### 1.2 Published benchmark numbers cannot rank systems

- **LoCoMo is unreliable.** An independent audit found 99 of 1,540 gold answers wrong (ceiling about 93.6%) and a judge that accepted 62.8% of deliberately vague wrong answers; an independent reproduction of one 92.32% claim got 38.38% [41]. Mem0's paper put Zep at 65.99; Zep's corrected rerun is 75.14 [1][2][42]. Mem0's own table has full context at 72.90, above Mem0 at 66.88 [1].
- **LongMemEval-S (500 questions, about 115k tokens of history each) is the usable public one** [5]. Its five abilities are information extraction, multi-session reasoning, temporal reasoning, knowledge updates and abstention. Vendor scores of 94–95% are all **[V]** [22][43].
- **Plain baselines are strong.** MemoryAgentBench, written by nobody who sells memory, has GPT-5-mini with long context at 60.6 against Zep 24.0 and Mem0 21.1 [44]. ConvoMem has full context at 70–82% against Mem0 at 30–45% below 150 conversations [45]. A small independent run on LongMemEval knowledge-update questions has BM25 over raw turns at 97%, a textual file memory at 93% and full context at 90% [46].
- **Long context decays.** On LongMemEval-S every one of 18 models did better with a focused prompt of about 300 tokens than with the full 113k [47]; at BEAM's 10M-token tier long context scores 0.10–0.13 and retrieval 0.21–0.25 [48].
- **Recall questions do not measure use.** In a 4-month deployment the same system scored 78.8% when asked directly and wove the memory into a natural reply 7.9% of the time; direct-question accuracy did not track satisfaction [49].

[INFERENCE] A memory change is only known to help when it is measured in our own harness against full context and against search over raw transcripts.

### 1.3 Writing is deferred, automatic, and done by a second model

Almost every current system takes extraction off the agent's turn: Mem0 after the response [12], Memobase on a buffer of about 1,024 tokens or an hour idle [50], Vertex Memory Bank on event count or idle time [36], Bedrock AgentCore 20–40 s after the event **[V]** [37], Codex after a thread has been idle 6 hours [35], Mastra when unobserved history crosses a token threshold [22], Letta in a sleep-time agent [9]. Letta reports the older pattern, where the main agent manages its own memory with tools, as slower and less reliable [9]. Products keep the in-loop write for what is obvious or asked for ("remember this") and add the background pass for the rest [38][39].

Anthropic's result on steering: telling strong models only that a memory folder exists worked; a fixed rule ("record only failures") cost Opus 5 0.234 of its gain. Weaker models needed to be told to read memory first [30].

### 1.4 New facts supersede; they do not overwrite

Mem0's 2025 algorithm let a model UPDATE and DELETE memories; its current one only adds, keeps both "lived in New York" and "moved to San Francisco" with their dates, and settles which is current when reading [12]. Zep sets `invalid_at` on a contradicted fact and keeps it [4]. Supermemory links the new memory to the old with `updates` and flags the latest [20b]. A benchmark that grades the store itself found one system classifying the operation (create, update, reinforce, supersede) correctly 20% of the time [51].

Daimyo keeps every version of a file, so nothing is lost, but inside a file a rewrite replaces the old line. [INFERENCE] The dated-line convention Orion's prompt asks for is the right unit; it has to become what the automatic writer produces, with the superseded line kept and marked.

### 1.5 Time is written down when the fact is written

Zep resolves "next Thursday" to an absolute date against the message timestamp at ingestion [4]. Mem0 writes event time, ongoing or completed, and a type (event, state, plan, preference) per memory [12]. Mastra keeps three dates per observation: observed, referenced, relative [22]. OpenAI's dreaming rewrites "you're going to Singapore in July" to "you went to Singapore in July 2026" after the trip [39]. LongMemEval's authors measured +6.8–11.3% recall on temporal questions from time-aware query expansion [5].

### 1.6 A small stable top layer, plus search for the rest

Claude Code loads 200 lines or 25 KB of an index [34]; Letta the root files [18]; Foundry a profile at conversation start [40]; Supermemory a profile in one call [20c]. Anthropic: the injected layer has to stay small because "an incorrect note can be carried into every session", and much of dreaming's work is keeping it small by moving detail down and leaving links [30].

Mastra's Observational Memory uses no retrieval at all: an Observer turns history into dated observations, a Reflector condenses them, and the block sits at the start of the context. It reports 84.23% on LongMemEval-S with gpt-4o against 80.05% for its own top-20 RAG and 60.2% for full context **[V]**, at about 30k tokens, with a prefix that stays prompt-cacheable because nothing is injected per turn [22]. [INFERENCE] This matters to Daimyo: per-turn injection ahead of the conversation breaks the gateway's prompt cache; a stable index at the start and search results placed with the newest message do not.

Anthropic found a wiki built by dreaming plus search (61%) beat search alone (53%) and the wiki alone (48%) on one corpus, and gave no gain where one document held the answer [30]. It lists transcript search as a possible foundation of memory. Letta's 74.0% and the BM25 result above are transcript search.

### 1.7 Consolidation is automatic elsewhere, with a safety net

| Product | What the offline pass may change without a person |
|---|---|
| GitHub Copilot Dreaming | updates, deletes and deduplicates memories; changes to checked-in instruction files go through a pull request [52] |
| ChatGPT dreaming | curates the memory summary in the background [39] |
| Codex | consolidates in the background [35] |
| Letta | applies; an optional second agent reviews, not a person [18] |
| Claude Managed Agents Dreams | writes a new store and leaves the input untouched; the caller switches [33] |

Cursor shipped approval of background-generated memories in 1.2 and removed the memory feature in 2.1 [53]. [INFERENCE] Per-change human approval is not the practice. The nets used instead are versions with rollback (Managed Agents, Memory Bank, Letta's git), checking a note against its source, and expiry.

### 1.8 Checking memory against its source

GitHub stores each memory with citations and has the agent verify them before use; a contradicted memory is replaced, a confirmed one is stored again to refresh its timestamp, and memories expire after 28 days unless refreshed. Its A/B test on real users is the strongest evidence that memory helps at all: pull-request merge rate 90% against 83%, p < 0.00001; seeded false memories were caught and corrected [31][52]. Anthropic's dreaming checked a wrong note against the session transcript and rewrote it, which turned a failing run into a passing one [30].

### 1.9 Memory is an attack surface and a deletion problem

Anthropic's documentation: a writable store is where a prompt injection persists, because later sessions read it as trusted; mount reference stores read-only [32]. Codex can exclude chats that used web search or MCP from memory generation [35]. Cognee's `forget` also removes cached answers and search history derived from what was deleted [23b]. Graphiti's reference servers do not authenticate callers [15]; Daimyo's per-person namespaces under policy are stronger than most of the field here.

## 2. What Daimyo should build

Everything below is configured on the store or the mount (`Agent.spec.memory`) and runs in the engine, the sidecar and the SDK runner, so an agent gets it by mounting a store. Nothing asks a person to act.

| # | Piece | What it does | Basis |
|---|---|---|---|
| 1 | **Memory eval** | A scheduled run that replays sessions through a real agent in a throwaway namespace and scores recall, updates, time, abstention, unprompted use, and what consolidation lost. Always against two baselines: full context, and search over raw transcripts. LongMemEval-S (stratified nightly, full on a memory change) plus private cases generated from known fact histories and mined from real sessions. Zero-tolerance canaries for cross-person leaks and for deleted facts. | §1.2; [5][49][51] |
| 2 | **Observer** | After a turn, off the turn's path, a second model reads what the session has not yet been observed for and appends dated entries, each naming its session and turn, to a journal in the store. Triggered by unobserved tokens or session idle. Writes go through the existing merge. | §1.3, §1.5; [22][12][9] |
| 3 | **Index** | One small file per namespace, capped (200 lines), listing what is known and where. The runner loads it at session start in place of the bare file list. | §1.6; [34][30] |
| 4 | **Dreamer, automatic** | Nightly per namespace, applied without approval. Promotes journal entries into topic files, keeps the index small, marks superseded lines instead of deleting them, rewrites relative time, and checks notes against transcripts. Each run is a set of versions that can be rolled back as one; the eval's consolidation check runs before and after, and a run that loses facts is rolled back. | §1.4, §1.7, §1.8; [30][52][33] |
| 5 | **Recall** | Search over the person's archived transcripts as a tool, beside `memory_search`, so the raw record backs the notes. | §1.6; [10][46][30] |
| 6 | **Provenance and expiry** | Entries keep their source. An entry not confirmed or used within a window is dropped from the index (not from history). Content that came from tool results or the web is marked and not promoted to the index unverified. A delete removes the journal entries, chunks and index lines derived from it. | §1.8, §1.9; [31][35][23b] |

Order: 1, then 2 and 3 together, then 4, then 5 and 6. Piece 1 comes first because §1.2 says nothing else can be judged without it.

Not recommended now:

- **A graph database.** Zep's needs serial LLM ingestion per namespace and a graph store [15]; Mem0 removed its external one [12]; the independent results in §1.2 do not show graphs winning. What the evidence does support is in §2.1: subject pages built by the dreamer, and entities as a ranking signal.
- **Letting a model UPDATE or DELETE facts in place** on the write path (§1.4).
- **LoCoMo as a gate**, or tuning toward vendor leaderboards (§1.2).
- **Per-turn retrieval injected ahead of the conversation** (§1.6).

### 2.1 Advanced techniques worth adopting on top of the six

The six pieces are the base. These are the techniques the field has beyond it that fit a file store and have evidence. Each is automatic.

| # | Technique | What it adds | Evidence | Where it goes |
|---|---|---|---|---|
| 7 | **Observation log in the session** | The observer's dated entries replace old turns in the context as a session grows, so a long session keeps what happened in a block that never changes and stays prompt-cached. No retrieval step. | Mastra: 84.23% on LongMemEval-S with gpt-4o against 80.05% for its top-20 RAG and 60.2% full context; 3–6× compression on text, 5–40× on tool-heavy work **[V]**, runner published [22] | SDK runner, replacing compaction; shares the observer of piece 2 |
| 8 | **Subject pages** | The dreamer builds and maintains one linked page per person, provider, project or system, gathering what the notes and transcripts say about it. This is the "who and what" view, as files. | Anthropic: questions needing several documents 87% with the wiki against 73% with search; wiki + search 61% against search alone 53%; no gain when one document holds the answer; a wiki can outgrow its source, so size is capped [30] | Dreamer (piece 4) |
| 9 | **Retrieval that reads time and entities** | Index the facts extracted from each chunk as extra search keys; expand a query with the dates it implies; rank with entity match and recency beside BM25 and vectors; rerank the fused list with a cross-encoder inside a token budget; have the reader take notes on each hit before answering. | LongMemEval authors (not a vendor): fact keys +9.4% recall and +5.4% accuracy, time-aware expansion +6.8–11.3% recall on temporal questions, note-taking reading up to +10 points [5]. Entity and time signals: Mem0 [12]. Four channels and rerank: Hindsight **[V]** [43] | Indexer and `memory_search` |
| 10 | **Facts with two clocks** | Each fact carries when it became true, when it stopped being true, and when it was recorded, so "what was the plan in March" and "what is true now" are both answerable and a late correction does not rewrite history. | Zep: +38.4% on temporal questions on LongMemEval-S against full context **[V]** [4] | Entry format written by the observer; read by search and the dreamer |
| 11 | **Verify before relying, and heal** | An agent that is about to act on a memory checks its source; a contradicted entry is replaced, a confirmed one refreshed; unrefreshed entries expire. | GitHub: seeded false memories were caught and corrected; A/B merge rate 90% against 83% [31] | Prompt contract in the runner plus expiry in piece 6 |
| 12 | **Learning from work** | After a task, the observer records the episode (goal, steps, outcome); the dreamer distils episodes into tested rules with how each was verified and the traps found. An agent gets better at a kind of task it has done before. This is the piece that matters for agents that are not personal assistants. | Anthropic CL-Bench: stateless 0.655 against 0.838 with a memory store (Opus 5.5); the best models wrote rule + how verified + traps [30]. AWS ships episodes and cross-episode reflection as a built-in strategy [37] | Observer and dreamer, in a `shared` store per agent |
| 13 | **Instructions that improve themselves** | The dreamer reflects on failures and proposes changes to an agent's own prompt and skills. | Anthropic: a loop that rewrote its own wiki-building instructions took one task from 72% to 100% of graded facts [30]. GitHub's dreaming proposes instruction-file changes as a pull request [52] | Dreamer output as a merge request against the agent's definition, gated by the eval. The one piece that should stay reviewed: it changes behaviour, not memory. |

Later, behind the eval:

- **Inferred memories with confidence** (Hindsight's opinions, Supermemory's `derives` [43][20b]). Operation-level benchmarks show extraction and update steps accumulate invented facts that then reach answers (HaluMem, per the survey), so an inferred entry needs a confidence and the abstention check of piece 1 before it may reach the index.
- **Idle-time precomputation** of likely questions (Letta and UC Berkeley: about 5× less compute at answer time for equal accuracy, on stateful reasoning tasks, not on conversational memory [9]).
- **Connectors**: memory formed from mail, calendar and documents, as Supermemory and MIRIX do.

Not worth it: a memory manager trained with reinforcement learning, and memory held in model weights or KV caches; neither applies to models reached through a gateway.

## 3. Open questions

- Journal as files (visible to the agent, versioned, merged) or as rows the dreamer reads. Files keep one write path; rows keep the mount small.
- The observer's model and trigger thresholds: Mastra uses a small fast model for observation and reports the answering model as the main variable [22]. To be set from the eval.
- How much of the journal the session sees before the dream promotes it. Anthropic names this trade-off as unsolved: in-session notes are available at once and cost attention; background ones are late [30].
- Whether the claude-code harness shares the runner path that loads the index.

## 4. Not verified

- Zep's and others' 2026 LoCoMo claims above 90%, the Hindsight and Honcho BEAM figures, and Supermemory's 94.0% are vendor pages read by the surveys, not reproduced.
- The LoCoMo audit [41] and the BM25 run [46] are single-author work.
- Gemini's and ChatGPT's internal storage are not published.
- Windsurf was read from an archived page.

## Sources

[1] Mem0 paper https://arxiv.org/abs/2504.19413
[2] Zep rebuttal https://blog.getzep.com/lies-damn-lies-statistics-is-mem0-really-sota-in-agent-memory/
[4] Zep paper https://arxiv.org/abs/2501.13956
[5] LongMemEval https://arxiv.org/abs/2410.10813 ; https://github.com/xiaowu0162/LongMemEval
[9] Letta sleep-time agents https://www.letta.com/blog/sleep-time-compute ; paper https://arxiv.org/abs/2504.13171
[10] Letta filesystem on LoCoMo https://www.letta.com/blog/benchmarking-ai-agent-memory
[12] Mem0 new algorithm https://docs.mem0.ai/migration/platform-v2-to-v3.md ; https://docs.mem0.ai/core-concepts/memory-evaluation.md
[15] Graphiti https://github.com/getzep/graphiti
[18] Letta MemFS https://docs.letta.com/concepts/memfs/index.md
[19] Letta context repositories https://www.letta.com/blog/context-repositories
[20b] Supermemory graph memory https://supermemory.ai/docs/concepts/graph-memory.md
[20c] Supermemory profiles https://supermemory.ai/docs/concepts/user-profiles.md
[22] Mastra Observational Memory https://mastra.ai/research/observational-memory
[23b] Cognee forget https://docs.cognee.ai/core-concepts/main-operations/forget.md
[30] Anthropic, The components of agent memory (2026-11-06) https://www.anthropic.com/research/components-of-agent-memory
[31] GitHub, Building an agentic memory system for GitHub Copilot https://github.blog/ai-and-ml/github-copilot/building-an-agentic-memory-system-for-github-copilot/
[32] Claude Managed Agents memory https://platform.claude.com/docs/en/managed-agents/memory.md
[33] Claude Managed Agents dreams https://platform.claude.com/docs/en/managed-agents/dreams.md
[34] Claude Code memory https://code.claude.com/docs/en/memory.md
[35] Codex memories https://developers.openai.com/codex/memories.md ; https://developers.openai.com/codex/config-reference.md
[36] Vertex Memory Bank https://docs.cloud.google.com/gemini-enterprise-agent-platform/scale/memory-bank.md.txt
[37] Bedrock AgentCore Memory https://aws.amazon.com/blogs/machine-learning/building-smarter-ai-agents-agentcore-long-term-memory-deep-dive/
[38] LangGraph memory https://docs.langchain.com/oss/python/langgraph/memory.md
[39] ChatGPT memory and dreaming https://openai.com/index/chatgpt-memory-dreaming/ ; https://help.openai.com/en/articles/8590148-memory-faq
[40] Foundry agent memory https://learn.microsoft.com/en-us/azure/foundry/agents/concepts/what-is-memory
[41] LoCoMo audit https://github.com/dial481/locomo-audit ; https://penfieldlabs.substack.com/p/we-audited-locomo-64-of-the-answer
[42] Zep and Mem0 on the corrected numbers https://github.com/getzep/zep-papers/issues/5
[43] Vendor LongMemEval pages https://supermemory.ai/research ; https://mem0.ai/blog/ai-memory-benchmarks-in-2026 ; https://arxiv.org/abs/2512.12818
[44] MemoryAgentBench https://arxiv.org/abs/2507.05257
[45] ConvoMem https://arxiv.org/abs/2511.10523
[46] BM25 over raw turns https://github.com/anton-dergunov/agent-memory-eval
[47] Chroma, Context Rot https://www.trychroma.com/research/context-rot
[48] BEAM https://arxiv.org/abs/2510.27246
[49] MemUse https://aclanthology.org/2026.emnlp-main.804.pdf
[50] Memobase https://github.com/memodb-io/memobase
[51] FEB-30 https://arxiv.org/abs/2610.22209
[52] Copilot memory and dreaming docs https://docs.github.com/en/copilot/concepts/prompting-and-context/copilot-memory ; https://docs.github.com/en/copilot/concepts/prompting-and-context/copilot-dreaming
[53] Cursor memories https://cursor.com/changelog/1-2 ; https://forum.cursor.com/t/are-my-memories-gone/144057
